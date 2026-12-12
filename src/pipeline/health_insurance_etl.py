"""Simple configuration-driven health insurance batch pipeline."""

import json
import logging
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from src.common.spark_session import create_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Explicit schemas make input types predictable and catch malformed values.
MEMBER_SCHEMA = StructType(
    [
        StructField("member_id", StringType()),
        StructField("first_name", StringType()),
        StructField("last_name", StringType()),
        StructField("dob", DateType()),
        StructField("gender", StringType()),
        StructField("plan_id", StringType()),
        StructField("effective_date", DateType()),
    ]
)

PROVIDER_SCHEMA = StructType(
    [
        StructField("provider_id", StringType()),
        StructField("provider_name", StringType()),
        StructField("speciality", StringType()),
        StructField("network_status", StringType()),
    ]
)

DIAGNOSIS_SCHEMA = StructType(
    [
        StructField("code", StringType()),
        StructField("description", StringType()),
    ]
)

CLAIM_SCHEMA = StructType(
    [
        StructField("claim_id", StringType()),
        StructField("member_id", StringType()),
        StructField("provider_id", StringType()),
        StructField("service_date", DateType()),
        StructField("diagnosis_code", StringType()),
        StructField("procedure_code", StringType()),
        StructField("claim_amount", DoubleType()),
        StructField("paid_amount", DoubleType()),
        StructField("diagnoses", ArrayType(DIAGNOSIS_SCHEMA)),
    ]
)

PHARMACY_SCHEMA = StructType(
    [
        StructField("rx_claim_id", StringType()),
        StructField("member_id", StringType()),
        StructField("claim_date", DateType()),
        StructField("ndc_code", StringType()),
        StructField("drug_name", StringType()),
        StructField("claim_amount", DoubleType()),
        StructField("paid_amount", DoubleType()),
    ]
)

ELIGIBILITY_SCHEMA = StructType(
    [
        StructField("member_id", StringType()),
        StructField("coverage_start", DateType()),
        StructField("coverage_end", DateType()),
        StructField("status", StringType()),
    ]
)

AUTHORIZATION_SCHEMA = StructType(
    [
        StructField("authorization_id", StringType()),
        StructField("member_id", StringType()),
        StructField("provider_id", StringType()),
        StructField("service_date", DateType()),
        StructField("service_code", StringType()),
        StructField("status", StringType()),
    ]
)

PREMIUM_SCHEMA = StructType(
    [
        StructField("invoice_id", StringType()),
        StructField("member_id", StringType()),
        StructField("billing_month", StringType()),
        StructField("premium_amount", DoubleType()),
        StructField("paid_amount", DoubleType()),
    ]
)

NOTE_SCHEMA = StructType(
    [
        StructField("claim_id", StringType()),
        StructField("note", StringType()),
    ]
)

SOURCE_SCHEMAS = {
    "members": MEMBER_SCHEMA,
    "providers": PROVIDER_SCHEMA,
    "claims": CLAIM_SCHEMA,
    "pharmacy_claims": PHARMACY_SCHEMA,
    "eligibility": ELIGIBILITY_SCHEMA,
    "authorizations": AUTHORIZATION_SCHEMA,
    "premium_billing": PREMIUM_SCHEMA,
    "claim_notes": NOTE_SCHEMA,
}


def read_source(spark: SparkSession, path: Path, schema: StructType) -> DataFrame:
    """Read JSON, CSV, or Parquet using a schema for text-based files."""
    suffix = path.suffix.lower()
    if suffix == ".csv":
        return spark.read.option("header", True).schema(schema).csv(str(path))
    if suffix == ".parquet":
        return spark.read.parquet(str(path))
    return spark.read.schema(schema).json(str(path))


def clean_claims(
    claims: DataFrame,
    members: DataFrame,
    providers: DataFrame,
    deduplicate: bool = True,
) -> DataFrame:
    """Keep well-formed claims that refer to known members and providers."""
    cleaned = (
        claims.withColumn("member_id", F.trim(F.col("member_id")))
        .withColumn("provider_id", F.trim(F.col("provider_id")))
        .withColumn("claim_amount", F.col("claim_amount").cast("double"))
        .withColumn("paid_amount", F.col("paid_amount").cast("double"))
        .filter(
            F.col("claim_id").isNotNull()
            & (F.length(F.trim(F.col("claim_id"))) > 0)
            & F.col("member_id").isNotNull()
            & F.col("provider_id").isNotNull()
            & F.col("service_date").isNotNull()
            & F.col("claim_amount").isNotNull()
            & (F.col("claim_amount") >= 0)
            & F.col("paid_amount").isNotNull()
            & (F.col("paid_amount") >= 0)
            & (F.col("paid_amount") <= F.col("claim_amount"))
        )
        .join(members.select("member_id").distinct(), "member_id", "left_semi")
        .join(providers.select("provider_id").distinct(), "provider_id", "left_semi")
    )

    if deduplicate:
        cleaned = cleaned.dropDuplicates(["claim_id"])

    return cleaned.withColumn(
        "claim_type",
        F.when(F.col("claim_amount") > 5000, F.lit("HIGH")).otherwise(F.lit("NORMAL")),
    )


def flag_fraudulent_claims(claims: DataFrame) -> DataFrame:
    """Flag high-value claims and members with more than 20 claims in a week."""
    rolling_week = (
        Window.partitionBy("member_id")
        .orderBy(F.unix_timestamp("service_date"))
        .rangeBetween(-6 * 24 * 60 * 60, 0)
    )
    return (
        claims.withColumn("claims_in_7_days", F.count(F.lit(1)).over(rolling_week))
        .withColumn(
            "fraud_flag",
            (F.col("claim_amount") > 50000) | (F.col("claims_in_7_days") > 20),
        )
        .filter(F.col("fraud_flag"))
    )


def _read_config(config_path: Path) -> dict[str, Any]:
    with config_path.open(encoding="utf-8") as config_file:
        return json.load(config_file)


def _project_path(path: str) -> Path:
    return PROJECT_ROOT / path


def _write_parquet(data: DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    data.write.mode("overwrite").parquet(str(path))


def run_pipeline(
    config_path: Path | None = None, spark: SparkSession | None = None
) -> dict[str, int]:
    """Run the batch pipeline and return useful input/output row counts."""
    config_path = config_path or PROJECT_ROOT / "configs" / "app_config.json"
    config = _read_config(config_path)
    output_root = _project_path(config["output_path"])
    log_path = PROJECT_ROOT / "logs" / "application.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        filename=str(log_path),
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        force=True,
    )

    owns_spark = spark is None
    spark = spark or create_spark()
    spark.sparkContext.setLogLevel("WARN")
    counts: dict[str, int] = {}

    try:
        logging.info("Health insurance ETL started")
        sources = {
            name: read_source(
                spark, _project_path(path), SOURCE_SCHEMAS[name]
            )
            for name, path in config["source_paths"].items()
        }

        # Bronze stores the source records as received.
        for name, data in sources.items():
            counts[f"bronze_{name}"] = data.count()
            _write_parquet(data, output_root / "bronze" / name)

        members = (
            sources["members"]
            .filter(
                F.col("member_id").isNotNull()
                & F.col("first_name").isNotNull()
                & F.col("last_name").isNotNull()
            )
            .dropDuplicates(["member_id"])
        )
        providers = (
            sources["providers"]
            .filter(F.col("provider_id").isNotNull() & F.col("provider_name").isNotNull())
            .dropDuplicates(["provider_id"])
        )
        claims = clean_claims(
            sources["claims"],
            members,
            providers,
            deduplicate=config.get("deduplicate", True),
        )
        pharmacy = (
            sources["pharmacy_claims"]
            .filter(
                F.col("rx_claim_id").isNotNull()
                & F.col("claim_amount").isNotNull()
                & (F.col("claim_amount") >= 0)
            )
            .join(members.select("member_id").distinct(), "member_id", "left_semi")
            .dropDuplicates(["rx_claim_id"])
        )
        eligibility = (
            sources["eligibility"]
            .filter(F.col("member_id").isNotNull() & F.col("status").isNotNull())
            .dropDuplicates(["member_id"])
        )
        authorizations = (
            sources["authorizations"]
            .filter(F.col("authorization_id").isNotNull() & F.col("member_id").isNotNull())
            .join(members.select("member_id").distinct(), "member_id", "left_semi")
            .dropDuplicates(["authorization_id"])
        )
        premium_billing = (
            sources["premium_billing"]
            .filter(
                F.col("invoice_id").isNotNull()
                & F.col("premium_amount").isNotNull()
                & (F.col("premium_amount") >= 0)
            )
            .join(members.select("member_id").distinct(), "member_id", "left_semi")
            .dropDuplicates(["invoice_id"])
        )

        silver = {
            "members": members,
            "providers": providers,
            "claims": claims,
            "pharmacy_claims": pharmacy,
            "eligibility": eligibility,
            "authorizations": authorizations,
            "premium_billing": premium_billing,
        }
        for name, data in silver.items():
            counts[f"silver_{name}"] = data.count()
            _write_parquet(data, output_root / "silver" / name)

        fraud = flag_fraudulent_claims(claims)

        member_claims = claims.groupBy("member_id").agg(
            F.countDistinct("claim_id").alias("total_claims"),
            F.sum("claim_amount").alias("total_claim_amount"),
            F.sum("paid_amount").alias("total_paid"),
            F.max("service_date").alias("last_claim_date"),
        )
        member_pharmacy = pharmacy.groupBy("member_id").agg(
            F.countDistinct("rx_claim_id").alias("total_rx_claims"),
            F.sum("paid_amount").alias("total_rx_paid"),
        )
        member_fraud = fraud.groupBy("member_id").agg(
            F.countDistinct("claim_id").alias("flagged_claims")
        )
        member_360 = (
            members.withColumn(
                "member_name", F.concat_ws(" ", "first_name", "last_name")
            )
            .join(member_claims, "member_id", "left")
            .join(member_pharmacy, "member_id", "left")
            .join(eligibility.select("member_id", "status"), "member_id", "left")
            .join(member_fraud, "member_id", "left")
            .fillna(
                {
                    "total_claims": 0,
                    "total_claim_amount": 0.0,
                    "total_paid": 0.0,
                    "total_rx_claims": 0,
                    "total_rx_paid": 0.0,
                    "flagged_claims": 0,
                }
            )
            .withColumn(
                "risk_score",
                F.when(F.col("flagged_claims") > 0, "HIGH")
                .when(F.col("total_claims") >= 10, "MEDIUM")
                .otherwise("LOW"),
            )
        )

        provider_claims = claims.groupBy("provider_id").agg(
            F.countDistinct("claim_id").alias("total_claims"),
            F.countDistinct("member_id").alias("unique_members"),
            F.sum("claim_amount").alias("total_claim_amount"),
            F.sum("paid_amount").alias("total_paid"),
        )
        provider_360 = providers.join(provider_claims, "provider_id", "left").fillna(
            {
                "total_claims": 0,
                "unique_members": 0,
                "total_claim_amount": 0.0,
                "total_paid": 0.0,
            }
        )

        # Spark SQL provides a familiar monthly claims report.
        claims.createOrReplaceTempView("silver_claims")
        claims_analytics = spark.sql(
            """
            SELECT date_format(service_date, 'yyyy-MM') AS claim_month,
                   COUNT(DISTINCT claim_id) AS total_claims,
                   SUM(claim_amount) AS total_claim_amount,
                   SUM(paid_amount) AS total_paid,
                   AVG(claim_amount) AS average_claim_amount
            FROM silver_claims
            GROUP BY date_format(service_date, 'yyyy-MM')
            """
        )

        premium_monthly = premium_billing.groupBy("billing_month").agg(
            F.sum("premium_amount").alias("total_premium"),
            F.sum("paid_amount").alias("premium_collected"),
        )
        claims_monthly = claims.groupBy(
            F.date_format("service_date", "yyyy-MM").alias("billing_month")
        ).agg(F.sum("paid_amount").alias("claims_paid"))
        financial_analytics = (
            premium_monthly.join(claims_monthly, "billing_month", "full")
            .fillna(0.0, subset=["total_premium", "premium_collected", "claims_paid"])
            .withColumn(
                "premium_minus_claims",
                F.col("premium_collected") - F.col("claims_paid"),
            )
        )

        # Clean and split notes to demonstrate basic text processing.
        claim_notes = (
            sources["claim_notes"]
            .filter(F.col("claim_id").isNotNull() & F.col("note").isNotNull())
            .withColumn("clean_note", F.regexp_replace("note", r"[^A-Za-z0-9 ]", " "))
            .withColumn("note_words", F.split(F.trim("clean_note"), r"\s+"))
            .dropDuplicates(["claim_id"])
        )
        gold = {
            "member_360": member_360,
            "provider_360": provider_360,
            "claims_analytics": claims_analytics,
            "fraud_analytics": fraud,
            "financial_analytics": financial_analytics,
            "claim_notes": claim_notes,
        }
        for name, data in gold.items():
            counts[f"gold_{name}"] = data.count()
            _write_parquet(data, output_root / "gold" / name)

        counts["quality_rejected_or_duplicate_claims"] = (
            counts["bronze_claims"] - counts["silver_claims"]
        )
        logging.info("Health insurance ETL finished: %s", counts)
        return counts
    except Exception:
        logging.exception("Health insurance ETL failed")
        raise
    finally:
        if owns_spark:
            spark.stop()
