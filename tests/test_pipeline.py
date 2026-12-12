import json
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.pipeline.health_insurance_etl import clean_claims, flag_fraudulent_claims


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("HealthInsuranceTests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_clean_claims_removes_unknown_references_and_duplicates(spark, tmp_path):
    claims = _read_test_json(
        spark,
        tmp_path,
        "claims.jsonl",
        [
            ("C1", "M1", "P1", date(2025, 1, 1), 100.0, 80.0),
            ("C1", "M1", "P1", date(2025, 1, 1), 100.0, 80.0),
            ("C2", "M404", "P1", date(2025, 1, 2), 100.0, 80.0),
            ("C3", "M1", "P404", date(2025, 1, 3), 100.0, 80.0),
            ("C4", "M1", "P1", date(2025, 1, 4), -1.0, 80.0),
        ],
        ["claim_id", "member_id", "provider_id", "service_date", "claim_amount", "paid_amount"],
    )
    members = _read_test_json(spark, tmp_path, "members.jsonl", [("M1",)], ["member_id"])
    providers = _read_test_json(
        spark, tmp_path, "providers.jsonl", [("P1",)], ["provider_id"]
    )

    result = clean_claims(claims, members, providers)

    assert [row.claim_id for row in result.collect()] == ["C1"]
    assert result.first().claim_type == "NORMAL"


def test_seven_day_fraud_rule_flags_large_amount_and_claim_burst(spark, tmp_path):
    claims = _read_test_json(
        spark,
        tmp_path,
        "fraud_claims.jsonl",
        [
            ("C1", "M1", date(2025, 1, 1 + (day - 1) % 7), 100.0)
            for day in range(1, 22)
        ]
        + [("C22", "M2", date(2025, 1, 1), 60000.0)],
        ["claim_id", "member_id", "service_date", "claim_amount"],
    )
    flagged = flag_fraudulent_claims(claims)

    assert {row.member_id for row in flagged.select("member_id").distinct().collect()} == {
        "M1",
        "M2",
    }


def _read_test_json(
    spark: SparkSession,
    directory: Path,
    file_name: str,
    rows: list[tuple],
    columns: list[str],
):
    """Read test data from disk to avoid starting separate Python workers."""
    records = []
    for row in rows:
        record = dict(zip(columns, row))
        for key, value in record.items():
            if isinstance(value, date):
                record[key] = value.isoformat()
        records.append(json.dumps(record))

    path = directory / file_name
    path.write_text("\n".join(records), encoding="utf-8")
    data = spark.read.json(str(path))
    if "service_date" in columns:
        data = data.withColumn("service_date", F.to_date("service_date"))
    return data
