from pyspark.sql import SparkSession


def create_spark():
    # A small shuffle count keeps local portfolio runs quick.
    return (
        SparkSession.builder
        .appName("HealthInsurancePlatform")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )