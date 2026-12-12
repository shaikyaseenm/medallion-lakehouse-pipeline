"""
Reference Databricks PySpark & Delta Lake Medallion Job.

NOTE: This module is a cloud reference template demonstrating how the local
Bronze -> Silver -> Gold architecture maps to Apache Spark Structured APIs
and Delta Lake MERGE INTO upserts on Databricks / ADLS Gen2.
It is not executed by the local SQLite test runner (requires pyspark & delta-spark).
"""

from __future__ import annotations

try:
    from pyspark.sql import DataFrame, SparkSession, Window
    from pyspark.sql import functions as F
except ImportError:  # pragma: no cover - optional cloud runtime dependency
    DataFrame = object  # type: ignore[assignment]
    SparkSession = object  # type: ignore[assignment]
    Window = None
    F = None


def transform_leases_silver(bronze_df: "DataFrame") -> "DataFrame":
    """Standardize CRE leases and keep latest version per lease_id using Spark Window."""
    if F is None or Window is None:
        raise RuntimeError("PySpark is required to execute the Databricks reference job.")

    cleaned = (
        bronze_df.filter(F.col("lease_id").isNotNull() & F.col("property_id").isNotNull())
        .withColumn(
            "monthly_rent_usd",
            F.regexp_replace(F.col("monthly_rent_usd"), r"[$,]", "").cast("double"),
        )
        .withColumn("leased_sqft", F.col("leased_sqft").cast("int"))
        .withColumn("status", F.upper(F.trim(F.col("status"))))
        .filter((F.col("monthly_rent_usd") >= 0) & (F.col("leased_sqft") > 0))
    )
    win = Window.partitionBy("lease_id").orderBy(F.col("updated_at").desc())
    return (
        cleaned.withColumn("_rn", F.row_number().over(win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def run_databricks_medallion(spark: "SparkSession", landing_path: str, lakehouse_root: str) -> None:
    """Illustrative Spark entrypoint writing Delta tables (cloud reference only)."""
    bronze_df = (
        spark.read.option("header", True)
        .csv(f"{landing_path}/leases/*.csv")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )
    bronze_df.write.format("delta").mode("append").save(f"{lakehouse_root}/bronze/leases")

    silver_df = transform_leases_silver(bronze_df)
    silver_df.createOrReplaceTempView("staged_silver_leases")
    spark.sql(
        f"""
        MERGE INTO delta.`{lakehouse_root}/silver/leases` AS target
        USING staged_silver_leases AS src
        ON target.lease_id = src.lease_id
        WHEN MATCHED AND src.updated_at >= target.updated_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
