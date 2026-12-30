"""Batch ETL for retail orders; runnable in PySpark or AWS Glue 5.0."""
import argparse
import logging
from typing import Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

LOG = logging.getLogger(__name__)
RAW_COLUMNS = [
    "order_id", "order_timestamp", "customer_id", "category",
    "quantity", "unit_price", "status", "currency",
]
RAW_SCHEMA = StructType([StructField(name, StringType(), True) for name in RAW_COLUMNS])
PRICE_TYPE = "decimal(12,2)"
MONEY_TYPE = "decimal(18,2)"

DAILY_SALES_SQL = """
SELECT CAST(order_timestamp AS DATE) AS order_date,
       COUNT(*) AS completed_orders,
       SUM(CAST(quantity AS BIGINT)) AS units_sold,
       CAST(SUM(net_sales) AS DECIMAL(24,2)) AS total_revenue,
       CAST(AVG(net_sales) AS DECIMAL(18,2)) AS average_order_value
FROM orders
WHERE status = 'completed'
GROUP BY CAST(order_timestamp AS DATE)
ORDER BY order_date
"""


def read_orders(spark: SparkSession, path: str) -> DataFrame:
    """Read a CSV file or folder with the documented column order."""
    return (
        spark.read.schema(RAW_SCHEMA)
        .option("header", True)
        .option("enforceSchema", False)
        .option("mode", "FAILFAST")
        .csv(path)
    )


def clean_orders(raw: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Return typed, deduplicated orders and rejected original rows."""
    raw_copy = raw.select(*[F.col(c).alias(f"raw_{c}") for c in RAW_COLUMNS])
    typed = (
        raw_copy
        .withColumn("order_id", F.trim("raw_order_id"))
        .withColumn("order_timestamp", F.expr("try_cast(trim(raw_order_timestamp) AS timestamp)"))
        .withColumn("customer_id", F.trim("raw_customer_id"))
        .withColumn("category", F.lower(F.trim("raw_category")))
        .withColumn("quantity", F.expr("try_cast(trim(raw_quantity) AS int)"))
        .withColumn("unit_price", F.expr(f"try_cast(trim(raw_unit_price) AS {PRICE_TYPE})"))
        .withColumn("status", F.lower(F.trim("raw_status")))
        .withColumn("currency", F.upper(F.trim("raw_currency")))
    )
    checks = {
        "missing_order_id": F.col("order_id").isNull() | (F.col("order_id") == ""),
        "invalid_timestamp": F.col("order_timestamp").isNull(),
        "missing_customer_id": F.col("customer_id").isNull() | (F.col("customer_id") == ""),
        "missing_category": F.col("category").isNull() | (F.col("category") == ""),
        "invalid_quantity": F.col("quantity").isNull() | (F.col("quantity") <= 0),
        "invalid_price": (
            F.col("unit_price").isNull()
            | (F.col("unit_price") < 0)
            | ~F.coalesce(F.trim("raw_unit_price").rlike(r"^[0-9]+(\.[0-9]{1,2})?$"), F.lit(False))
        ),
        "invalid_status": ~F.coalesce(F.col("status").isin("completed", "cancelled"), F.lit(False)),
        "unsupported_currency": ~F.coalesce(F.col("currency") == "SGD", F.lit(False)),
    }
    typed = typed.withColumn(
        "reject_reason",
        F.concat_ws(";", *[F.when(condition, F.lit(reason)) for reason, condition in checks.items()]),
    )

    def original_with_reason(frame: DataFrame) -> DataFrame:
        return frame.select(*[F.col(f"raw_{c}").alias(c) for c in RAW_COLUMNS], "reject_reason")

    invalid = original_with_reason(typed.filter(F.col("reject_reason") != ""))
    candidates = typed.filter(F.col("reject_reason") == "")
    # Keep the latest valid record per order. Break equal-time ties consistently.
    # Null-preserving JSON makes the raw-row fingerprint unambiguous.
    candidates = candidates.withColumn(
        "_fingerprint",
        F.sha2(F.to_json(F.struct(*[F.col(f"raw_{c}") for c in RAW_COLUMNS]),
                       {"ignoreNullFields": "false"}), 256),
    )
    ranking = Window.partitionBy("order_id").orderBy(
        F.col("order_timestamp").desc(), F.col("_fingerprint").desc()
    )
    ranked = candidates.withColumn("_rank", F.row_number().over(ranking))
    duplicates = original_with_reason(
        ranked.filter(F.col("_rank") > 1).withColumn("reject_reason", F.lit("duplicate_order_id"))
    )
    clean = (
        ranked.filter(F.col("_rank") == 1)
        .select(*RAW_COLUMNS)
        .withColumn("net_sales", F.when(F.col("status") == "completed",
                                       F.col("unit_price") * F.col("quantity"))
                    .otherwise(F.lit(0)).cast(MONEY_TYPE))
    )
    return clean, invalid.unionByName(duplicates)


def daily_sales(orders: DataFrame) -> DataFrame:
    """Aggregate completed orders using Spark SQL."""
    orders.createOrReplaceTempView("orders")
    return orders.sparkSession.sql(DAILY_SALES_SQL)


def run_pipeline(spark: SparkSession, input_path: str, output_path: str) -> dict:
    """Validate, transform and overwrite snapshot outputs; return row metrics."""
    # Only comparable single-currency transactions, all timestamps interpreted as UTC.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    raw = read_orders(spark, input_path)
    clean, rejected = clean_orders(raw)
    clean = clean.cache()
    rejected = rejected.cache()
    try:
        input_count = raw.count()
        clean_count = clean.count()
        reject_count = rejected.count()
        if input_count != clean_count + reject_count:
            raise RuntimeError("Row reconciliation failed.")
        if clean_count == 0:
            raise ValueError("No valid orders. Refusing to overwrite existing outputs.")
        metrics = {"input_rows": input_count, "clean_rows": clean_count, "rejected_rows": reject_count}
        LOG.info("Quality metrics: %s", metrics)
        base = output_path.rstrip("/")
        # Fully refreshed snapshots rather than append-only loads.
        clean.write.mode("overwrite").parquet(f"{base}/orders")
        rejected.write.mode("overwrite").parquet(f"{base}/quarantine")
        daily_sales(clean).write.mode("overwrite").parquet(f"{base}/daily_sales")
        spark.createDataFrame([metrics]).coalesce(1).write.mode("overwrite").json(f"{base}/metrics")
        return metrics
    finally:
        clean.unpersist()
        rejected.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="Local CSV filepath/folder or s3:// URI")
    parser.add_argument("--output", required=True, help="Separate output folder or s3:// URI")
    # AWS Glue passes additional managed runtime arguments.
    args, unknown = parser.parse_known_args()
    # In local use, reject typos. In Glue, allow its injected arguments.
    if unknown and "--JOB_NAME" not in unknown:
        parser.error(f"unrecognised arguments: {' '.join(unknown)}")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    spark = SparkSession.builder.appName("AutomatedCloudETL").getOrCreate()
    try:
        metrics = run_pipeline(spark, args.input, args.output)
        print(f"ETL completed: {metrics}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
