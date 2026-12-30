"""Read the generated Parquet outputs locally to demonstrate the pipeline."""
import argparse

from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default="output")
    args = parser.parse_args()
    spark = SparkSession.builder.master("local[2]").appName("ETL results").getOrCreate()
    try:
        base = args.output.rstrip("/")
        print("Daily sales")
        spark.read.parquet(f"{base}/daily_sales").orderBy("order_date").show(truncate=False)
        print("Rejected records")
        spark.read.parquet(f"{base}/quarantine").select("order_id", "reject_reason").show(truncate=False)
        print("Data quality metrics")
        spark.read.json(f"{base}/metrics").show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
