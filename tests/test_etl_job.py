from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from src.etl_job import RAW_SCHEMA, clean_orders, daily_sales, read_orders, run_pipeline

DATA = Path(__file__).resolve().parents[1] / "data" / "orders.csv"


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("cloud-etl-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_cleaning_and_sql(spark):
    raw = read_orders(spark, str(DATA))
    clean, rejected = clean_orders(raw)
    orders = {row.order_id: row for row in clean.collect()}
    reasons = {row.order_id: row.reject_reason for row in rejected.collect()}
    assert len(orders) == 6
    assert len(reasons) == 6
    assert orders["O1002"].quantity == 2
    assert orders["O1002"].net_sales == Decimal("80.00")
    assert orders["O1003"].net_sales == Decimal("0.00")
    assert reasons == {
        "O1002": "duplicate_order_id",
        "O1007": "invalid_timestamp",
        "O1008": "invalid_quantity",
        "O1009": "invalid_price",
        "O1010": "invalid_status",
        "O1011": "unsupported_currency",
    }
    daily = {str(row.order_date): row for row in daily_sales(clean).collect()}
    assert daily["2025-01-01"].total_revenue == Decimal("105.00")
    assert daily["2025-01-01"].completed_orders == 2
    assert daily["2025-01-01"].average_order_value == Decimal("52.50")
    assert daily["2025-01-02"].total_revenue == Decimal("130.00")
    assert daily["2025-01-03"].total_revenue == Decimal("14.50")


def test_multiple_validation_errors(spark):
    raw = spark.createDataFrame(
        [("", "bad-time", None, " ", "0", "-5", "unknown", "USD")], RAW_SCHEMA
    )
    clean, rejected = clean_orders(raw)
    assert clean.count() == 0
    assert set(rejected.first().reject_reason.split(";")) == {
        "missing_order_id", "invalid_timestamp", "missing_customer_id",
        "missing_category", "invalid_quantity", "invalid_price",
        "invalid_status", "unsupported_currency",
    }


def test_pipeline_writes_parquet_and_metrics(spark, tmp_path):
    path = str(tmp_path / "output")
    expected = {"input_rows": 12, "clean_rows": 6, "rejected_rows": 6}
    assert run_pipeline(spark, str(DATA), path) == expected
    assert spark.read.parquet(f"{path}/orders").count() == 6
    assert spark.read.parquet(f"{path}/quarantine").count() == 6
    assert spark.read.parquet(f"{path}/daily_sales").count() == 3
    assert spark.read.json(f"{path}/metrics").first().asDict() == expected
    # A second identical run must overwrite data rather than duplicate it.
    assert run_pipeline(spark, str(DATA), path) == expected
    assert spark.read.parquet(f"{path}/orders").count() == 6


def test_no_valid_rows_protects_outputs(spark, tmp_path):
    path = tmp_path / "invalid.csv"
    path.write_text(DATA.read_text().splitlines()[0] + "\n"
                    "O1,bad,C1,home,1,5,completed,SGD\n")
    output = tmp_path / "output"
    output.mkdir()
    sentinel = output / "keep.txt"
    sentinel.write_text("existing")
    with pytest.raises(ValueError, match="No valid orders"):
        run_pipeline(spark, str(path), str(output))
    assert sentinel.read_text() == "existing"
    assert not (output / "orders").exists()
