-- Replace YOUR_DATA_BUCKET with the bucket from the CloudFormation outputs.
-- Run each statement in Athena (engine version 3).
CREATE DATABASE IF NOT EXISTS retail_etl;

CREATE EXTERNAL TABLE IF NOT EXISTS retail_etl.orders (
    order_id STRING, order_timestamp TIMESTAMP, customer_id STRING,
    category STRING, quantity INT, unit_price DECIMAL(12,2),
    status STRING, currency STRING, net_sales DECIMAL(18,2)
)
STORED AS PARQUET
LOCATION 's3://YOUR_DATA_BUCKET/curated/orders/';

CREATE EXTERNAL TABLE IF NOT EXISTS retail_etl.daily_sales (
    order_date DATE, completed_orders BIGINT, units_sold BIGINT,
    total_revenue DECIMAL(24,2), average_order_value DECIMAL(18,2)
)
STORED AS PARQUET
LOCATION 's3://YOUR_DATA_BUCKET/curated/daily_sales/';

CREATE EXTERNAL TABLE IF NOT EXISTS retail_etl.quarantine (
    order_id STRING, order_timestamp STRING, customer_id STRING,
    category STRING, quantity STRING, unit_price STRING, status STRING,
    currency STRING, reject_reason STRING
)
STORED AS PARQUET
LOCATION 's3://YOUR_DATA_BUCKET/curated/quarantine/';
