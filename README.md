# Automated Cloud ETL Pipeline

![Python 3.11](https://img.shields.io/badge/Python-3.11-blue)
![Spark 3.5.4](https://img.shields.io/badge/PySpark-3.5.4-E25A1C)
![AWS Glue](https://img.shields.io/badge/AWS-Glue%205.0-orange)

An end-to-end batch data engineering portfolio project that extracts raw retail transactions, validates and transforms them with PySpark, and loads typed Parquet datasets for SQL-based business analytics. The same ETL script runs locally without AWS credentials or on AWS Glue.

## Business problem

Retail order feeds can contain duplicate orders, malformed values and inconsistent statuses. Raw CSV files are unsuitable for reliable reporting. This pipeline produces validated orders, daily revenue KPIs and a quarantine dataset with explicit rejection reasons.

## Architecture

```mermaid
flowchart LR
    S["CSV orders"] --> A["Amazon S3 · raw"]
    A --> B["AWS Glue · PySpark ETL"]
    T["Optional daily Glue trigger"] --> B
    B --> C["S3 · curated/orders"]
    B --> D["S3 · curated/daily_sales"]
    B --> E["S3 · curated/quarantine"]
    B --> F["S3 · curated/metrics"]
    C --> G["Amazon Athena · SQL"]
    D --> G
    E --> G
    B --> H["CloudWatch logs"]
```

- **Extract:** read CSV with an explicit string schema; validate the header and fail on malformed records detected by Spark's CSV parser.
- **Transform:** normalise categorical fields, safely cast dates/numbers, enforce data-quality rules, deduplicate by order ID (latest valid timestamp wins; equal timestamps use a deterministic fingerprint), and compute revenue.
- **Load:** write curated and quarantine outputs as Parquet; write row-count quality metrics as JSON; refresh snapshots on reruns.
- **Analyse:** compute daily sales using Spark SQL; query S3 data using Athena SQL.
- **Automate:** deploy the Glue job via CloudFormation; optional daily trigger; automated PySpark tests via GitHub Actions.

## Technology stack

Python • PySpark • Apache Spark SQL • AWS S3 • AWS Glue • Amazon Athena • AWS CloudFormation • IAM • CloudWatch • Parquet • pytest • GitHub Actions

## Run locally (no AWS credentials needed)

Prerequisites: Python 3.11, Java 17, and Git. Ensure `java -version` and `python --version` succeed.

```bash
python -m venv .venv
source .venv/bin/activate  # Windows PowerShell: .venv\Scripts\Activate.ps1
python -m pip install -r requirements-dev.txt

# Run a small local Spark job
spark-submit --master local[2] --conf spark.sql.shuffle.partitions=2 \
  src/etl_job.py --input data/orders.csv --output output

# Inspect the generated Parquet data and metrics
python scripts/show_results.py --output output

# Run automated tests
python -m pytest -q
```

If Spark has trouble resolving your local hostname, set `SPARK_LOCAL_IP=127.0.0.1` before starting Spark (PowerShell: `$env:SPARK_LOCAL_IP = "127.0.0.1"`).

Always use an output folder separate from your input data. The output snapshots are overwritten during each successful run.

## Sample results

The included dataset is **synthetic**, intentionally containing valid rows, duplicates and common data-quality issues. It includes SGD orders only and uses UTC timestamps. Expected metrics for the included 12 records:

| Metric | Rows |
|---|---:|
| Input records | 12 |
| Curated orders | 6 |
| Rejected records | 6 |
| Completed orders included in sales KPIs | 5 |

| Order date (UTC) | Completed orders | Units sold | Revenue (SGD) | Average order value (SGD) |
|---|---:|---:|---:|---:|
| 2025-01-01 | 2 | 4 | 105.00 | 52.50 |
| 2025-01-02 | 2 | 4 | 130.00 | 65.00 |
| 2025-01-03 | 1 | 2 | 14.50 | 14.50 |
| **Total** | **5** | **10** | **249.50** | **49.90** |

A cancelled order remains in the curated dataset with zero sales but is excluded from daily sales KPIs. The duplicate older version of O1002 and five invalid records are quarantined. Records can have multiple semicolon-separated rejection reasons.

## AWS deployment (optional)

**Cost notice:** AWS Glue jobs, S3 storage/requests, Athena queries and CloudWatch logs may incur charges. The CloudFormation template targets an existing private, dedicated S3 bucket. It does not enable a recurring schedule by default. Use a sandbox AWS account, set a budget, and follow cleanup instructions. No cloud service is required for the local demo.

Prerequisites: AWS CLI configured with authorised credentials, permission to create IAM roles and Glue jobs, and a private S3 bucket in the deployment region (SSE-S3 encryption, Block Public Access enabled). This template assumes default S3-managed encryption, not a customer-managed KMS key.

### 1. Stage source data and code in S3

Set a bucket that you own, in the same region as your Glue job:

```bash
export AWS_DEFAULT_REGION=ap-southeast-1
export DATA_BUCKET=your-unique-private-bucket-name

aws s3 cp data/orders.csv "s3://$DATA_BUCKET/raw/orders/orders.csv"
aws s3 cp src/etl_job.py "s3://$DATA_BUCKET/scripts/etl_job.py"
```

### 2. Deploy the Glue job

```bash
aws cloudformation deploy \
  --stack-name automated-cloud-etl \
  --template-file infra/glue-stack.yaml \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides DataBucket="$DATA_BUCKET" EnableSchedule=false

JOB_NAME=$(aws cloudformation describe-stacks \
  --stack-name automated-cloud-etl \
  --query "Stacks[0].Outputs[?OutputKey=='JobName'].OutputValue | [0]" \
  --output text)

RUN_ID=$(aws glue start-job-run --job-name "$JOB_NAME" \
  --query JobRunId --output text)

aws glue get-job-run --job-name "$JOB_NAME" --run-id "$RUN_ID" \
  --query "JobRun.JobRunState" --output text
```

Wait for status `SUCCEEDED` (repeat the status command as needed). Review CloudWatch logs and check output objects:

```bash
aws s3 ls "s3://$DATA_BUCKET/curated/" --recursive
```

### 3. Query with Athena

In the Athena console, configure a query-results location in a **separate** S3 prefix (e.g. `s3://YOUR_DATA_BUCKET/athena-results/`). Run the statements in `sql/athena_tables.sql` one at a time after replacing `YOUR_DATA_BUCKET` with your bucket name. Execute the queries in `sql/analytics.sql`.

### 4. Schedule automatically (optional)

Only after the manual run succeeds, redeploy the same stack with `EnableSchedule=true`. The job then runs daily at 02:00 UTC (10:00 Singapore time). To disable the schedule, redeploy with `EnableSchedule=false`. Only one Glue job run may execute at a time.

### 5. Clean up

Delete the Athena tables/database if no longer needed, remove the CloudFormation stack and wait for deletion. In the dedicated bucket, remove only the demo objects under raw/, scripts/, curated/, temporary/ and athena-results/ when no longer needed; delete the bucket only if you created it specifically for the demo and it contains nothing you want to keep. Remove unneeded CloudWatch log groups. Never delete unrelated data or resources.

```bash
aws cloudformation delete-stack --stack-name automated-cloud-etl
aws cloudformation wait stack-delete-complete --stack-name automated-cloud-etl
```

Actual local output and checks are recorded in [docs/sample_run.txt](docs/sample_run.txt).

## Repository structure

```text
automated-cloud-etl/
├── .github/workflows/ci.yml    # GitHub Actions test workflow
├── data/orders.csv             # Synthetic input data
├── infra/glue-stack.yaml       # Infrastructure as code
├── scripts/show_results.py     # Local output inspection
├── sql/
│   ├── athena_tables.sql       # External tables for curated Parquet
│   └── analytics.sql           # Business and data-quality queries
├── src/etl_job.py              # Shared local/Glue ETL
├── tests/test_etl_job.py       # Spark transformation + end-to-end tests
├── requirements.txt
├── requirements-dev.txt
├── pytest.ini
└── README.md
```

## Design decisions and limitations

- This is a demonstrable batch ETL, not a production financial ledger. Each order is a single order record (not a multi-line invoice).
- Only SGD and completed/cancelled statuses are accepted; refunds, exchange rates and event-time histories are out of scope.
- Whole-dataset refresh simplifies reruns for small volumes. Multiple output directories are not committed atomically; production systems should use transactional formats such as Apache Iceberg, versioned snapshots and monitored recovery.
- An empty/fully rejected batch fails before overwriting outputs; structural CSV errors detected by Spark fail the job. A production ingestion layer could also archive malformed files.
- Timestamp conventions and currency are explicit; no customer names or personal data are included.
- Cloud configuration is a deployable example requiring your own IAM permissions and AWS account. It has not been exercised in a live AWS account.

## References

- [AWS Glue Spark job configuration](https://docs.aws.amazon.com/glue/latest/dg/add-job.html)
- [AWS CloudFormation Glue trigger](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-glue-trigger.html)
- [Apache Spark documentation](https://spark.apache.org/docs/3.5.4/)

### Data-quality acceptance check

After a local pipeline run, independently check the saved metrics without starting
Spark:

```bash
python scripts/check_quality.py --output output --max-reject-rate 0.50
```

The command prints a JSON quality report and exits with status 0 when accepted,
1 when the rejection budget is exceeded or no clean rows exist, and 2 for
invalid/missing metrics. For the deliberately dirty synthetic sample, the
rejection rate is 50%; choose a stricter threshold for real business data.
This is a post-run check, not an atomic write gate. The pure-Python checks
can also run on their own with `python -m pytest -q tests/test_quality.py`.
