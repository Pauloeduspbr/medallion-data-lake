# Medallion Architecture Data Lake - AWS/GCP Template

A **production-ready template** for implementing the Medallion (Bronze/Silver/Gold) data lake architecture on AWS or GCP. This pattern is widely adopted at companies handling complex data pipelines where data quality, lineage, and incremental refinement are critical.

---

## Architecture

```
                         Medallion Architecture Overview

  +-------------+      +-------------+      +--------------+      +-------------+
  |   Sources   | ---> |   BRONZE    | ---> |    SILVER    | ---> |    GOLD     |
  |             |      |  (Raw)      |      | (Cleaned)    |      | (Business)  |
  +-------------+      +-------------+      +--------------+      +-------------+
  | CSV / JSON  |      | Immutable   |      | Deduplicated |      | Aggregated  |
  | Parquet     |      | Partitioned |      | Typed        |      | Star Schema |
  | Databases   |      | Timestamped |      | SCD Type 2   |      | KPI-ready   |
  | APIs        |      | As-is       |      | Validated    |      | BI-ready    |
  +-------------+      +------+------+      +------+-------+      +------+------+
                              |                     |                     |
                              v                     v                     v
                       +------+---------------------+---------------------+------+
                       |              Data Quality Framework                     |
                       |  Completeness | Uniqueness | Validity | Consistency    |
                       +------+---------------------+---------------------+------+
                              |                     |                     |
                              v                     v                     v
                       +------+---------------------+---------------------+------+
                       |                  Data Catalog                           |
                       |     Lineage Tracking | Schema Versioning | Search      |
                       +--------------------------------------------------------+

  Infrastructure:
  +--------------------------+    +--------------------------+
  |        AWS Stack         |    |        GCP Stack         |
  |  S3 + Glue + Athena     |    |  GCS + BigQuery          |
  |  IAM + Lake Formation   |    |  IAM + Data Catalog      |
  +--------------------------+    +--------------------------+
```

## Features

- **Bronze Layer** -- Raw ingestion from CSV, JSON, Parquet, and databases with full metadata capture
- **Silver Layer** -- Data cleaning, schema enforcement, SCD Type 2, and quality gates
- **Gold Layer** -- Business metrics, dimensional modeling (star schema), and BI-ready datasets
- **Data Quality** -- Great Expectations-style checks with quarantine logic and quality scoring
- **Data Catalog** -- Lineage tracking, schema versioning, and search across all layers
- **Orchestration** -- Airflow DAG with configurable, parallelized pipeline stages
- **Infrastructure as Code** -- Terraform modules for both AWS (S3/Glue/Athena) and GCP (GCS/BigQuery)
- **dbt Models** -- Transformation models for Bronze-to-Silver and Silver-to-Gold promotions
- **Local Dev** -- Docker Compose with MinIO (S3-compatible) and PostgreSQL for local development

## Tech Stack

| Component        | Technology                             |
|------------------|----------------------------------------|
| Language         | Python 3.11+                           |
| Data Processing  | PySpark, pandas, PyArrow               |
| Orchestration    | Apache Airflow 2.x                     |
| Transformations  | dbt-core                               |
| Quality          | Custom framework (GE-compatible)       |
| Cloud (AWS)      | S3, Glue, Athena, Lake Formation       |
| Cloud (GCP)      | GCS, BigQuery, Data Catalog            |
| IaC              | Terraform 1.x                          |
| Local Dev        | Docker, MinIO, PostgreSQL              |
| Testing          | pytest                                 |

## Quick Start

### Prerequisites

- Python 3.11+
- Docker & Docker Compose
- Terraform 1.x (for cloud deployment)
- AWS CLI or `gcloud` CLI (for cloud deployment)

### Local Development

```bash
# Clone the repository
git clone https://github.com/your-org/medallion-data-lake.git
cd medallion-data-lake

# Create virtual environment
python -m venv .venv
source .venv/bin/activate

# Install dependencies
pip install -r requirements.txt

# Start local infrastructure (MinIO + PostgreSQL)
docker-compose up -d

# Run the pipeline locally
python -m src.bronze.ingestion --source config/pipeline_config.yaml
python -m src.silver.transformation --config config/pipeline_config.yaml
python -m src.gold.aggregation --config config/pipeline_config.yaml
```

### Cloud Deployment (AWS)

```bash
cd terraform/aws
terraform init
terraform plan -var="environment=dev"
terraform apply -var="environment=dev"
```

### Cloud Deployment (GCP)

```bash
cd terraform/gcp
terraform init
terraform plan -var="environment=dev"
terraform apply -var="environment=dev"
```

## Usage Examples

### Ingest Raw Data into Bronze

```python
from src.bronze.ingestion import BronzeIngestion

ingestion = BronzeIngestion(storage_path="s3://my-lake/bronze")

# Ingest a CSV file
ingestion.ingest_csv(
    source_path="/data/transactions.csv",
    table_name="transactions",
    source_system="core_banking",
)

# Ingest from a database
ingestion.ingest_from_database(
    connection_string="postgresql://user:pass@host/db",
    query="SELECT * FROM orders WHERE updated_at > :last_run",
    table_name="orders",
    source_system="ecommerce",
)
```

### Promote Bronze to Silver

```python
from src.silver.transformation import SilverTransformation

silver = SilverTransformation(
    bronze_path="s3://my-lake/bronze",
    silver_path="s3://my-lake/silver",
)

silver.promote(
    table_name="transactions",
    dedup_keys=["transaction_id"],
    schema_enforcement=True,
    scd_type_2_keys=["customer_id"],
)
```

### Build Gold Aggregates

```python
from src.gold.aggregation import GoldAggregation

gold = GoldAggregation(
    silver_path="s3://my-lake/silver",
    gold_path="s3://my-lake/gold",
)

gold.build_metric(
    name="daily_revenue",
    source_table="transactions",
    dimensions=["date", "region", "product_category"],
    measures={"amount": "sum", "transaction_id": "count"},
)
```

### Run Quality Checks

```python
from src.quality.checks import DataQualityChecker

checker = DataQualityChecker()
report = checker.run_checks(
    dataframe=df,
    checks=[
        {"type": "completeness", "column": "email", "threshold": 0.99},
        {"type": "uniqueness", "column": "transaction_id", "threshold": 1.0},
        {"type": "validity", "column": "amount", "rule": "positive"},
    ],
)

print(f"Quality score: {report.score}")
print(f"Quarantined rows: {report.quarantined_count}")
```

## Project Structure

```
medallion-data-lake/
├── src/
│   ├── bronze/
│   │   └── ingestion.py          # Raw data ingestion
│   ├── silver/
│   │   └── transformation.py     # Cleaning, dedup, SCD Type 2
│   ├── gold/
│   │   └── aggregation.py        # Metrics, star schema, KPIs
│   ├── quality/
│   │   └── checks.py             # Data quality framework
│   └── catalog/
│       └── metadata.py           # Data catalog & lineage
├── models/dbt_models/
│   ├── bronze_to_silver.sql      # dbt silver transformation
│   ├── silver_to_gold.sql        # dbt gold aggregation
│   └── schema.yml                # dbt schema + tests
├── dags/
│   └── medallion_dag.py          # Airflow orchestration
├── terraform/
│   ├── aws/main.tf               # AWS infrastructure
│   └── gcp/main.tf               # GCP infrastructure
├── tests/
│   ├── test_bronze.py
│   ├── test_silver.py
│   └── test_quality.py
├── config/
│   └── pipeline_config.yaml
├── docker-compose.yml
├── requirements.txt
└── .gitignore
```

## Configuration

All pipeline behavior is driven by `config/pipeline_config.yaml`. See the file for full documentation of available options including source definitions, quality thresholds, scheduling, and cloud-specific settings.

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/my-feature`)
3. Write tests for any new functionality
4. Ensure all tests pass (`pytest`)
5. Submit a pull request

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.
