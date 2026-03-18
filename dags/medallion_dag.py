"""
Airflow DAG -- Medallion Pipeline Orchestration
==================================================

End-to-end pipeline that moves data through the Medallion architecture:

    Source -> Bronze (ingest) -> Quality Gate -> Silver (transform)
           -> Quality Gate -> Gold (aggregate)

Each table defined in ``pipeline_config.yaml`` gets its own sub-pipeline,
and independent tables run in parallel.

Schedule: configurable per table (default daily at 06:00 UTC).
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import yaml
from airflow import DAG
from airflow.decorators import task, task_group
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

CONFIG_PATH = Variable.get(
    "medallion_config_path",
    default_var="/opt/airflow/config/pipeline_config.yaml",
)

DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}


def _load_config(path: str) -> dict[str, Any]:
    """Load the pipeline configuration YAML."""
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


# ---------------------------------------------------------------------------
# Task implementations
# ---------------------------------------------------------------------------


@task(retries=3, retry_delay=timedelta(minutes=2))
def ingest_to_bronze(table_config: dict[str, Any], base_paths: dict[str, str]) -> dict[str, Any]:
    """Ingest data from the configured source into the Bronze layer.

    Returns ingestion metadata for downstream tasks.
    """
    from src.bronze.ingestion import BronzeIngestion

    ingestion = BronzeIngestion(storage_path=base_paths["bronze"])
    source = table_config["source"]
    table_name = table_config["name"]
    source_system = source.get("system", "unknown")

    fmt = source["format"]
    if fmt == "csv":
        return ingestion.ingest_csv(
            source_path=source["path"],
            table_name=table_name,
            source_system=source_system,
            delimiter=source.get("delimiter", ","),
        )
    elif fmt == "json":
        return ingestion.ingest_json(
            source_path=source["path"],
            table_name=table_name,
            source_system=source_system,
            lines=source.get("lines", True),
        )
    elif fmt == "parquet":
        return ingestion.ingest_parquet(
            source_path=source["path"],
            table_name=table_name,
            source_system=source_system,
        )
    elif fmt == "database":
        return ingestion.ingest_from_database(
            connection_string=source["connection_string"],
            query=source["query"],
            table_name=table_name,
            source_system=source_system,
        )
    else:
        raise ValueError(f"Unsupported source format: {fmt}")


@task
def bronze_quality_gate(
    ingestion_meta: dict[str, Any],
    table_config: dict[str, Any],
    base_paths: dict[str, str],
) -> dict[str, Any]:
    """Run quality checks on the freshly ingested Bronze data.

    Fails the task (and the pipeline) if the quality score is below the
    configured threshold.
    """
    import pandas as pd
    from src.quality.checks import DataQualityChecker

    checker = DataQualityChecker()
    bronze_path = ingestion_meta["output_path"]
    df = pd.read_parquet(bronze_path)

    checks = table_config.get("bronze_quality_checks", [])
    if not checks:
        logger.info("No Bronze quality checks configured for %s, skipping", table_config["name"])
        return {"score": 1.0, "passed": True, "skipped": True}

    threshold = table_config.get("quality_threshold", 0.95)
    report = checker.run_checks(df, checks)

    if report.score < threshold:
        raise RuntimeError(
            f"Bronze quality gate FAILED for {table_config['name']}: "
            f"score={report.score:.4f} < threshold={threshold:.4f}"
        )

    return {
        "score": report.score,
        "passed": True,
        "total_checks": report.total_checks,
        "quarantined_rows": report.quarantined_count,
    }


@task
def promote_to_silver(
    ingestion_meta: dict[str, Any],
    table_config: dict[str, Any],
    base_paths: dict[str, str],
) -> dict[str, Any]:
    """Promote Bronze data to Silver."""
    from src.silver.transformation import SilverTransformation

    silver = SilverTransformation(
        bronze_path=base_paths["bronze"],
        silver_path=base_paths["silver"],
        quality_threshold=table_config.get("quality_threshold", 0.95),
    )

    return silver.promote(
        table_name=table_config["name"],
        dedup_keys=table_config.get("dedup_keys"),
        schema_enforcement=table_config.get("schema_enforcement", True),
        schema_evolution=table_config.get("schema_evolution", False),
        scd_type_2_keys=table_config.get("scd_type_2_keys"),
        null_handling=table_config.get("null_handling"),
        type_overrides=table_config.get("type_overrides"),
        quality_checks=table_config.get("silver_quality_checks"),
    )


@task
def silver_quality_gate(
    promotion_meta: dict[str, Any],
    table_config: dict[str, Any],
    base_paths: dict[str, str],
) -> dict[str, Any]:
    """Run quality checks on Silver data before Gold promotion."""
    import pandas as pd
    from src.quality.checks import DataQualityChecker

    checker = DataQualityChecker()
    silver_path = promotion_meta["output_path"]
    df = pd.read_parquet(silver_path)

    checks = table_config.get("silver_quality_checks", [])
    if not checks:
        logger.info("No Silver quality checks for %s, skipping", table_config["name"])
        return {"score": 1.0, "passed": True, "skipped": True}

    threshold = table_config.get("quality_threshold", 0.95)
    report = checker.run_checks(df, checks)

    if report.score < threshold:
        raise RuntimeError(
            f"Silver quality gate FAILED for {table_config['name']}: "
            f"score={report.score:.4f} < threshold={threshold:.4f}"
        )

    return {
        "score": report.score,
        "passed": True,
        "total_checks": report.total_checks,
        "quarantined_rows": report.quarantined_count,
    }


@task
def build_gold_aggregation(
    table_config: dict[str, Any],
    base_paths: dict[str, str],
) -> dict[str, Any]:
    """Build Gold-layer aggregations from Silver data."""
    from src.gold.aggregation import GoldAggregation

    gold = GoldAggregation(
        silver_path=base_paths["silver"],
        gold_path=base_paths["gold"],
    )

    gold_config = table_config.get("gold", {})
    results: list[dict[str, Any]] = []

    for metric in gold_config.get("metrics", []):
        result = gold.build_metric(
            name=metric["name"],
            source_table=table_config["name"],
            dimensions=metric["dimensions"],
            measures=metric["measures"],
            date_column=metric.get("date_column"),
            grain=metric.get("grain"),
        )
        results.append(result)

    return {"metrics_built": len(results), "details": results}


@task
def update_catalog(
    ingestion_meta: dict[str, Any],
    promotion_meta: dict[str, Any],
    gold_meta: dict[str, Any],
    table_config: dict[str, Any],
) -> None:
    """Update the data catalog with lineage and metadata."""
    from src.catalog.metadata import DataCatalog

    catalog = DataCatalog(persist_path="/opt/airflow/data/catalog.json")
    table_name = table_config["name"]

    # Register Bronze
    catalog.register_table(
        name=f"bronze.{table_name}",
        layer="bronze",
        columns=[{"name": c, "data_type": "string"} for c in ingestion_meta.get("columns", [])],
        storage_path=ingestion_meta.get("output_path", ""),
    )

    # Register Silver
    catalog.register_table(
        name=f"silver.{table_name}",
        layer="silver",
        columns=[{"name": c, "data_type": "string"} for c in ingestion_meta.get("columns", [])],
        storage_path=promotion_meta.get("output_path", ""),
    )

    # Lineage
    catalog.add_lineage(
        source=f"bronze.{table_name}",
        target=f"silver.{table_name}",
        transformation="silver_promotion",
    )

    for detail in gold_meta.get("details", []):
        metric_name = detail.get("metric_name", "unknown")
        catalog.register_table(
            name=f"gold.{metric_name}",
            layer="gold",
            columns=[],
            storage_path=detail.get("output_path", ""),
        )
        catalog.add_lineage(
            source=f"silver.{table_name}",
            target=f"gold.{metric_name}",
            transformation="gold_aggregation",
        )


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------


config = _load_config(CONFIG_PATH)
base_paths = config.get("storage", {})

with DAG(
    dag_id="medallion_pipeline",
    default_args=DEFAULT_ARGS,
    description="End-to-end Medallion Architecture pipeline (Bronze -> Silver -> Gold)",
    schedule_interval=config.get("schedule", "0 6 * * *"),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "data-lake", "production"],
) as dag:

    for table_cfg in config.get("tables", []):

        with TaskGroup(group_id=f"pipeline_{table_cfg['name']}") as tg:

            # Step 1: Ingest to Bronze
            ingestion = ingest_to_bronze(
                table_config=table_cfg,
                base_paths=base_paths,
            )

            # Step 2: Bronze quality gate
            bronze_qg = bronze_quality_gate(
                ingestion_meta=ingestion,
                table_config=table_cfg,
                base_paths=base_paths,
            )

            # Step 3: Promote to Silver
            promotion = promote_to_silver(
                ingestion_meta=ingestion,
                table_config=table_cfg,
                base_paths=base_paths,
            )

            # Step 4: Silver quality gate
            silver_qg = silver_quality_gate(
                promotion_meta=promotion,
                table_config=table_cfg,
                base_paths=base_paths,
            )

            # Step 5: Build Gold aggregations
            gold = build_gold_aggregation(
                table_config=table_cfg,
                base_paths=base_paths,
            )

            # Step 6: Update catalog
            catalog_update = update_catalog(
                ingestion_meta=ingestion,
                promotion_meta=promotion,
                gold_meta=gold,
                table_config=table_cfg,
            )

            # Define dependencies
            ingestion >> bronze_qg >> promotion >> silver_qg >> gold >> catalog_update
