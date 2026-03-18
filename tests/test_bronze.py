"""
Tests for the Bronze Layer Ingestion Module
=============================================
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest

from src.bronze.ingestion import BronzeIngestion


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def tmp_storage(tmp_path: Path) -> str:
    """Return a temporary local storage path for Bronze data."""
    storage = tmp_path / "bronze"
    storage.mkdir()
    return str(storage)


@pytest.fixture()
def bronze(tmp_storage: str) -> BronzeIngestion:
    """Return a BronzeIngestion instance backed by a temp directory."""
    return BronzeIngestion(storage_path=tmp_storage)


@pytest.fixture()
def sample_csv(tmp_path: Path) -> str:
    """Write a sample CSV and return its path."""
    path = tmp_path / "transactions.csv"
    df = pd.DataFrame(
        {
            "transaction_id": ["t1", "t2", "t3"],
            "customer_id": ["c1", "c2", "c3"],
            "amount": [100.50, 200.00, 350.75],
            "currency": ["USD", "EUR", "USD"],
        }
    )
    df.to_csv(path, index=False)
    return str(path)


@pytest.fixture()
def sample_json(tmp_path: Path) -> str:
    """Write a sample JSON-Lines file and return its path."""
    path = tmp_path / "events.jsonl"
    records = [
        {"event_id": "e1", "type": "click", "value": 1},
        {"event_id": "e2", "type": "view", "value": 2},
    ]
    with open(path, "w") as f:
        for rec in records:
            f.write(json.dumps(rec) + "\n")
    return str(path)


@pytest.fixture()
def sample_parquet(tmp_path: Path) -> str:
    """Write a sample Parquet file and return its path."""
    path = tmp_path / "orders.parquet"
    df = pd.DataFrame(
        {
            "order_id": [1, 2, 3, 4],
            "product": ["A", "B", "A", "C"],
            "quantity": [10, 5, 3, 7],
        }
    )
    df.to_parquet(path, index=False)
    return str(path)


# ---------------------------------------------------------------------------
# Tests -- CSV Ingestion
# ---------------------------------------------------------------------------


class TestCSVIngestion:
    """Tests for CSV ingestion."""

    def test_ingest_csv_creates_parquet(
        self, bronze: BronzeIngestion, sample_csv: str, tmp_storage: str
    ) -> None:
        meta = bronze.ingest_csv(
            source_path=sample_csv,
            table_name="transactions",
            source_system="test",
        )
        output = Path(meta["output_path"])
        assert output.exists(), f"Output file not found: {output}"
        assert output.suffix == ".parquet"

    def test_ingest_csv_row_count(self, bronze: BronzeIngestion, sample_csv: str) -> None:
        meta = bronze.ingest_csv(
            source_path=sample_csv,
            table_name="transactions",
            source_system="test",
        )
        assert meta["row_count"] == 3

    def test_ingest_csv_metadata_columns(self, bronze: BronzeIngestion, sample_csv: str) -> None:
        meta = bronze.ingest_csv(
            source_path=sample_csv,
            table_name="transactions",
            source_system="test",
        )
        df = pd.read_parquet(meta["output_path"])
        assert "_source_system" in df.columns
        assert "_ingestion_ts" in df.columns
        assert "_batch_id" in df.columns
        assert "_source_file" in df.columns
        assert df["_source_system"].iloc[0] == "test"

    def test_ingest_csv_preserves_source_data(
        self, bronze: BronzeIngestion, sample_csv: str
    ) -> None:
        meta = bronze.ingest_csv(
            source_path=sample_csv,
            table_name="transactions",
            source_system="test",
        )
        df = pd.read_parquet(meta["output_path"])
        assert list(df["transaction_id"]) == ["t1", "t2", "t3"]
        assert list(df["amount"]) == [100.50, 200.00, 350.75]

    def test_ingest_csv_custom_delimiter(self, bronze: BronzeIngestion, tmp_path: Path) -> None:
        path = tmp_path / "tab_delimited.tsv"
        pd.DataFrame({"a": [1], "b": [2]}).to_csv(path, sep="\t", index=False)
        meta = bronze.ingest_csv(
            source_path=str(path),
            table_name="tab_data",
            source_system="test",
            delimiter="\t",
        )
        assert meta["row_count"] == 1

    def test_ingest_csv_manifest_created(
        self, bronze: BronzeIngestion, sample_csv: str
    ) -> None:
        meta = bronze.ingest_csv(
            source_path=sample_csv,
            table_name="transactions",
            source_system="test",
        )
        manifest_path = meta["output_path"].replace(".parquet", "_manifest.json")
        assert Path(manifest_path).exists()
        manifest = json.loads(Path(manifest_path).read_text())
        assert manifest["batch_id"] == meta["batch_id"]
        assert manifest["row_count"] == 3


# ---------------------------------------------------------------------------
# Tests -- JSON Ingestion
# ---------------------------------------------------------------------------


class TestJSONIngestion:
    """Tests for JSON ingestion."""

    def test_ingest_json_row_count(self, bronze: BronzeIngestion, sample_json: str) -> None:
        meta = bronze.ingest_json(
            source_path=sample_json,
            table_name="events",
            source_system="clickstream",
        )
        assert meta["row_count"] == 2

    def test_ingest_json_metadata(self, bronze: BronzeIngestion, sample_json: str) -> None:
        meta = bronze.ingest_json(
            source_path=sample_json,
            table_name="events",
            source_system="clickstream",
        )
        df = pd.read_parquet(meta["output_path"])
        assert df["_source_system"].iloc[0] == "clickstream"


# ---------------------------------------------------------------------------
# Tests -- Parquet Ingestion
# ---------------------------------------------------------------------------


class TestParquetIngestion:
    """Tests for Parquet ingestion."""

    def test_ingest_parquet_row_count(
        self, bronze: BronzeIngestion, sample_parquet: str
    ) -> None:
        meta = bronze.ingest_parquet(
            source_path=sample_parquet,
            table_name="orders",
            source_system="ecommerce",
        )
        assert meta["row_count"] == 4

    def test_ingest_parquet_column_subset(
        self, bronze: BronzeIngestion, sample_parquet: str
    ) -> None:
        meta = bronze.ingest_parquet(
            source_path=sample_parquet,
            table_name="orders",
            source_system="ecommerce",
            columns=["order_id", "product"],
        )
        df = pd.read_parquet(meta["output_path"])
        source_cols = [c for c in df.columns if not c.startswith("_")]
        assert "quantity" not in source_cols


# ---------------------------------------------------------------------------
# Tests -- DataFrame Ingestion
# ---------------------------------------------------------------------------


class TestDataFrameIngestion:
    """Tests for direct DataFrame ingestion."""

    def test_ingest_dataframe(self, bronze: BronzeIngestion) -> None:
        df = pd.DataFrame({"x": [1, 2, 3], "y": ["a", "b", "c"]})
        meta = bronze.ingest_dataframe(
            df=df,
            table_name="inline",
            source_system="api",
        )
        assert meta["row_count"] == 3
        result = pd.read_parquet(meta["output_path"])
        assert list(result["x"]) == [1, 2, 3]


# ---------------------------------------------------------------------------
# Tests -- Partitioning & Metadata
# ---------------------------------------------------------------------------


class TestPartitioning:
    """Tests for date partitioning and metadata enrichment."""

    def test_output_path_contains_date_partition(
        self, bronze: BronzeIngestion, sample_csv: str
    ) -> None:
        meta = bronze.ingest_csv(
            source_path=sample_csv,
            table_name="transactions",
            source_system="test",
        )
        assert "_ingestion_date=" in meta["output_path"]

    def test_batch_id_is_unique(self, bronze: BronzeIngestion, sample_csv: str) -> None:
        meta1 = bronze.ingest_csv(
            source_path=sample_csv, table_name="t", source_system="s"
        )
        meta2 = bronze.ingest_csv(
            source_path=sample_csv, table_name="t", source_system="s"
        )
        assert meta1["batch_id"] != meta2["batch_id"]

    def test_metadata_fields(self, bronze: BronzeIngestion, sample_csv: str) -> None:
        meta = bronze.ingest_csv(
            source_path=sample_csv,
            table_name="transactions",
            source_system="core_banking",
        )
        assert "batch_id" in meta
        assert "ingestion_ts" in meta
        assert meta["source_system"] == "core_banking"
        assert meta["table_name"] == "transactions"
        assert meta["column_count"] > 0


# ---------------------------------------------------------------------------
# Tests -- Validation
# ---------------------------------------------------------------------------


class TestValidation:
    """Tests for input validation."""

    def test_invalid_storage_path_raises(self) -> None:
        with pytest.raises(ValueError, match="storage_path must start with"):
            BronzeIngestion(storage_path="ftp://invalid/path")
