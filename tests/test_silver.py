"""
Tests for the Silver Layer Transformation Module
==================================================
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from src.bronze.ingestion import BronzeIngestion
from src.silver.transformation import (
    QualityGateFailure,
    SchemaEvolutionError,
    SilverTransformation,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def lake_paths(tmp_path: Path) -> dict[str, str]:
    """Create and return Bronze/Silver path pair."""
    bronze = tmp_path / "bronze"
    silver = tmp_path / "silver"
    bronze.mkdir()
    silver.mkdir()
    return {"bronze": str(bronze), "silver": str(silver)}


@pytest.fixture()
def populated_bronze(lake_paths: dict[str, str]) -> dict[str, str]:
    """Ingest sample data into Bronze and return lake paths."""
    ingestion = BronzeIngestion(storage_path=lake_paths["bronze"])
    df = pd.DataFrame(
        {
            "id": ["1", "2", "3", "2"],  # note: "2" is duplicated
            "name": ["Alice", "Bob", "Charlie", "Bob Updated"],
            "amount": [100.0, 200.0, 300.0, 250.0],
            "email": ["a@test.com", "b@test.com", None, "b2@test.com"],
        }
    )
    ingestion.ingest_dataframe(df=df, table_name="users", source_system="test")
    return lake_paths


@pytest.fixture()
def silver(populated_bronze: dict[str, str]) -> SilverTransformation:
    """Return a SilverTransformation instance with populated Bronze data."""
    return SilverTransformation(
        bronze_path=populated_bronze["bronze"],
        silver_path=populated_bronze["silver"],
    )


# ---------------------------------------------------------------------------
# Tests -- Basic Promotion
# ---------------------------------------------------------------------------


class TestBasicPromotion:
    """Tests for basic Bronze-to-Silver promotion."""

    def test_promote_produces_output(self, silver: SilverTransformation) -> None:
        meta = silver.promote(table_name="users")
        assert Path(meta["output_path"]).exists()
        assert meta["final_row_count"] > 0

    def test_promote_strips_bronze_metadata(self, silver: SilverTransformation) -> None:
        meta = silver.promote(table_name="users")
        df = pd.read_parquet(meta["output_path"])
        assert "_source_system" not in df.columns
        assert "_batch_id" not in df.columns

    def test_promote_adds_silver_metadata(self, silver: SilverTransformation) -> None:
        meta = silver.promote(table_name="users")
        df = pd.read_parquet(meta["output_path"])
        assert "_silver_promotion_ts" in df.columns
        assert "_silver_promotion_id" in df.columns


# ---------------------------------------------------------------------------
# Tests -- Deduplication
# ---------------------------------------------------------------------------


class TestDeduplication:
    """Tests for deduplication logic."""

    def test_dedup_removes_duplicates(self, silver: SilverTransformation) -> None:
        meta = silver.promote(table_name="users", dedup_keys=["id"])
        # Original has 4 rows with 1 duplicate on "id"
        assert meta["final_row_count"] == 3
        assert meta["rows_removed"] == 1

    def test_dedup_keeps_last(self, silver: SilverTransformation) -> None:
        meta = silver.promote(table_name="users", dedup_keys=["id"])
        df = pd.read_parquet(meta["output_path"])
        bob_row = df[df["id"] == "2"].iloc[0]
        assert bob_row["name"] == "Bob Updated"


# ---------------------------------------------------------------------------
# Tests -- Null Handling
# ---------------------------------------------------------------------------


class TestNullHandling:
    """Tests for null handling rules."""

    def test_fill_nulls(self, silver: SilverTransformation) -> None:
        meta = silver.promote(
            table_name="users",
            null_handling={"email": "unknown@test.com"},
        )
        df = pd.read_parquet(meta["output_path"])
        assert df["email"].isna().sum() == 0
        assert "unknown@test.com" in df["email"].values

    def test_drop_null_rows(self, silver: SilverTransformation) -> None:
        meta = silver.promote(
            table_name="users",
            null_handling={"email": "__drop__"},
        )
        df = pd.read_parquet(meta["output_path"])
        assert df["email"].isna().sum() == 0
        assert meta["final_row_count"] == 3  # 1 row dropped


# ---------------------------------------------------------------------------
# Tests -- Type Casting
# ---------------------------------------------------------------------------


class TestTypeCasting:
    """Tests for type override casting."""

    def test_cast_to_float(self, silver: SilverTransformation) -> None:
        meta = silver.promote(
            table_name="users",
            type_overrides={"amount": "float64"},
        )
        df = pd.read_parquet(meta["output_path"])
        assert df["amount"].dtype == "float64"

    def test_invalid_cast_raises(self, silver: SilverTransformation) -> None:
        with pytest.raises((ValueError, TypeError)):
            silver.promote(
                table_name="users",
                type_overrides={"name": "int64"},
            )


# ---------------------------------------------------------------------------
# Tests -- Schema Enforcement
# ---------------------------------------------------------------------------


class TestSchemaEnforcement:
    """Tests for schema enforcement and evolution."""

    def test_first_promotion_registers_schema(self, silver: SilverTransformation) -> None:
        silver.promote(table_name="users", schema_enforcement=True)
        assert "users" in silver._schema_registry

    def test_second_promotion_with_same_schema_passes(
        self,
        silver: SilverTransformation,
        populated_bronze: dict[str, str],
    ) -> None:
        silver.promote(table_name="users", schema_enforcement=True)
        # Ingest more data with the same schema
        ingestion = BronzeIngestion(storage_path=populated_bronze["bronze"])
        df = pd.DataFrame(
            {"id": ["10"], "name": ["Dave"], "amount": [400.0], "email": ["d@test.com"]}
        )
        ingestion.ingest_dataframe(df=df, table_name="users", source_system="test")
        # Should not raise
        silver.promote(table_name="users", schema_enforcement=True)

    def test_schema_evolution_blocked_by_default(
        self,
        silver: SilverTransformation,
        populated_bronze: dict[str, str],
    ) -> None:
        silver.promote(table_name="users", schema_enforcement=True)
        # Ingest data with an extra column
        ingestion = BronzeIngestion(storage_path=populated_bronze["bronze"])
        df = pd.DataFrame(
            {
                "id": ["20"],
                "name": ["Eve"],
                "amount": [500.0],
                "email": ["e@test.com"],
                "new_column": ["surprise"],
            }
        )
        ingestion.ingest_dataframe(df=df, table_name="users", source_system="test")
        with pytest.raises(SchemaEvolutionError, match="New columns detected"):
            silver.promote(
                table_name="users",
                schema_enforcement=True,
                schema_evolution=False,
            )

    def test_schema_evolution_allowed(
        self,
        silver: SilverTransformation,
        populated_bronze: dict[str, str],
    ) -> None:
        silver.promote(table_name="users", schema_enforcement=True)
        ingestion = BronzeIngestion(storage_path=populated_bronze["bronze"])
        df = pd.DataFrame(
            {
                "id": ["20"],
                "name": ["Eve"],
                "amount": [500.0],
                "email": ["e@test.com"],
                "new_column": ["allowed"],
            }
        )
        ingestion.ingest_dataframe(df=df, table_name="users", source_system="test")
        # Should not raise with evolution enabled
        meta = silver.promote(
            table_name="users",
            schema_enforcement=True,
            schema_evolution=True,
        )
        assert meta["final_row_count"] > 0


# ---------------------------------------------------------------------------
# Tests -- Quality Gate
# ---------------------------------------------------------------------------


class TestQualityGate:
    """Tests for quality gate enforcement."""

    def test_quality_gate_passes(self, silver: SilverTransformation) -> None:
        meta = silver.promote(
            table_name="users",
            quality_checks=[
                {"type": "completeness", "column": "id", "threshold": 1.0},
                {"type": "completeness", "column": "name", "threshold": 1.0},
            ],
        )
        assert meta["quality_score"] == 1.0

    def test_quality_gate_fails(self, silver: SilverTransformation) -> None:
        with pytest.raises(QualityGateFailure):
            silver.promote(
                table_name="users",
                quality_checks=[
                    # email has a null -- 75% completeness
                    {"type": "completeness", "column": "email", "threshold": 1.0},
                ],
            )
