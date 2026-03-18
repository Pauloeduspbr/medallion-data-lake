"""
Silver Layer Transformation Module
====================================

Promotes data from Bronze to Silver by applying:

* Deduplication on configurable key columns
* Null handling and type casting
* Schema enforcement (with optional evolution)
* SCD Type 2 tracking for slowly changing dimensions
* Quality gate validation before final write

The Silver layer is the "single version of the truth" -- clean, typed, and
ready for analytical consumption or Gold-layer aggregation.
"""

from __future__ import annotations

import hashlib
import logging
import uuid
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.quality.checks import DataQualityChecker, QualityReport

logger = logging.getLogger(__name__)


class SchemaEvolutionError(Exception):
    """Raised when an incoming schema is incompatible and evolution is disabled."""


class QualityGateFailure(Exception):
    """Raised when data fails the quality gate threshold."""


class SilverTransformation:
    """Clean and promote data from Bronze to Silver.

    Parameters
    ----------
    bronze_path : str
        Root path of the Bronze layer.
    silver_path : str
        Root path of the Silver layer.
    quality_threshold : float
        Minimum quality score (0.0 -- 1.0) required to pass the quality gate.
        Defaults to ``0.95``.
    """

    def __init__(
        self,
        bronze_path: str,
        silver_path: str,
        *,
        quality_threshold: float = 0.95,
    ) -> None:
        self.bronze_path = bronze_path.rstrip("/")
        self.silver_path = silver_path.rstrip("/")
        self.quality_threshold = quality_threshold
        self._schema_registry: dict[str, pa.Schema] = {}
        self._quality_checker = DataQualityChecker()
        logger.info(
            "SilverTransformation initialized bronze=%s silver=%s threshold=%.2f",
            self.bronze_path,
            self.silver_path,
            self.quality_threshold,
        )

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def promote(
        self,
        table_name: str,
        *,
        dedup_keys: list[str] | None = None,
        schema_enforcement: bool = True,
        schema_evolution: bool = False,
        scd_type_2_keys: list[str] | None = None,
        null_handling: dict[str, Any] | None = None,
        type_overrides: dict[str, str] | None = None,
        quality_checks: list[dict[str, Any]] | None = None,
        ingestion_date: str | None = None,
    ) -> dict[str, Any]:
        """Promote a Bronze table to Silver.

        Parameters
        ----------
        table_name : str
            Logical table name in the Bronze layer.
        dedup_keys : list[str], optional
            Columns used for deduplication.  The most recent record
            (by ``_ingestion_ts``) is kept.
        schema_enforcement : bool
            If ``True``, enforce the registered schema.
        schema_evolution : bool
            If ``True``, allow additive schema changes (new nullable columns).
            Only effective when ``schema_enforcement`` is also ``True``.
        scd_type_2_keys : list[str], optional
            Business key columns for SCD Type 2 processing.
        null_handling : dict, optional
            Mapping of ``column -> fill_value`` for null replacement.
        type_overrides : dict, optional
            Mapping of ``column -> pandas_dtype`` for explicit type casting.
        quality_checks : list[dict], optional
            Quality check definitions passed to :class:`DataQualityChecker`.
        ingestion_date : str, optional
            Process only this ingestion date partition (``YYYY-MM-DD``).
            If ``None``, process the latest available partition.

        Returns
        -------
        dict
            Promotion metadata including row counts, quality score, and paths.

        Raises
        ------
        QualityGateFailure
            If the quality score is below ``quality_threshold``.
        SchemaEvolutionError
            If schema enforcement is on, evolution is off, and the incoming
            schema has incompatible changes.
        """
        logger.info("Promoting table=%s to Silver", table_name)
        promotion_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc)

        # 1. Read Bronze data
        df = self._read_bronze(table_name, ingestion_date)
        initial_count = len(df)
        logger.info("Read %d rows from Bronze for table=%s", initial_count, table_name)

        # 2. Strip Bronze metadata columns (keep for lineage, drop from payload)
        bronze_meta_cols = ["_source_system", "_ingestion_ts", "_batch_id", "_source_file"]
        source_system = df["_source_system"].iloc[0] if "_source_system" in df.columns else "unknown"
        df = df.drop(columns=[c for c in bronze_meta_cols if c in df.columns], errors="ignore")

        # 3. Null handling
        if null_handling:
            df = self._handle_nulls(df, null_handling)

        # 4. Type casting
        if type_overrides:
            df = self._cast_types(df, type_overrides)

        # 5. Deduplication
        if dedup_keys:
            df = self._deduplicate(df, dedup_keys)

        # 6. Schema enforcement
        if schema_enforcement:
            df = self._enforce_schema(df, table_name, allow_evolution=schema_evolution)

        # 7. Quality gate
        quality_report: QualityReport | None = None
        if quality_checks:
            quality_report = self._quality_checker.run_checks(df, quality_checks)
            if quality_report.score < self.quality_threshold:
                logger.error(
                    "Quality gate FAILED for table=%s score=%.4f threshold=%.4f",
                    table_name,
                    quality_report.score,
                    self.quality_threshold,
                )
                raise QualityGateFailure(
                    f"Quality score {quality_report.score:.4f} is below "
                    f"threshold {self.quality_threshold:.4f} for table {table_name}"
                )
            logger.info("Quality gate PASSED score=%.4f", quality_report.score)

        # 8. SCD Type 2
        if scd_type_2_keys:
            df = self._apply_scd_type_2(df, table_name, scd_type_2_keys)

        # 9. Add Silver metadata
        df["_silver_promotion_ts"] = now.isoformat()
        df["_silver_promotion_id"] = promotion_id

        # 10. Write to Silver
        output_path = self._write_silver(df, table_name, now)
        final_count = len(df)

        metadata = {
            "promotion_id": promotion_id,
            "table_name": table_name,
            "source_system": source_system,
            "promotion_ts": now.isoformat(),
            "initial_row_count": initial_count,
            "final_row_count": final_count,
            "rows_removed": initial_count - final_count,
            "quality_score": quality_report.score if quality_report else None,
            "output_path": output_path,
        }
        logger.info(
            "Silver promotion complete promotion_id=%s table=%s rows=%d",
            promotion_id,
            table_name,
            final_count,
        )
        return metadata

    # ------------------------------------------------------------------
    # Null handling
    # ------------------------------------------------------------------

    def _handle_nulls(self, df: pd.DataFrame, rules: dict[str, Any]) -> pd.DataFrame:
        """Apply null-handling rules.

        Parameters
        ----------
        df : pd.DataFrame
            Input data.
        rules : dict
            Mapping of ``column -> fill_value``.  Special values:

            * ``"__drop__"`` -- drop rows where the column is null.
            * Any other value -- fill nulls with that value.
        """
        for column, action in rules.items():
            if column not in df.columns:
                logger.warning("Null-handling: column %s not found, skipping", column)
                continue
            if action == "__drop__":
                before = len(df)
                df = df.dropna(subset=[column])
                logger.debug("Dropped %d rows with null %s", before - len(df), column)
            else:
                df[column] = df[column].fillna(action)
                logger.debug("Filled nulls in %s with %r", column, action)
        return df

    # ------------------------------------------------------------------
    # Type casting
    # ------------------------------------------------------------------

    @staticmethod
    def _cast_types(df: pd.DataFrame, type_overrides: dict[str, str]) -> pd.DataFrame:
        """Cast columns to the specified pandas dtypes."""
        for column, dtype in type_overrides.items():
            if column not in df.columns:
                logger.warning("Type override: column %s not found, skipping", column)
                continue
            try:
                if dtype in ("datetime64", "datetime64[ns]"):
                    df[column] = pd.to_datetime(df[column], utc=True)
                else:
                    df[column] = df[column].astype(dtype)
                logger.debug("Cast %s to %s", column, dtype)
            except (ValueError, TypeError) as exc:
                logger.error("Failed to cast %s to %s: %s", column, dtype, exc)
                raise
        return df

    # ------------------------------------------------------------------
    # Deduplication
    # ------------------------------------------------------------------

    @staticmethod
    def _deduplicate(df: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
        """Remove duplicates keeping the last occurrence (most recent by index)."""
        before = len(df)
        df = df.drop_duplicates(subset=keys, keep="last").reset_index(drop=True)
        removed = before - len(df)
        if removed:
            logger.info("Deduplication removed %d rows on keys=%s", removed, keys)
        return df

    # ------------------------------------------------------------------
    # Schema enforcement
    # ------------------------------------------------------------------

    def _enforce_schema(
        self,
        df: pd.DataFrame,
        table_name: str,
        *,
        allow_evolution: bool = False,
    ) -> pd.DataFrame:
        """Enforce (and optionally evolve) the registered schema.

        On first encounter the schema is registered automatically.
        Subsequent calls validate incoming data against the registered schema.
        """
        incoming_schema = pa.Schema.from_pandas(df)

        if table_name not in self._schema_registry:
            self._schema_registry[table_name] = incoming_schema
            logger.info("Registered initial schema for table=%s", table_name)
            return df

        registered = self._schema_registry[table_name]
        registered_names = set(registered.names)
        incoming_names = set(incoming_schema.names)

        # Check for removed columns
        missing = registered_names - incoming_names
        if missing:
            raise SchemaEvolutionError(
                f"Columns removed from table {table_name}: {missing}. "
                "This is a breaking change."
            )

        # Check for new columns
        added = incoming_names - registered_names
        if added and not allow_evolution:
            raise SchemaEvolutionError(
                f"New columns detected in table {table_name}: {added}. "
                "Enable schema_evolution=True to allow additive changes."
            )

        if added and allow_evolution:
            self._schema_registry[table_name] = incoming_schema
            logger.info("Schema evolved for table=%s, new columns: %s", table_name, added)

        # Check for type changes on existing columns
        for name in registered_names & incoming_names:
            reg_type = registered.field(name).type
            inc_type = incoming_schema.field(name).type
            if reg_type != inc_type:
                raise SchemaEvolutionError(
                    f"Type change for {table_name}.{name}: "
                    f"{reg_type} -> {inc_type}. Type changes are not allowed."
                )

        return df

    # ------------------------------------------------------------------
    # SCD Type 2
    # ------------------------------------------------------------------

    def _apply_scd_type_2(
        self,
        incoming: pd.DataFrame,
        table_name: str,
        business_keys: list[str],
    ) -> pd.DataFrame:
        """Apply Slowly Changing Dimension Type 2 logic.

        * Existing records whose non-key columns have changed get their
          ``_valid_to`` set to now and ``_is_current`` set to ``False``.
        * New / changed records are appended with ``_valid_from = now``,
          ``_valid_to = None``, and ``_is_current = True``.
        * A row hash (``_row_hash``) is computed over non-key, non-meta
          columns to detect changes efficiently.
        """
        now = datetime.now(timezone.utc).isoformat()
        meta_cols = {"_valid_from", "_valid_to", "_is_current", "_row_hash",
                     "_silver_promotion_ts", "_silver_promotion_id"}

        # Compute row hash for incoming data
        hash_cols = [c for c in incoming.columns if c not in set(business_keys) | meta_cols]
        incoming["_row_hash"] = incoming[hash_cols].apply(
            lambda row: hashlib.sha256(str(row.values).encode()).hexdigest(), axis=1
        )

        # Try reading existing Silver data
        existing = self._read_silver_current(table_name)

        if existing is None or existing.empty:
            # First load -- all records are new
            incoming["_valid_from"] = now
            incoming["_valid_to"] = None
            incoming["_is_current"] = True
            return incoming

        # Merge on business keys
        merged = incoming.merge(
            existing[business_keys + ["_row_hash", "_valid_from"]],
            on=business_keys,
            how="left",
            suffixes=("_new", "_existing"),
        )

        # Identify changed and new rows
        changed_mask = (
            merged["_row_hash_existing"].notna()
            & (merged["_row_hash_new"] != merged["_row_hash_existing"])
        )
        new_mask = merged["_row_hash_existing"].isna()

        # Build result: unchanged existing + expired existing + new/changed incoming
        unchanged_keys = set(
            tuple(row) for _, row in merged.loc[~changed_mask & ~new_mask, business_keys].iterrows()
        )

        # Expire changed records in existing
        expired = existing.copy()
        expired_mask = expired[business_keys].apply(tuple, axis=1).isin(
            set(tuple(row) for _, row in merged.loc[changed_mask, business_keys].iterrows())
        )
        expired.loc[expired_mask, "_valid_to"] = now
        expired.loc[expired_mask, "_is_current"] = False

        # New incoming records (new + changed)
        new_records = incoming.loc[
            merged.index[changed_mask | new_mask]
        ].copy()
        new_records["_row_hash"] = new_records.get("_row_hash_new", new_records.get("_row_hash"))
        new_records["_valid_from"] = now
        new_records["_valid_to"] = None
        new_records["_is_current"] = True

        # Drop merge artifacts
        for col in list(new_records.columns):
            if col.endswith("_new") or col.endswith("_existing"):
                new_records = new_records.drop(columns=[col], errors="ignore")

        result = pd.concat([expired, new_records], ignore_index=True)
        logger.info(
            "SCD Type 2: %d expired, %d new/changed for table=%s",
            expired_mask.sum(),
            len(new_records),
            table_name,
        )
        return result

    # ------------------------------------------------------------------
    # I/O helpers
    # ------------------------------------------------------------------

    def _read_bronze(self, table_name: str, ingestion_date: str | None = None) -> pd.DataFrame:
        """Read Bronze data for a given table and optional date partition."""
        if ingestion_date:
            path = f"{self.bronze_path}/{table_name}/_ingestion_date={ingestion_date}"
        else:
            path = f"{self.bronze_path}/{table_name}"

        fs, resolved = self._resolve_filesystem(path)
        try:
            dataset = pq.ParquetDataset(resolved, filesystem=fs)
            return dataset.read().to_pandas()
        except Exception as exc:
            logger.error("Failed to read Bronze data at %s: %s", path, exc)
            raise

    def _read_silver_current(self, table_name: str) -> pd.DataFrame | None:
        """Read the current Silver snapshot for SCD Type 2 comparison."""
        path = f"{self.silver_path}/{table_name}"
        fs, resolved = self._resolve_filesystem(path)
        try:
            dataset = pq.ParquetDataset(resolved, filesystem=fs)
            df = dataset.read().to_pandas()
            if "_is_current" in df.columns:
                return df[df["_is_current"] == True]  # noqa: E712
            return df
        except Exception:
            logger.debug("No existing Silver data for table=%s (first load)", table_name)
            return None

    def _write_silver(self, df: pd.DataFrame, table_name: str, ts: datetime) -> str:
        """Write the promoted DataFrame to Silver storage."""
        date_str = ts.strftime("%Y-%m-%d")
        output_path = f"{self.silver_path}/{table_name}/_promotion_date={date_str}/data.parquet"

        table = pa.Table.from_pandas(df, preserve_index=False)
        fs, resolved = self._resolve_filesystem(output_path)

        if not output_path.startswith(("s3://", "gs://")):
            from pathlib import Path as _Path
            _Path(resolved).parent.mkdir(parents=True, exist_ok=True)

        pq.write_table(table, resolved, filesystem=fs)
        return output_path

    @staticmethod
    def _resolve_filesystem(path: str) -> tuple[pa.fs.FileSystem, str]:
        """Return the appropriate PyArrow filesystem and resolved path."""
        if path.startswith("s3://"):
            return pa.fs.S3FileSystem(), path.replace("s3://", "")
        if path.startswith("gs://"):
            return pa.fs.GcsFileSystem(), path.replace("gs://", "")
        return pa.fs.LocalFileSystem(), path
