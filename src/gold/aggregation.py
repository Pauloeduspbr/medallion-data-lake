"""
Gold Layer Aggregation Module
===============================

Builds business-ready datasets from the Silver layer:

* Pre-computed metrics and KPIs
* Star-schema dimensional models (fact + dimension tables)
* Common aggregation patterns (daily/weekly/monthly roll-ups)
* Optimized for BI-tool consumption (Looker, Tableau, Power BI, etc.)

Gold data is the final analytical layer -- curated, documented, and governed.
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

AggFunc = Literal["sum", "count", "mean", "min", "max", "median", "nunique", "std"]
Grain = Literal["daily", "weekly", "monthly", "quarterly", "yearly"]

_GRAIN_TO_FREQ: dict[str, str] = {
    "daily": "D",
    "weekly": "W-MON",
    "monthly": "MS",
    "quarterly": "QS",
    "yearly": "YS",
}


class GoldAggregation:
    """Build Gold-layer datasets from Silver data.

    Parameters
    ----------
    silver_path : str
        Root path of the Silver layer.
    gold_path : str
        Root path of the Gold layer.
    """

    def __init__(self, silver_path: str, gold_path: str) -> None:
        self.silver_path = silver_path.rstrip("/")
        self.gold_path = gold_path.rstrip("/")
        logger.info(
            "GoldAggregation initialized silver=%s gold=%s",
            self.silver_path,
            self.gold_path,
        )

    # ------------------------------------------------------------------
    # Public API -- Metrics
    # ------------------------------------------------------------------

    def build_metric(
        self,
        name: str,
        source_table: str,
        dimensions: list[str],
        measures: dict[str, AggFunc | list[AggFunc]],
        *,
        filters: dict[str, Any] | None = None,
        date_column: str | None = None,
        grain: Grain | None = None,
    ) -> dict[str, Any]:
        """Build an aggregated metric table.

        Parameters
        ----------
        name : str
            Metric name used as the output table identifier.
        source_table : str
            Silver table to read from.
        dimensions : list[str]
            Columns to group by.
        measures : dict
            Mapping of ``column -> aggregation_function(s)``.
            Values can be a single function or a list of functions.
        filters : dict, optional
            Column-value equality filters applied before aggregation.
        date_column : str, optional
            Column containing date/datetime values.  Required when
            ``grain`` is specified.
        grain : str, optional
            Time grain for date roll-up (daily, weekly, monthly, etc.).

        Returns
        -------
        dict
            Metric build metadata.
        """
        build_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc)
        logger.info("Building metric=%s from source=%s", name, source_table)

        df = self._read_silver(source_table)

        # Apply filters
        if filters:
            df = self._apply_filters(df, filters)

        # Apply time grain
        if grain and date_column:
            df = self._apply_time_grain(df, date_column, grain)

        # Perform aggregation
        agg_spec = self._build_agg_spec(measures)
        result = df.groupby(dimensions, as_index=False).agg(**agg_spec)

        # Add Gold metadata
        result["_gold_build_id"] = build_id
        result["_gold_build_ts"] = now.isoformat()
        result["_metric_name"] = name

        output_path = self._write_gold(result, name, now)

        metadata = {
            "build_id": build_id,
            "metric_name": name,
            "source_table": source_table,
            "dimensions": dimensions,
            "measures": {k: v if isinstance(v, list) else [v] for k, v in measures.items()},
            "row_count": len(result),
            "build_ts": now.isoformat(),
            "output_path": output_path,
        }
        logger.info(
            "Metric build complete metric=%s rows=%d path=%s",
            name,
            len(result),
            output_path,
        )
        return metadata

    # ------------------------------------------------------------------
    # Public API -- Star Schema
    # ------------------------------------------------------------------

    def build_star_schema(
        self,
        fact_name: str,
        source_table: str,
        fact_columns: list[str],
        dimension_configs: list[DimensionConfig],
        *,
        measures: dict[str, AggFunc] | None = None,
    ) -> dict[str, Any]:
        """Build a star schema from a denormalized Silver table.

        This helper extracts dimension tables, replaces natural keys with
        surrogate keys in the fact table, and optionally pre-aggregates
        measures.

        Parameters
        ----------
        fact_name : str
            Name for the fact table.
        source_table : str
            Silver table to read.
        fact_columns : list[str]
            Columns that belong in the fact table (measures + foreign keys).
        dimension_configs : list[DimensionConfig]
            Configuration for each dimension to extract.
        measures : dict, optional
            If provided, aggregate fact measures after key replacement.

        Returns
        -------
        dict
            Build metadata including paths to fact and dimension tables.
        """
        build_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc)
        logger.info("Building star schema fact=%s from source=%s", fact_name, source_table)

        df = self._read_silver(source_table)
        dim_paths: dict[str, str] = {}

        for dim_cfg in dimension_configs:
            dim_df, df = self._extract_dimension(df, dim_cfg)
            dim_path = self._write_gold(dim_df, f"dim_{dim_cfg.name}", now)
            dim_paths[dim_cfg.name] = dim_path
            logger.info("Dimension dim_%s written with %d rows", dim_cfg.name, len(dim_df))

        # Build fact table
        available_fact_cols = [c for c in fact_columns if c in df.columns]
        # Include surrogate key columns generated by dimension extraction
        sk_cols = [f"{cfg.name}_sk" for cfg in dimension_configs if f"{cfg.name}_sk" in df.columns]
        fact_df = df[list(set(available_fact_cols + sk_cols))].copy()

        if measures:
            group_cols = [c for c in fact_df.columns if c not in measures]
            agg_spec = {col: pd.NamedAgg(column=col, aggfunc=func) for col, func in measures.items()}
            fact_df = fact_df.groupby(group_cols, as_index=False).agg(**agg_spec)

        fact_df["_gold_build_id"] = build_id
        fact_path = self._write_gold(fact_df, f"fact_{fact_name}", now)

        metadata = {
            "build_id": build_id,
            "fact_table": f"fact_{fact_name}",
            "fact_path": fact_path,
            "fact_row_count": len(fact_df),
            "dimensions": {k: {"path": v} for k, v in dim_paths.items()},
            "build_ts": now.isoformat(),
        }
        logger.info("Star schema build complete fact=%s", fact_name)
        return metadata

    # ------------------------------------------------------------------
    # Public API -- Common Patterns
    # ------------------------------------------------------------------

    def build_daily_snapshot(
        self,
        name: str,
        source_table: str,
        date_column: str,
        dimensions: list[str],
        measures: dict[str, AggFunc],
    ) -> dict[str, Any]:
        """Convenience method for a daily aggregation snapshot.

        Parameters
        ----------
        name : str
            Output table name.
        source_table : str
            Silver source table.
        date_column : str
            Date column for daily grouping.
        dimensions : list[str]
            Non-date dimensions.
        measures : dict
            Column-to-aggregation mapping.

        Returns
        -------
        dict
            Build metadata.
        """
        return self.build_metric(
            name=name,
            source_table=source_table,
            dimensions=[date_column] + dimensions,
            measures=measures,
            date_column=date_column,
            grain="daily",
        )

    def build_running_totals(
        self,
        name: str,
        source_table: str,
        date_column: str,
        partition_columns: list[str],
        value_column: str,
    ) -> dict[str, Any]:
        """Build a running-total table partitioned by given columns.

        Parameters
        ----------
        name : str
            Output table name.
        source_table : str
            Silver source table.
        date_column : str
            Date column for ordering.
        partition_columns : list[str]
            Columns to partition the running total by.
        value_column : str
            Numeric column to accumulate.

        Returns
        -------
        dict
            Build metadata.
        """
        build_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc)
        logger.info("Building running totals metric=%s", name)

        df = self._read_silver(source_table)
        df = df.sort_values(date_column)
        df[f"{value_column}_running_total"] = (
            df.groupby(partition_columns)[value_column].cumsum()
        )

        df["_gold_build_id"] = build_id
        df["_gold_build_ts"] = now.isoformat()

        output_path = self._write_gold(df, name, now)
        return {
            "build_id": build_id,
            "metric_name": name,
            "row_count": len(df),
            "build_ts": now.isoformat(),
            "output_path": output_path,
        }

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _apply_filters(df: pd.DataFrame, filters: dict[str, Any]) -> pd.DataFrame:
        """Apply equality filters to a DataFrame."""
        for col, val in filters.items():
            if col not in df.columns:
                logger.warning("Filter column %s not found, skipping", col)
                continue
            if isinstance(val, list):
                df = df[df[col].isin(val)]
            else:
                df = df[df[col] == val]
        return df

    @staticmethod
    def _apply_time_grain(df: pd.DataFrame, date_column: str, grain: Grain) -> pd.DataFrame:
        """Truncate a date column to the requested grain."""
        freq = _GRAIN_TO_FREQ[grain]
        df = df.copy()
        df[date_column] = pd.to_datetime(df[date_column])
        df[date_column] = df[date_column].dt.to_period(freq[0]).dt.to_timestamp()
        return df

    @staticmethod
    def _build_agg_spec(
        measures: dict[str, AggFunc | list[AggFunc]],
    ) -> dict[str, pd.NamedAgg]:
        """Convert a measures dict to a pandas named-aggregation spec."""
        agg_spec: dict[str, pd.NamedAgg] = {}
        for col, funcs in measures.items():
            if isinstance(funcs, str):
                funcs = [funcs]
            for func in funcs:
                label = f"{col}_{func}" if len(funcs) > 1 else col
                agg_spec[label] = pd.NamedAgg(column=col, aggfunc=func)
        return agg_spec

    @staticmethod
    def _extract_dimension(
        df: pd.DataFrame,
        dim_cfg: DimensionConfig,
    ) -> tuple[pd.DataFrame, pd.DataFrame]:
        """Extract a dimension table and replace natural keys with surrogates.

        Returns the dimension DataFrame and the modified fact DataFrame.
        """
        dim_cols = dim_cfg.columns
        dim_df = df[dim_cols].drop_duplicates().reset_index(drop=True)
        dim_df[f"{dim_cfg.name}_sk"] = range(1, len(dim_df) + 1)

        # Merge surrogate key back to fact
        df = df.merge(dim_df, on=dim_cols, how="left")
        # Drop natural key columns from fact (keep surrogate)
        if dim_cfg.drop_natural_keys:
            df = df.drop(columns=dim_cols)

        return dim_df, df

    def _read_silver(self, table_name: str) -> pd.DataFrame:
        """Read Silver data for a given table."""
        path = f"{self.silver_path}/{table_name}"
        fs, resolved = self._resolve_filesystem(path)
        try:
            dataset = pq.ParquetDataset(resolved, filesystem=fs)
            return dataset.read().to_pandas()
        except Exception as exc:
            logger.error("Failed to read Silver data at %s: %s", path, exc)
            raise

    def _write_gold(self, df: pd.DataFrame, name: str, ts: datetime) -> str:
        """Write a Gold table."""
        date_str = ts.strftime("%Y-%m-%d")
        output_path = f"{self.gold_path}/{name}/_build_date={date_str}/data.parquet"

        table = pa.Table.from_pandas(df, preserve_index=False)
        fs, resolved = self._resolve_filesystem(output_path)

        if not output_path.startswith(("s3://", "gs://")):
            Path(resolved).parent.mkdir(parents=True, exist_ok=True)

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


# ------------------------------------------------------------------
# Supporting data class
# ------------------------------------------------------------------


class DimensionConfig:
    """Configuration for a dimension in a star schema.

    Parameters
    ----------
    name : str
        Dimension name (used for table naming: ``dim_<name>``).
    columns : list[str]
        Columns that make up this dimension.
    drop_natural_keys : bool
        If ``True``, remove the natural-key columns from the fact table
        after surrogate-key assignment.  Defaults to ``True``.
    """

    def __init__(
        self,
        name: str,
        columns: list[str],
        *,
        drop_natural_keys: bool = True,
    ) -> None:
        self.name = name
        self.columns = columns
        self.drop_natural_keys = drop_natural_keys

    def __repr__(self) -> str:
        return f"DimensionConfig(name={self.name!r}, columns={self.columns!r})"
