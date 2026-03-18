"""
Bronze Layer Ingestion Module
=============================

Handles raw data ingestion into the Bronze layer of the Medallion architecture.
Data is stored as-is with no semantic transformations -- only metadata enrichment
(source system, ingestion timestamp, batch ID) and date-based partitioning.

Supported sources: CSV, JSON, Parquet, and relational databases (via SQLAlchemy).
"""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import sqlalchemy as sa

logger = logging.getLogger(__name__)

SourceFormat = Literal["csv", "json", "parquet"]


class BronzeIngestion:
    """Ingest raw data into the Bronze layer with metadata and partitioning.

    The Bronze layer is the single source of truth for raw data.  Every record
    is stored exactly as received, augmented with:

    * ``_source_system`` -- identifier for the upstream system
    * ``_ingestion_ts`` -- UTC timestamp of ingestion
    * ``_batch_id`` -- unique ID for the ingestion batch
    * ``_source_file`` -- original file name or query fingerprint

    Data is partitioned by ingestion date (``_ingestion_date=YYYY-MM-DD``) so
    that downstream consumers can efficiently read incremental slices.

    Parameters
    ----------
    storage_path : str
        Root path for the Bronze layer.  Can be a local path, an ``s3://``
        URI, or a ``gs://`` URI.  The class writes Parquet files under
        ``<storage_path>/<table_name>/_ingestion_date=<date>/``.
    """

    def __init__(self, storage_path: str) -> None:
        self.storage_path = storage_path.rstrip("/")
        self._validate_storage_path()
        logger.info("BronzeIngestion initialized with storage_path=%s", self.storage_path)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def ingest_csv(
        self,
        source_path: str,
        table_name: str,
        source_system: str,
        *,
        delimiter: str = ",",
        encoding: str = "utf-8",
        read_options: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Ingest a CSV file into the Bronze layer.

        Parameters
        ----------
        source_path : str
            Path to the CSV file.
        table_name : str
            Logical table name used for partitioning and cataloging.
        source_system : str
            Identifier for the source system (e.g. ``"core_banking"``).
        delimiter : str
            Column delimiter. Defaults to ``","`` .
        encoding : str
            File encoding. Defaults to ``"utf-8"``.
        read_options : dict, optional
            Additional keyword arguments forwarded to :func:`pandas.read_csv`.

        Returns
        -------
        dict
            Ingestion metadata including ``batch_id``, ``row_count``,
            ``output_path``, and ``ingestion_ts``.
        """
        read_options = read_options or {}
        logger.info(
            "Ingesting CSV source_path=%s table=%s source=%s",
            source_path,
            table_name,
            source_system,
        )
        df = pd.read_csv(
            source_path,
            delimiter=delimiter,
            encoding=encoding,
            **read_options,
        )
        return self._write_bronze(df, table_name, source_system, source_file=source_path)

    def ingest_json(
        self,
        source_path: str,
        table_name: str,
        source_system: str,
        *,
        lines: bool = True,
        read_options: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Ingest a JSON / JSON-Lines file into the Bronze layer.

        Parameters
        ----------
        source_path : str
            Path to the JSON file.
        table_name : str
            Logical table name.
        source_system : str
            Source system identifier.
        lines : bool
            If ``True`` (default), read as JSON Lines (one object per line).
        read_options : dict, optional
            Additional keyword arguments forwarded to :func:`pandas.read_json`.

        Returns
        -------
        dict
            Ingestion metadata.
        """
        read_options = read_options or {}
        logger.info(
            "Ingesting JSON source_path=%s table=%s source=%s",
            source_path,
            table_name,
            source_system,
        )
        df = pd.read_json(source_path, lines=lines, **read_options)
        return self._write_bronze(df, table_name, source_system, source_file=source_path)

    def ingest_parquet(
        self,
        source_path: str,
        table_name: str,
        source_system: str,
        *,
        columns: list[str] | None = None,
    ) -> dict[str, Any]:
        """Ingest a Parquet file into the Bronze layer.

        Parameters
        ----------
        source_path : str
            Path to the Parquet file.
        table_name : str
            Logical table name.
        source_system : str
            Source system identifier.
        columns : list[str], optional
            Subset of columns to read.

        Returns
        -------
        dict
            Ingestion metadata.
        """
        logger.info(
            "Ingesting Parquet source_path=%s table=%s source=%s",
            source_path,
            table_name,
            source_system,
        )
        df = pd.read_parquet(source_path, columns=columns)
        return self._write_bronze(df, table_name, source_system, source_file=source_path)

    def ingest_from_database(
        self,
        connection_string: str,
        query: str,
        table_name: str,
        source_system: str,
        *,
        params: dict[str, Any] | None = None,
        chunk_size: int | None = None,
    ) -> dict[str, Any]:
        """Ingest data from a relational database via SQLAlchemy.

        Parameters
        ----------
        connection_string : str
            SQLAlchemy connection string, e.g.
            ``"postgresql://user:pass@host:5432/mydb"``.
        query : str
            SQL query to execute.
        table_name : str
            Logical table name.
        source_system : str
            Source system identifier.
        params : dict, optional
            Bind parameters for the SQL query.
        chunk_size : int, optional
            If set, read in chunks and concatenate.  Useful for large
            result sets that should not be held entirely in memory.

        Returns
        -------
        dict
            Ingestion metadata.
        """
        logger.info(
            "Ingesting from database table=%s source=%s",
            table_name,
            source_system,
        )
        engine = sa.create_engine(connection_string)
        try:
            if chunk_size:
                chunks: list[pd.DataFrame] = []
                for chunk in pd.read_sql(query, engine, params=params, chunksize=chunk_size):
                    chunks.append(chunk)
                df = pd.concat(chunks, ignore_index=True)
            else:
                df = pd.read_sql(query, engine, params=params)
        finally:
            engine.dispose()

        query_fingerprint = hashlib.sha256(query.encode()).hexdigest()[:12]
        source_file = f"query:{query_fingerprint}"
        return self._write_bronze(df, table_name, source_system, source_file=source_file)

    def ingest_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
        source_system: str,
        *,
        source_file: str = "dataframe",
    ) -> dict[str, Any]:
        """Ingest an already-loaded DataFrame into the Bronze layer.

        Parameters
        ----------
        df : pd.DataFrame
            DataFrame to ingest.
        table_name : str
            Logical table name.
        source_system : str
            Source system identifier.
        source_file : str
            Descriptive label for the source.

        Returns
        -------
        dict
            Ingestion metadata.
        """
        logger.info(
            "Ingesting DataFrame table=%s source=%s rows=%d",
            table_name,
            source_system,
            len(df),
        )
        return self._write_bronze(df, table_name, source_system, source_file=source_file)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _write_bronze(
        self,
        df: pd.DataFrame,
        table_name: str,
        source_system: str,
        source_file: str,
    ) -> dict[str, Any]:
        """Enrich a DataFrame with metadata and write to Bronze storage.

        This is the single write path for all ingestion methods.  It:

        1. Generates a unique ``batch_id``.
        2. Adds metadata columns (``_source_system``, ``_ingestion_ts``,
           ``_batch_id``, ``_source_file``).
        3. Partitions the output by ``_ingestion_date``.
        4. Writes the result as Parquet.

        Returns ingestion metadata for downstream tracking.
        """
        batch_id = str(uuid.uuid4())
        ingestion_ts = datetime.now(timezone.utc)
        ingestion_date = ingestion_ts.strftime("%Y-%m-%d")

        # Metadata enrichment -- no transformations on source columns
        df = df.copy()
        df["_source_system"] = source_system
        df["_ingestion_ts"] = ingestion_ts.isoformat()
        df["_batch_id"] = batch_id
        df["_source_file"] = source_file

        # Build output path with date partition
        output_path = (
            f"{self.storage_path}/{table_name}"
            f"/_ingestion_date={ingestion_date}"
            f"/{batch_id}.parquet"
        )

        self._write_parquet(df, output_path)

        metadata = {
            "batch_id": batch_id,
            "table_name": table_name,
            "source_system": source_system,
            "source_file": source_file,
            "ingestion_ts": ingestion_ts.isoformat(),
            "ingestion_date": ingestion_date,
            "row_count": len(df),
            "column_count": len(df.columns),
            "columns": list(df.columns),
            "output_path": output_path,
        }

        logger.info(
            "Bronze write complete batch_id=%s table=%s rows=%d path=%s",
            batch_id,
            table_name,
            len(df),
            output_path,
        )
        self._write_manifest(metadata, table_name, ingestion_date, batch_id)
        return metadata

    def _write_parquet(self, df: pd.DataFrame, output_path: str) -> None:
        """Write a DataFrame to Parquet at the given path.

        Handles both local filesystem and cloud storage (S3/GCS) via
        PyArrow's filesystem abstraction.
        """
        table = pa.Table.from_pandas(df, preserve_index=False)

        if output_path.startswith("s3://"):
            fs = pa.fs.S3FileSystem()
            path = output_path.replace("s3://", "")
        elif output_path.startswith("gs://"):
            fs = pa.fs.GcsFileSystem()
            path = output_path.replace("gs://", "")
        else:
            fs = pa.fs.LocalFileSystem()
            path = output_path
            # Ensure parent directory exists for local writes
            Path(path).parent.mkdir(parents=True, exist_ok=True)

        pq.write_table(table, path, filesystem=fs)

    def _write_manifest(
        self,
        metadata: dict[str, Any],
        table_name: str,
        ingestion_date: str,
        batch_id: str,
    ) -> None:
        """Persist a JSON manifest alongside the Parquet data.

        The manifest makes it easy for downstream consumers and the data
        catalog to discover what was written without scanning Parquet
        footers.
        """
        manifest_path = (
            f"{self.storage_path}/{table_name}"
            f"/_ingestion_date={ingestion_date}"
            f"/{batch_id}_manifest.json"
        )
        manifest_content = json.dumps(metadata, indent=2, default=str)

        if manifest_path.startswith(("s3://", "gs://")):
            # For cloud paths, use PyArrow filesystem
            if manifest_path.startswith("s3://"):
                fs = pa.fs.S3FileSystem()
                path = manifest_path.replace("s3://", "")
            else:
                fs = pa.fs.GcsFileSystem()
                path = manifest_path.replace("gs://", "")
            with fs.open_output_stream(path) as f:
                f.write(manifest_content.encode("utf-8"))
        else:
            Path(manifest_path).parent.mkdir(parents=True, exist_ok=True)
            Path(manifest_path).write_text(manifest_content, encoding="utf-8")

        logger.debug("Manifest written to %s", manifest_path)

    def _validate_storage_path(self) -> None:
        """Validate the storage path is a supported scheme."""
        valid_prefixes = ("s3://", "gs://", "/", "./")
        if not any(self.storage_path.startswith(p) for p in valid_prefixes):
            raise ValueError(
                f"storage_path must start with one of {valid_prefixes}, "
                f"got: {self.storage_path!r}"
            )
