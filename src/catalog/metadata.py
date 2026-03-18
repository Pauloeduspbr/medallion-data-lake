"""
Data Catalog & Metadata Module
=================================

Provides a lightweight data catalog for tracking:

* **Table registration** with metadata (schema, owner, description, tags)
* **Lineage** from source through Bronze -> Silver -> Gold
* **Schema versioning** with full history
* **Search** across registered tables by name, tag, or owner

In production this would sit atop AWS Glue Data Catalog, GCP Data Catalog, or
Apache Atlas.  This module provides a portable in-process implementation that
can also persist to JSON for local development and testing.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


# ------------------------------------------------------------------
# Data classes
# ------------------------------------------------------------------


@dataclass
class ColumnSchema:
    """Schema definition for a single column."""

    name: str
    data_type: str
    nullable: bool = True
    description: str = ""
    tags: list[str] = field(default_factory=list)


@dataclass
class SchemaVersion:
    """A versioned snapshot of a table schema."""

    version: int
    columns: list[ColumnSchema]
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    change_description: str = ""


@dataclass
class LineageEdge:
    """A single edge in the lineage graph."""

    source: str
    target: str
    transformation: str
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


@dataclass
class TableEntry:
    """Full catalog entry for a registered table."""

    name: str
    layer: str  # "bronze", "silver", "gold"
    description: str = ""
    owner: str = ""
    tags: list[str] = field(default_factory=list)
    storage_path: str = ""
    schema_versions: list[SchemaVersion] = field(default_factory=list)
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    updated_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    properties: dict[str, Any] = field(default_factory=dict)


# ------------------------------------------------------------------
# Catalog
# ------------------------------------------------------------------


class DataCatalog:
    """In-process data catalog with optional JSON persistence.

    Parameters
    ----------
    persist_path : str, optional
        If provided, the catalog is loaded from (and saved to) this JSON file.
        Useful for local development.  In production, swap this with a
        Glue/BigQuery-backed implementation.
    """

    def __init__(self, persist_path: str | None = None) -> None:
        self._tables: dict[str, TableEntry] = {}
        self._lineage: list[LineageEdge] = []
        self._persist_path = persist_path

        if persist_path and Path(persist_path).exists():
            self._load(persist_path)
            logger.info("Catalog loaded from %s (%d tables)", persist_path, len(self._tables))
        else:
            logger.info("Empty catalog initialized (persist=%s)", persist_path)

    # ------------------------------------------------------------------
    # Table registration
    # ------------------------------------------------------------------

    def register_table(
        self,
        name: str,
        layer: str,
        columns: list[dict[str, Any]],
        *,
        description: str = "",
        owner: str = "",
        tags: list[str] | None = None,
        storage_path: str = "",
        properties: dict[str, Any] | None = None,
    ) -> TableEntry:
        """Register a new table or update an existing one.

        Parameters
        ----------
        name : str
            Fully qualified table name (e.g. ``"bronze.transactions"``).
        layer : str
            Medallion layer: ``"bronze"``, ``"silver"``, or ``"gold"``.
        columns : list[dict]
            Column definitions, each with at least ``"name"`` and ``"data_type"``.
        description : str
            Human-readable table description.
        owner : str
            Owning team or individual.
        tags : list[str], optional
            Searchable tags.
        storage_path : str
            Physical storage location.
        properties : dict, optional
            Arbitrary key-value metadata.

        Returns
        -------
        TableEntry
        """
        now = datetime.now(timezone.utc).isoformat()
        col_schemas = [ColumnSchema(**c) for c in columns]

        if name in self._tables:
            entry = self._tables[name]
            new_version = len(entry.schema_versions) + 1
            entry.schema_versions.append(
                SchemaVersion(
                    version=new_version,
                    columns=col_schemas,
                    change_description=f"Updated at {now}",
                )
            )
            entry.description = description or entry.description
            entry.owner = owner or entry.owner
            entry.tags = tags if tags is not None else entry.tags
            entry.storage_path = storage_path or entry.storage_path
            entry.properties.update(properties or {})
            entry.updated_at = now
            logger.info("Updated table %s (schema v%d)", name, new_version)
        else:
            entry = TableEntry(
                name=name,
                layer=layer,
                description=description,
                owner=owner,
                tags=tags or [],
                storage_path=storage_path,
                schema_versions=[
                    SchemaVersion(version=1, columns=col_schemas, change_description="Initial schema")
                ],
                created_at=now,
                updated_at=now,
                properties=properties or {},
            )
            self._tables[name] = entry
            logger.info("Registered new table %s in layer %s", name, layer)

        self._persist()
        return entry

    def get_table(self, name: str) -> TableEntry | None:
        """Retrieve a table entry by name."""
        return self._tables.get(name)

    def list_tables(
        self,
        *,
        layer: str | None = None,
        owner: str | None = None,
        tag: str | None = None,
    ) -> list[TableEntry]:
        """List tables with optional filters.

        Parameters
        ----------
        layer : str, optional
            Filter by Medallion layer.
        owner : str, optional
            Filter by owner.
        tag : str, optional
            Filter by tag.

        Returns
        -------
        list[TableEntry]
        """
        results = list(self._tables.values())
        if layer:
            results = [t for t in results if t.layer == layer]
        if owner:
            results = [t for t in results if t.owner == owner]
        if tag:
            results = [t for t in results if tag in t.tags]
        return results

    def drop_table(self, name: str) -> bool:
        """Remove a table from the catalog.

        Returns ``True`` if the table existed and was removed.
        """
        if name in self._tables:
            del self._tables[name]
            # Remove lineage edges involving this table
            self._lineage = [
                e for e in self._lineage if e.source != name and e.target != name
            ]
            self._persist()
            logger.info("Dropped table %s", name)
            return True
        return False

    # ------------------------------------------------------------------
    # Lineage
    # ------------------------------------------------------------------

    def add_lineage(
        self,
        source: str,
        target: str,
        transformation: str,
    ) -> LineageEdge:
        """Record a lineage edge between two tables.

        Parameters
        ----------
        source : str
            Source table name.
        target : str
            Target table name.
        transformation : str
            Description of the transformation applied.

        Returns
        -------
        LineageEdge
        """
        edge = LineageEdge(source=source, target=target, transformation=transformation)
        self._lineage.append(edge)
        self._persist()
        logger.info("Lineage recorded: %s -> %s (%s)", source, target, transformation)
        return edge

    def get_lineage(self, table_name: str) -> dict[str, list[LineageEdge]]:
        """Get upstream and downstream lineage for a table.

        Returns
        -------
        dict
            ``{"upstream": [...], "downstream": [...]}``
        """
        upstream = [e for e in self._lineage if e.target == table_name]
        downstream = [e for e in self._lineage if e.source == table_name]
        return {"upstream": upstream, "downstream": downstream}

    def get_full_lineage(self, table_name: str) -> list[str]:
        """Trace the full lineage path from source to the given table.

        Returns a list of table names representing the path from the
        ultimate source to ``table_name``.
        """
        path: list[str] = [table_name]
        visited: set[str] = {table_name}
        current = table_name

        while True:
            upstream_edges = [e for e in self._lineage if e.target == current]
            if not upstream_edges:
                break
            parent = upstream_edges[0].source
            if parent in visited:
                break  # Cycle protection
            path.insert(0, parent)
            visited.add(parent)
            current = parent

        return path

    # ------------------------------------------------------------------
    # Schema versioning
    # ------------------------------------------------------------------

    def get_schema_history(self, table_name: str) -> list[SchemaVersion]:
        """Return the full schema version history for a table."""
        entry = self._tables.get(table_name)
        if entry is None:
            return []
        return entry.schema_versions

    def get_current_schema(self, table_name: str) -> SchemaVersion | None:
        """Return the latest schema version for a table."""
        history = self.get_schema_history(table_name)
        return history[-1] if history else None

    # ------------------------------------------------------------------
    # Search
    # ------------------------------------------------------------------

    def search(
        self,
        query: str,
        *,
        fields: list[str] | None = None,
    ) -> list[TableEntry]:
        """Search the catalog using a case-insensitive substring match.

        Parameters
        ----------
        query : str
            Search term.
        fields : list[str], optional
            Fields to search in.  Defaults to
            ``["name", "description", "owner", "tags"]``.

        Returns
        -------
        list[TableEntry]
        """
        if fields is None:
            fields = ["name", "description", "owner", "tags"]

        query_lower = query.lower()
        results: list[TableEntry] = []

        for entry in self._tables.values():
            matched = False
            for f in fields:
                value = getattr(entry, f, None)
                if value is None:
                    continue
                if isinstance(value, str) and query_lower in value.lower():
                    matched = True
                    break
                if isinstance(value, list):
                    if any(query_lower in str(v).lower() for v in value):
                        matched = True
                        break
            if matched:
                results.append(entry)

        logger.debug("Search for %r returned %d results", query, len(results))
        return results

    # ------------------------------------------------------------------
    # Persistence helpers
    # ------------------------------------------------------------------

    def _persist(self) -> None:
        """Save catalog state to disk if a persist path was provided."""
        if not self._persist_path:
            return
        data = {
            "tables": {name: asdict(entry) for name, entry in self._tables.items()},
            "lineage": [asdict(edge) for edge in self._lineage],
        }
        path = Path(self._persist_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")

    def _load(self, path: str) -> None:
        """Load catalog state from a JSON file."""
        raw = json.loads(Path(path).read_text(encoding="utf-8"))

        for name, tdata in raw.get("tables", {}).items():
            schema_versions = []
            for sv in tdata.get("schema_versions", []):
                cols = [ColumnSchema(**c) for c in sv.get("columns", [])]
                schema_versions.append(
                    SchemaVersion(
                        version=sv["version"],
                        columns=cols,
                        created_at=sv.get("created_at", ""),
                        change_description=sv.get("change_description", ""),
                    )
                )
            self._tables[name] = TableEntry(
                name=tdata["name"],
                layer=tdata["layer"],
                description=tdata.get("description", ""),
                owner=tdata.get("owner", ""),
                tags=tdata.get("tags", []),
                storage_path=tdata.get("storage_path", ""),
                schema_versions=schema_versions,
                created_at=tdata.get("created_at", ""),
                updated_at=tdata.get("updated_at", ""),
                properties=tdata.get("properties", {}),
            )

        for edata in raw.get("lineage", []):
            self._lineage.append(LineageEdge(**edata))
