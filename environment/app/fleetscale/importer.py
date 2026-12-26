"""Inbound manifest import."""

from __future__ import annotations

import sqlite3
from dataclasses import asdict, dataclass, field
from typing import Any, Iterable, Mapping

from .models import TIER_RANK, ValidationError

PAYLOAD_FIELDS = ("warehouse_id", "dest_warehouse_id", "tier", "weight", "x", "y", "ready_at", "due_at")
_INT_FIELDS = ("weight", "x", "y", "ready_at", "due_at")


@dataclass
class ImportReport:
    manifest_id: str
    rows: int = 0
    inserted: int = 0
    updated: int = 0
    duplicates: int = 0
    conflicts: int = 0
    chunks: int = 0
    commits: int = 0
    failed_chunks: list[dict] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


def validate_row(row: Mapping[str, Any], warehouse_ids: set[str]) -> None:
    """Raise ``ValidationError`` when ``row`` is not an importable parcel record."""
    code = row.get("parcel_code")
    if not isinstance(code, str) or not code:
        raise ValidationError("parcel_code must be a non-empty string")
    for name in _INT_FIELDS:
        value = row.get(name)
        if not isinstance(value, int) or isinstance(value, bool):
            raise ValidationError(f"{name} must be an integer")
    if row["weight"] <= 0:
        raise ValidationError("weight must be positive")
    if row["due_at"] <= row["ready_at"]:
        raise ValidationError("due_at must be after ready_at")
    if row.get("tier") not in TIER_RANK:
        raise ValidationError("unknown tier")
    for name in ("warehouse_id", "dest_warehouse_id"):
        if row.get(name) not in warehouse_ids:
            raise ValidationError(f"unknown {name}")


class ManifestImporter:
    def __init__(self, conn: sqlite3.Connection, chunk_size: int = 500) -> None:
        if chunk_size < 1:
            raise ValidationError("chunk_size must be >= 1")
        self.conn = conn
        self.chunk_size = chunk_size

    def import_rows(self, manifest_id: str, rows: Iterable[Mapping[str, Any]]) -> ImportReport:
        report = ImportReport(manifest_id=manifest_id)
        for row in rows:
            report.rows += 1
            known = {r["id"] for r in self.conn.execute("SELECT id FROM warehouses")}
            validate_row(row, known)
            self.conn.execute(
                "INSERT INTO parcels (manifest_id, parcel_code, warehouse_id, dest_warehouse_id, tier,"
                " weight, x, y, ready_at, due_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (manifest_id, row["parcel_code"], *(row[f] for f in PAYLOAD_FIELDS)),
            )
            self.conn.execute(
                "UPDATE warehouses SET inbound_count = inbound_count + 1, inbound_weight = inbound_weight + ?"
                " WHERE id = ?",
                (row["weight"], row["warehouse_id"]),
            )
            report.inserted += 1
            report.commits += 2
        return report
