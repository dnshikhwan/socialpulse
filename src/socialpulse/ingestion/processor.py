"""Hashing and schema-enforced Polars frame builders for Bronze ingestion."""

import hashlib
import unicodedata
from collections.abc import Mapping, Sequence
from typing import Any

import polars as pl

from socialpulse.ingestion.schemas import get_entity_spec


class SchemaValidationError(ValueError):
    """Input records do not match the expected Bronze entity schema."""


def content_hash(text: str) -> str:
    """Return the SHA-256 hex digest of NFC-normalised, edge-trimmed text."""
    normalized = unicodedata.normalize("NFC", text).strip()
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def hash_id(value: str) -> str:
    """Return the SHA-256 hex digest of an identifier (e.g. commenter author ID)."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _validate_columns(
    records: Sequence[Mapping[str, Any]],
    expected_columns: set[str],
    entity: str,
) -> None:
    missing: set[str] = set()
    extra: set[str] = set()
    for record in records:
        keys = set(record.keys())
        missing |= expected_columns - keys
        extra |= keys - expected_columns

    if missing or extra:
        details: list[str] = []
        if missing:
            details.append(f"missing columns: {', '.join(sorted(missing))}")
        if extra:
            details.append(f"extra columns: {', '.join(sorted(extra))}")
        raise SchemaValidationError(f"{entity}: {'; '.join(details)}")


def _cast_expr(name: str, source_dtype: pl.DataType, target_dtype: pl.DataType) -> pl.Expr:
    col = pl.col(name)
    if source_dtype == target_dtype:
        return col
    if source_dtype == pl.String and target_dtype == pl.Date:
        return col.str.to_date()
    if source_dtype == pl.String and isinstance(target_dtype, pl.Datetime):
        return col.str.to_datetime(
            time_unit=target_dtype.time_unit,
            time_zone=target_dtype.time_zone,
        )
    if (
        isinstance(source_dtype, pl.Datetime)
        and source_dtype.time_zone is None
        and isinstance(target_dtype, pl.Datetime)
        and target_dtype.time_zone is not None
    ):
        return col.dt.cast_time_unit(target_dtype.time_unit).dt.replace_time_zone(
            target_dtype.time_zone
        )
    return col.cast(target_dtype)


def to_frame(records: Sequence[Mapping[str, Any]], entity: str) -> pl.DataFrame:
    """Build a typed, primary-key-deduplicated Polars DataFrame for a Bronze entity."""
    spec = get_entity_spec(entity)
    if not records:
        return pl.DataFrame(schema=spec.schema)

    _validate_columns(records, set(spec.schema), entity)

    frame = pl.DataFrame(records, infer_schema_length=None)
    cast_exprs = [
        _cast_expr(name, frame.schema[name], target_dtype)
        for name, target_dtype in spec.schema.items()
    ]
    typed = frame.select(cast_exprs)
    return typed.unique(subset=list(spec.primary_key), keep="last", maintain_order=True)
