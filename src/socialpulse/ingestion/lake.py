"""Idempotent Parquet lake writer and reader for local folders and `gs://`."""

import datetime as dt
import os
import tempfile
from pathlib import Path
from urllib.parse import unquote

import polars as pl
from fsspec import AbstractFileSystem

from socialpulse.config import get_settings

PARQUET_FILENAME = "part.parquet"
PARQUET_COMPRESSION = "zstd"


def _normalize_date(value: dt.date | str) -> str:
    if isinstance(value, dt.datetime):
        return value.date().isoformat()
    if isinstance(value, dt.date):
        return value.isoformat()
    return dt.date.fromisoformat(value).isoformat()


def _validate_segment(value: str, label: str) -> str:
    if not value or "/" in value or "\\" in value or value in {".", ".."}:
        raise ValueError(f"invalid {label} segment: {value!r}")
    return value


def _normalize_lake_uri(lake_uri: str | Path | None) -> str:
    raw = get_settings().lake_uri if lake_uri is None else lake_uri
    if isinstance(raw, Path):
        base = raw.as_posix()
    else:
        base = raw if "://" in raw else raw.replace("\\", "/")
    base = base.rstrip("/")
    if "://" in base and not base.startswith(("file://", "gs://")):
        raise ValueError(f"unsupported lake URI scheme: {base!r}")
    return base


def _is_gcs_uri(uri: str) -> bool:
    return uri.startswith("gs://")


def _gcs_filesystem() -> AbstractFileSystem:
    """GCS filesystem using Application Default Credentials.

    gcsfs authenticates through google-auth, which (unlike Polars' built-in object_store client)
    understands Workload Identity Federation `external_account` credentials used in CI.
    """
    import gcsfs

    return gcsfs.GCSFileSystem()


def _uri_to_local_path(uri: str) -> Path:
    if not uri.startswith("file://"):
        return Path(uri)
    rest = unquote(uri.removeprefix("file://"))
    # Handle Windows file URIs like file:///C:/path/to/lake -> C:/path/to/lake.
    if len(rest) >= 3 and rest[0] == "/" and rest[1].isalpha() and rest[2] == ":":
        rest = rest[1:]
    return Path(rest)


def partition_uri(
    source: str,
    entity: str,
    date: dt.date | str,
    *,
    lake_uri: str | Path | None = None,
) -> str:
    """Build the canonical Bronze partition URI for a source, entity, and date."""
    clean_source = _validate_segment(source, "source")
    clean_entity = _validate_segment(entity, "entity")
    date_str = _normalize_date(date)
    base = _normalize_lake_uri(lake_uri)
    return f"{base}/bronze/{clean_source}/{clean_entity}/date={date_str}/{PARQUET_FILENAME}"


def write_partition(
    df: pl.DataFrame,
    source: str,
    entity: str,
    date: dt.date | str,
    *,
    lake_uri: str | Path | None = None,
) -> str:
    """Write a partition as a single zstd Parquet file, overwriting any prior write atomically."""
    uri = partition_uri(source, entity, date, lake_uri=lake_uri)
    if _is_gcs_uri(uri):
        # The object only becomes visible when the stream closes, so readers never see a
        # half-written partition and a failed write leaves the previous one intact.
        with _gcs_filesystem().open(uri.removeprefix("gs://"), "wb") as handle:
            df.write_parquet(handle, compression=PARQUET_COMPRESSION)
        return uri

    target = _uri_to_local_path(uri)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=target.parent,
        prefix=".part.",
        suffix=".parquet.tmp",
    )
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        df.write_parquet(tmp_path, compression=PARQUET_COMPRESSION)
        os.replace(tmp_path, target)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    return uri


def read_partition(
    source: str,
    entity: str,
    date: dt.date | str,
    *,
    lake_uri: str | Path | None = None,
) -> pl.DataFrame | None:
    """Read a Bronze partition if it exists, or return None when absent."""
    uri = partition_uri(source, entity, date, lake_uri=lake_uri)
    if _is_gcs_uri(uri):
        try:
            with _gcs_filesystem().open(uri.removeprefix("gs://"), "rb") as handle:
                return pl.read_parquet(handle)
        except FileNotFoundError:
            return None

    target = _uri_to_local_path(uri)
    if not target.exists():
        return None
    return pl.read_parquet(target)
