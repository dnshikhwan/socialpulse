import datetime as dt
from pathlib import Path

import fsspec
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from socialpulse.ingestion import lake
from socialpulse.ingestion.lake import partition_uri, read_partition, write_partition
from socialpulse.ingestion.processor import to_frame


def _sample_channels(subscriber_count: int, snapshot_date: dt.date) -> pl.DataFrame:
    return to_frame(
        [
            {
                "channel_id": "UCX6OQ3DkcsbYNE6H8uQQuVA",
                "handle": "@MrBeast",
                "title": "MrBeast",
                "subscriber_count": subscriber_count,
                "view_count": 50_000_000_000,
                "video_count": 800,
                "snapshot_date": snapshot_date,
                "ingested_at": dt.datetime(2026, 4, 10, 12, 0, tzinfo=dt.UTC),
            }
        ],
        "youtube/channels",
    )


def test_partition_uri_uses_settings_default():
    uri = partition_uri("youtube", "channels", dt.date(2026, 4, 10))
    assert uri == "file://./data/lake/bronze/youtube/channels/date=2026-04-10/part.parquet"


def test_partition_uri_respects_gcs_env_and_strips_trailing_slash(monkeypatch):
    monkeypatch.setenv("LAKE_URI", "gs://socialpulse-lake/prod/")
    uri = partition_uri("bluesky", "posts", "2026-04-10")
    assert uri == "gs://socialpulse-lake/prod/bronze/bluesky/posts/date=2026-04-10/part.parquet"


@pytest.mark.parametrize(
    ("source", "entity", "date_val", "lake_uri"),
    [
        ("../bad", "channels", "2026-04-10", "file://./lake"),
        ("youtube", "a/b", "2026-04-10", "file://./lake"),
        ("youtube", "channels", "not-a-date", "file://./lake"),
        ("youtube", "channels", "2026-04-10", "s3://unsupported-bucket"),
    ],
)
def test_partition_uri_rejects_invalid_inputs(source, entity, date_val, lake_uri):
    with pytest.raises(ValueError):
        partition_uri(source, entity, date_val, lake_uri=lake_uri)


def test_round_trip_write_and_read_on_tmp_path_and_file_uri(tmp_path: Path):
    day = dt.date(2026, 4, 10)
    df = _sample_channels(300_000_000, day)

    # Plain Path lake root
    lake_dir = tmp_path / "lake_path"
    uri = write_partition(df, "youtube", "channels", day, lake_uri=lake_dir)
    assert uri.endswith("/bronze/youtube/channels/date=2026-04-10/part.parquet")
    loaded = read_partition("youtube", "channels", day, lake_uri=lake_dir)
    assert loaded is not None
    assert_frame_equal(loaded, df)

    # file:// URI lake root (matching Windows/Linux Path.as_uri())
    file_uri = (tmp_path / "lake_uri").as_uri()
    write_partition(df, "youtube", "channels", day, lake_uri=file_uri)
    loaded_from_uri = read_partition("youtube", "channels", day, lake_uri=file_uri)
    assert loaded_from_uri is not None
    assert_frame_equal(loaded_from_uri, df)


def test_read_partition_returns_none_when_missing(tmp_path: Path):
    assert read_partition("youtube", "channels", dt.date(2026, 4, 10), lake_uri=tmp_path) is None


def test_write_partition_is_idempotent_and_leaves_single_file(tmp_path: Path):
    day = dt.date(2026, 4, 10)
    first = _sample_channels(300_000_000, day)
    second = _sample_channels(300_500_000, day)

    write_partition(first, "youtube", "channels", day, lake_uri=tmp_path)
    write_partition(second, "youtube", "channels", day, lake_uri=tmp_path)

    partition_dir = tmp_path / "bronze" / "youtube" / "channels" / "date=2026-04-10"
    files = list(partition_dir.iterdir())
    assert [f.name for f in files] == ["part.parquet"]

    loaded = read_partition("youtube", "channels", day, lake_uri=tmp_path)
    assert loaded is not None
    assert_frame_equal(loaded, second)


def test_failed_local_write_cleans_up_temp_file_and_preserves_existing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    day = dt.date(2026, 4, 10)
    original = _sample_channels(300_000_000, day)
    write_partition(original, "youtube", "channels", day, lake_uri=tmp_path)

    def boom(self, *args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(pl.DataFrame, "write_parquet", boom)

    with pytest.raises(OSError, match="disk full"):
        write_partition(_sample_channels(999, day), "youtube", "channels", day, lake_uri=tmp_path)

    partition_dir = tmp_path / "bronze" / "youtube" / "channels" / "date=2026-04-10"
    assert [f.name for f in partition_dir.iterdir()] == ["part.parquet"]
    loaded = read_partition("youtube", "channels", day, lake_uri=tmp_path)
    assert loaded is not None
    assert_frame_equal(loaded, original)


def test_gcs_round_trip_uses_gcsfs_filesystem_without_network(monkeypatch: pytest.MonkeyPatch):
    # fsspec's in-memory filesystem stands in for gcsfs: same open() interface, no network.
    fs = fsspec.filesystem("memory")
    monkeypatch.setattr(lake, "_gcs_filesystem", lambda: fs)
    day = dt.date(2026, 4, 10)
    df = _sample_channels(300_000_000, day)

    uri = write_partition(df, "youtube", "channels", day, lake_uri="gs://demo-bucket")
    assert uri == "gs://demo-bucket/bronze/youtube/channels/date=2026-04-10/part.parquet"
    assert fs.exists("demo-bucket/bronze/youtube/channels/date=2026-04-10/part.parquet")

    loaded = read_partition("youtube", "channels", day, lake_uri="gs://demo-bucket")
    assert loaded is not None
    assert_frame_equal(loaded, df)

    # Re-writing the same date replaces the partition (idempotent).
    newer = _sample_channels(300_000_001, day)
    write_partition(newer, "youtube", "channels", day, lake_uri="gs://demo-bucket")
    assert_frame_equal(
        read_partition("youtube", "channels", day, lake_uri="gs://demo-bucket"), newer
    )

    missing = read_partition(
        "youtube", "channels", dt.date(2026, 4, 11), lake_uri="gs://demo-bucket"
    )
    assert missing is None
