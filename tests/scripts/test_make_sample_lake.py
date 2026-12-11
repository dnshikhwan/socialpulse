from datetime import date

import polars as pl
from script_loader import load_script

from socialpulse.accounts import Creator

sample = load_script("make_sample_lake")

CREATORS = [
    Creator(slug="beta", display_name="Beta", youtube_channel_id="UCbeta000001"),
    Creator(slug="alpha", display_name="Alpha", youtube_channel_id="UCalpha00001"),
    Creator(slug="bsky", display_name="Bsky", bluesky_handle="b.bsky.social"),
]
END = date(2026, 12, 3)


def _rows(batches: list[list[dict]]) -> list[dict]:
    return [row for batch in batches for row in batch]


def test_builds_one_partition_per_entity_per_day() -> None:
    partitions = sample.build_sample_lake(CREATORS, END, days=3)

    assert {d for _, d in partitions} == {date(2026, 12, 1), date(2026, 12, 2), END}
    assert {e for e, _ in partitions} == {"youtube/channels", "youtube/videos", "youtube/comments"}


def test_subscribers_grow_by_a_fixed_amount_per_creator() -> None:
    partitions = sample.build_sample_lake(CREATORS, END, days=2)
    day1 = partitions[("youtube/channels", END)][0]  # day index 1 of 2

    by_channel = {row["channel_id"]: row["subscriber_count"] for row in day1}
    assert by_channel == {"UCalpha00001": 300_100_000, "UCbeta000001": 40_050_000}


def test_video_published_mid_run_first_appears_on_day_one() -> None:
    partitions = sample.build_sample_lake(CREATORS, END, days=3)

    def video_ids(day: date) -> set[str]:
        return {r["video_id"] for r in _rows(partitions[("youtube/videos", day)])}

    assert not any(v.endswith("-v3") for v in video_ids(date(2026, 12, 1)))
    assert any(v.endswith("-v3") for v in video_ids(date(2026, 12, 2)))


def test_last_day_contains_an_older_duplicate_channel_row(tmp_path) -> None:
    lake_uri = tmp_path.as_posix()
    sample.write_sample_lake(lake_uri, CREATORS, END, days=3)

    path = tmp_path / "bronze/youtube/channels/date=2026-12-03/part.parquet"
    channels = pl.read_parquet(path)
    assert channels.height == 3
    duplicate = channels.filter(pl.col("channel_id").is_duplicated()).sort("ingested_at")
    assert duplicate["subscriber_count"].to_list() == [1, 300_200_000]


def test_hidden_likes_video_has_null_like_count() -> None:
    videos = _rows(sample.build_sample_lake(CREATORS, END, days=1)[("youtube/videos", END)])

    assert any(row["like_count"] is None for row in videos)
    assert all(row["like_count"] is not None for row in videos if row["video_id"].endswith("-v1"))


def test_live_stream_has_zero_duration_and_one_view_on_day_zero_only() -> None:
    partitions = sample.build_sample_lake(CREATORS, END, days=2)

    def live_rows(day: date) -> list[dict]:
        rows = _rows(partitions[("youtube/videos", day)])
        return [r for r in rows if r["video_id"].endswith("-v4")]

    assert all(
        r["duration_seconds"] == 0 and r["view_count"] == 1 for r in live_rows(date(2026, 12, 2))
    )
    assert all(r["duration_seconds"] > 0 for r in live_rows(END))
