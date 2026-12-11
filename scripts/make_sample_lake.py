"""Generate a small, deterministic synthetic Bronze lake for CI and local dbt development.

Every value is derived from the day index, so tests can predict the marts exactly:
creator #0 (first slug alphabetically) gains 100,000 subscribers a day, creator #1 gains 50,000.
The data includes the awkward cases the warehouse has to handle:
  - a video published mid-run (no previous snapshot on its first day),
  - a video whose likes are hidden (like_count is null),
  - a live stream on day 0 (zero duration, 1 view, thousands of likes), finished from day 1,
  - a stale duplicate channel row in the last partition (staging must keep the latest ingest).

Usage:
    uv run python scripts/make_sample_lake.py                      # -> ./data/sample_lake
    uv run python scripts/make_sample_lake.py --lake-uri file://./tmp/lake --days 5
"""

import argparse
import sys
from collections.abc import Sequence
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from socialpulse.accounts import Creator, load_accounts
from socialpulse.ingestion.lake import write_partition
from socialpulse.ingestion.processor import content_hash, hash_id, to_frame

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_LAKE_URI = "file://./data/sample_lake"
DEFAULT_END_DATE = date(2026, 12, 3)
INGEST_TIME = time(0, 17, tzinfo=UTC)

# Per creator index: starting subscribers, daily subscriber gain.
SUBSCRIBERS = ((300_000_000, 100_000), (40_000_000, 50_000))

Record = dict[str, Any]


def _youtube_creators(creators: Sequence[Creator]) -> list[Creator]:
    return sorted((c for c in creators if c.youtube_channel_id), key=lambda c: c.slug)


def _video_specs(channel_id: str, start: date) -> list[Record]:
    """Four videos per channel: two older ones, one published during day 1, one live stream."""
    start_at = datetime.combine(start, INGEST_TIME)
    return [
        {
            "video_id": f"{channel_id[-6:]}-v1",
            "published_at": start_at - timedelta(days=5),
            "views": (2_000_000, 150_000),  # (views at day 0, gain per day)
            "hide_likes": False,
        },
        {
            "video_id": f"{channel_id[-6:]}-v2",
            "published_at": start_at - timedelta(days=2),
            "views": (500_000, 300_000),
            "hide_likes": True,
        },
        {
            "video_id": f"{channel_id[-6:]}-v3",
            "published_at": start_at + timedelta(days=1) - timedelta(hours=6),
            "views": (0, 600_000),  # first seen on day 1 with 600k views after 6 hours
            "hide_likes": False,
        },
        {
            "video_id": f"{channel_id[-6:]}-v4",
            "published_at": start_at - timedelta(hours=10),
            "views": (1, 2_000_000),
            "hide_likes": False,
            "live_on_day0": True,
        },
    ]


def build_sample_lake(
    creators: Sequence[Creator], end_date: date, days: int
) -> dict[tuple[str, date], list[list[Record]]]:
    """Return Bronze records keyed by (entity, snapshot_date), as batches of unique rows.

    Each batch is validated separately and the batches are concatenated, so a later batch can
    repeat a primary key (the Bronze writer would otherwise deduplicate it away).
    """
    start = end_date - timedelta(days=days - 1)
    partitions: dict[tuple[str, date], list[list[Record]]] = {}
    for day in range(days):
        snapshot_date = start + timedelta(days=day)
        ingested_at = datetime.combine(snapshot_date, INGEST_TIME)
        meta = {"snapshot_date": snapshot_date, "ingested_at": ingested_at}
        channels: list[Record] = []
        videos: list[Record] = []
        comments: list[Record] = []

        for index, creator in enumerate(_youtube_creators(creators)):
            channel_id = creator.youtube_channel_id
            assert channel_id is not None
            base_subs, sub_gain = SUBSCRIBERS[index % len(SUBSCRIBERS)]
            channels.append(
                {
                    "channel_id": channel_id,
                    "handle": creator.youtube_handle,
                    "title": creator.display_name,
                    "subscriber_count": base_subs + day * sub_gain,
                    "view_count": 50_000_000_000 + day * 1_000_000,
                    "video_count": 800 + day,
                    **meta,
                }
            )

            for spec in _video_specs(channel_id, start):
                if spec["published_at"] > ingested_at:
                    continue
                base_views, view_gain = spec["views"]
                views = base_views + day * view_gain
                comment_count = views // 1_000
                live = day == 0 and spec.get("live_on_day0", False)
                likes = 4_000 if live else views // 25
                videos.append(
                    {
                        "video_id": spec["video_id"],
                        "channel_id": channel_id,
                        "title": f"{creator.display_name} sample video {spec['video_id'][-2:]}",
                        "description": "Synthetic sample data.",
                        "published_at": spec["published_at"],
                        "duration_seconds": 0 if live else 900,
                        "view_count": views,
                        "like_count": None if spec["hide_likes"] else likes,
                        "comment_count": comment_count,
                        **meta,
                    }
                )
                for n in range(2):
                    text = f"Sample comment {n} on {spec['video_id']}"
                    comments.append(
                        {
                            "comment_id": f"{spec['video_id']}-c{n}",
                            "video_id": spec["video_id"],
                            "channel_id": channel_id,
                            "author_channel_id_hash": hash_id(f"viewer-{n}"),
                            "text": text,
                            "like_count": 10 * (day + 1) * (n + 1),
                            "reply_count": n,
                            "published_at": spec["published_at"] + timedelta(hours=1),
                            "updated_at": spec["published_at"] + timedelta(hours=1),
                            "content_hash": content_hash(text),
                            **meta,
                        }
                    )

        channel_batches = [channels]
        if day == days - 1 and channels:
            # An earlier, superseded ingest of the same day: staging must drop it.
            stale = dict(channels[0])
            stale["subscriber_count"] = 1
            stale["ingested_at"] = ingested_at - timedelta(hours=1)
            channel_batches.append([stale])

        partitions[("youtube/channels", snapshot_date)] = channel_batches
        partitions[("youtube/videos", snapshot_date)] = [videos]
        partitions[("youtube/comments", snapshot_date)] = [comments]
    return partitions


def write_sample_lake(
    lake_uri: str, creators: Sequence[Creator], end_date: date, days: int
) -> list[str]:
    """Write the sample lake and return the partition URIs written."""
    written = []
    for (entity, snapshot_date), batches in build_sample_lake(creators, end_date, days).items():
        source, name = entity.split("/")
        frame = pl.concat([to_frame(batch, entity) for batch in batches])
        written.append(write_partition(frame, source, name, snapshot_date, lake_uri=lake_uri))
    return written


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--lake-uri", default=DEFAULT_LAKE_URI)
    parser.add_argument("--end-date", type=date.fromisoformat, default=DEFAULT_END_DATE)
    parser.add_argument("--days", type=int, default=3)
    parser.add_argument("--accounts", type=Path, default=REPO_ROOT / "config/tracked_accounts.yml")
    args = parser.parse_args(argv)
    if args.days < 1:
        parser.error("--days must be at least 1")

    written = write_sample_lake(
        args.lake_uri, load_accounts(args.accounts), args.end_date, args.days
    )
    print(f"wrote {len(written)} partitions under {args.lake_uri}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
