"""Daily-partitioned Bronze ingestion assets for YouTube.

One multi-asset fetches channels, videos and comments in a single run (they share API calls and
quota), then writes one Bronze partition per entity. It reuses the same extractor and lake writer
as `socialpulse.ingestion.run`, called in-process rather than through the CLI.
"""

from collections.abc import Iterator, Sequence
from datetime import date

import dagster as dg

from socialpulse.accounts import Creator, load_accounts
from socialpulse.config import Settings, get_settings
from socialpulse.ingestion.lake import write_partition
from socialpulse.ingestion.run import DateNotAllowedError, resolve_date
from socialpulse.ingestion.youtube_client import QuotaExceededError, YouTubeClient
from socialpulse.ingestion.youtube_extract import youtube_extract

YOUTUBE_ENTITIES = ("channels", "videos", "comments")
BRONZE_GROUP = "bronze"

# Transient failures (network, 5xx after the client's own retries) get two more attempts,
# 30 s then 60 s later. Failures that a retry cannot fix raise `Failure(allow_retries=False)`.
INGEST_RETRY_POLICY = dg.RetryPolicy(max_retries=2, delay=30, backoff=dg.Backoff.EXPONENTIAL)


def daily_partitions(start: date) -> dg.DailyPartitionsDefinition:
    """One partition per UTC day, including today.

    Dagster's default lists only finished days, but the APIs return current values, so today's
    partition is the only one we can fill: `end_offset=1` adds the day in progress.
    """
    return dg.DailyPartitionsDefinition(start_date=start.isoformat(), timezone="UTC", end_offset=1)


def bronze_key(source: str, entity: str) -> dg.AssetKey:
    """Asset key of a Bronze table; mirrors the lake path `bronze/<source>/<entity>`."""
    return dg.AssetKey(["bronze", source, entity])


class IncompleteExtractError(RuntimeError):
    """The extract is missing tracked creators, so writing it would store a partial day."""


class YouTubeResource(dg.ConfigurableResource):
    """Opens a YouTube API client. Tests swap in a subclass that returns a mocked client."""

    def open_client(self) -> YouTubeClient:
        key = get_settings().youtube_api_key
        if key is None:
            raise dg.Failure("YOUTUBE_API_KEY is not set", allow_retries=False)
        return YouTubeClient(key.get_secret_value())


def _youtube_creators(creators: Sequence[Creator]) -> list[Creator]:
    return [c for c in creators if c.youtube_handle or c.youtube_channel_id]


def ingest_youtube(
    snapshot_date: date,
    *,
    client: YouTubeClient,
    creators: Sequence[Creator],
    settings: Settings,
) -> dict[str, int]:
    """Extract every tracked creator, then write all entities; returns row counts per entity.

    Nothing is written unless every creator was extracted: a partial day would distort the
    day-over-day deltas in Gold and could trigger false viral-spike alerts.
    """
    tracked = _youtube_creators(creators)
    frames = youtube_extract(
        tracked,
        snapshot_date,
        client=client,
        lookback_days=settings.video_lookback_days,
        comment_sample_per_video=settings.comment_sample_per_video,
    )
    found = frames["youtube/channels"].height
    if found != len(tracked):
        raise IncompleteExtractError(
            f"extracted {found} of {len(tracked)} tracked YouTube channels; "
            "check the handles/channel IDs in the tracked accounts file"
        )

    rows: dict[str, int] = {}
    for entity in YOUTUBE_ENTITIES:
        frame = frames[f"youtube/{entity}"]
        write_partition(frame, "youtube", entity, snapshot_date, lake_uri=settings.lake_uri)
        rows[entity] = frame.height
    return rows


def _check_partition_is_today(partition_key: str) -> date:
    try:
        return resolve_date(date.fromisoformat(partition_key), allow_past=False)
    except DateNotAllowedError as error:
        raise dg.Failure(
            f"Refusing partition {partition_key}: the YouTube API returns current values only, "
            "so only today's (UTC) partition can be materialised.",
            allow_retries=False,
        ) from error


def build_youtube_bronze(
    partitions_def: dg.PartitionsDefinition,
    retry_policy: dg.RetryPolicy = INGEST_RETRY_POLICY,
) -> dg.AssetsDefinition:
    """Build the YouTube Bronze multi-asset for the given daily partitions."""

    @dg.multi_asset(
        name="youtube_bronze",
        specs=[
            dg.AssetSpec(
                bronze_key("youtube", entity),
                group_name=BRONZE_GROUP,
                kinds={"python", "parquet"},
                description=f"Daily YouTube {entity} snapshot in the Bronze lake.",
            )
            for entity in YOUTUBE_ENTITIES
        ],
        partitions_def=partitions_def,
        retry_policy=retry_policy,
    )
    def youtube_bronze(
        context: dg.AssetExecutionContext, youtube: YouTubeResource
    ) -> Iterator[dg.MaterializeResult]:
        snapshot_date = _check_partition_is_today(context.partition_key)
        settings = get_settings()
        creators = load_accounts(settings.tracked_accounts_path)

        with youtube.open_client() as client:
            try:
                rows = ingest_youtube(
                    snapshot_date, client=client, creators=creators, settings=settings
                )
            except QuotaExceededError as error:
                # Retrying would only burn more of a quota that resets at midnight Pacific.
                raise dg.Failure(
                    f"YouTube quota exhausted: {error}",
                    metadata={"youtube_quota_units": client.units_used},
                    allow_retries=False,
                ) from error
            except IncompleteExtractError as error:
                raise dg.Failure(str(error), allow_retries=False) from error
            units = client.units_used

        context.log.info(f"wrote {rows} for {snapshot_date} using {units} quota units")
        for entity in YOUTUBE_ENTITIES:
            yield dg.MaterializeResult(
                asset_key=bronze_key("youtube", entity),
                metadata={
                    "dagster/row_count": rows[entity],
                    # Shared by the three entities: they come from one run of API calls.
                    "youtube_quota_units": units,
                },
            )

    return youtube_bronze
