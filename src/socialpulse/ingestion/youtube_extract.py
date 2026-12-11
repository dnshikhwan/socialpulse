"""Map YouTube API responses for the tracked creators onto the Bronze schemas."""

import logging
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from typing import Any

import polars as pl

from socialpulse.accounts import Creator
from socialpulse.ingestion.processor import content_hash, hash_id, to_frame
from socialpulse.ingestion.youtube_client import (
    CommentsDisabledError,
    YouTubeClient,
    parse_duration_seconds,
    parse_timestamp,
)

logger = logging.getLogger(__name__)

Record = dict[str, Any]


def _int(value: Any) -> int | None:
    return int(value) if value is not None else None


def _channel_record(item: Mapping[str, Any], handle: str | None, meta: Record) -> Record:
    stats = item.get("statistics", {})
    snippet = item.get("snippet", {})
    return {
        "channel_id": item["id"],
        "handle": handle or snippet.get("customUrl"),
        "title": snippet.get("title"),
        # absent when the creator hides their subscriber count
        "subscriber_count": _int(stats.get("subscriberCount")),
        "view_count": _int(stats.get("viewCount")),
        "video_count": _int(stats.get("videoCount")),
        **meta,
    }


def _video_record(item: Mapping[str, Any], meta: Record) -> Record:
    snippet = item["snippet"]
    stats = item.get("statistics", {})
    return {
        "video_id": item["id"],
        "channel_id": snippet["channelId"],
        "title": snippet.get("title"),
        "description": snippet.get("description"),
        "published_at": parse_timestamp(snippet["publishedAt"]),
        "duration_seconds": parse_duration_seconds(item["contentDetails"]["duration"]),
        "view_count": _int(stats.get("viewCount")),
        "like_count": _int(stats.get("likeCount")),
        "comment_count": _int(stats.get("commentCount")),
        **meta,
    }


def _comment_record(thread: Mapping[str, Any], video: Mapping[str, Any], meta: Record) -> Record:
    top = thread["snippet"]["topLevelComment"]
    snippet = top["snippet"]
    text = snippet["textDisplay"]
    author_id = (snippet.get("authorChannelId") or {}).get("value")
    return {
        "comment_id": top["id"],
        "video_id": video["video_id"],
        "channel_id": video["channel_id"],
        "author_channel_id_hash": hash_id(author_id) if author_id else None,
        "text": text,
        "like_count": _int(snippet.get("likeCount")),
        "reply_count": _int(thread["snippet"].get("totalReplyCount")),
        "published_at": parse_timestamp(snippet["publishedAt"]),
        "updated_at": parse_timestamp(snippet["updatedAt"]),
        "content_hash": content_hash(text),
        **meta,
    }


def _resolve_channel_ids(client: YouTubeClient, creators: Sequence[Creator]) -> dict[str, Creator]:
    """Map channel_id -> creator, resolving handles for creators without a stored ID."""
    by_channel: dict[str, Creator] = {}
    for creator in creators:
        channel_id = creator.youtube_channel_id
        if not channel_id and creator.youtube_handle:
            channel_id = client.resolve_channel_id(creator.youtube_handle)
            if channel_id is None:
                logger.warning("youtube handle not found", extra={"slug": creator.slug})
        if channel_id:
            by_channel[channel_id] = creator
    return by_channel


def youtube_extract(
    accounts: Sequence[Creator],
    snapshot_date: date,
    *,
    client: YouTubeClient,
    lookback_days: int,
    comment_sample_per_video: int,
    now: datetime | None = None,
) -> dict[str, pl.DataFrame]:
    """Fetch channels, recent videos and sampled comments; keys are Bronze entity names.

    `QuotaExceededError` propagates so the caller can stop the run.
    """
    ingested_at = now or datetime.now(UTC)
    since = ingested_at - timedelta(days=lookback_days)
    meta: Record = {"snapshot_date": snapshot_date, "ingested_at": ingested_at}

    creators = [c for c in accounts if c.youtube_handle or c.youtube_channel_id]
    by_channel = _resolve_channel_ids(client, creators)
    channel_items = client.get_channels(list(by_channel))

    channels: list[Record] = []
    videos: list[Record] = []
    comments: list[Record] = []
    for item in channel_items:
        creator = by_channel[item["id"]]
        channels.append(_channel_record(item, creator.youtube_handle, meta))

        uploads = item["contentDetails"]["relatedPlaylists"]["uploads"]
        video_ids = client.get_recent_video_ids(uploads, since)
        channel_videos = [_video_record(v, meta) for v in client.get_videos(video_ids)]
        videos.extend(channel_videos)

        for video in channel_videos:
            if video["comment_count"] == 0:
                continue
            try:
                threads = client.get_top_comments(video["video_id"], comment_sample_per_video)
            except CommentsDisabledError:
                logger.info("comments disabled, skipping", extra={"video_id": video["video_id"]})
                continue
            comments.extend(_comment_record(t, video, meta) for t in threads)

    logger.info(
        "youtube extract complete",
        extra={
            "channels": len(channels),
            "videos": len(videos),
            "comments": len(comments),
            "units_used": client.units_used,
        },
    )
    return {
        "youtube/channels": to_frame(channels, "youtube/channels"),
        "youtube/videos": to_frame(videos, "youtube/videos"),
        "youtube/comments": to_frame(comments, "youtube/comments"),
    }
