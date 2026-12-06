"""Explicit Polars schemas and primary keys for every Bronze lake entity."""

from dataclasses import dataclass

import polars as pl

UTC_DATETIME = pl.Datetime("us", "UTC")
PolarsSchema = dict[str, pl.DataType]


@dataclass(frozen=True, slots=True)
class EntitySpec:
    """Schema and primary key definition for one Bronze entity."""

    schema: PolarsSchema
    primary_key: tuple[str, ...]


# Primary keys are documented alongside each schema; every Bronze entity is
# snapshotted daily, so its grain is (entity natural key, snapshot_date).

YOUTUBE_CHANNELS_SCHEMA: PolarsSchema = {
    "channel_id": pl.String(),
    "handle": pl.String(),
    "title": pl.String(),
    "subscriber_count": pl.Int64(),
    "view_count": pl.Int64(),
    "video_count": pl.Int64(),
    "snapshot_date": pl.Date(),
    "ingested_at": UTC_DATETIME,
}
YOUTUBE_CHANNELS_PK: tuple[str, ...] = ("channel_id", "snapshot_date")

YOUTUBE_VIDEOS_SCHEMA: PolarsSchema = {
    "video_id": pl.String(),
    "channel_id": pl.String(),
    "title": pl.String(),
    "description": pl.String(),
    "published_at": UTC_DATETIME,
    "duration_seconds": pl.Int64(),
    "view_count": pl.Int64(),
    "like_count": pl.Int64(),  # nullable: creators can hide video likes
    "comment_count": pl.Int64(),  # nullable: creators can disable comments
    "snapshot_date": pl.Date(),
    "ingested_at": UTC_DATETIME,
}
YOUTUBE_VIDEOS_PK: tuple[str, ...] = ("video_id", "snapshot_date")

YOUTUBE_COMMENTS_SCHEMA: PolarsSchema = {
    "comment_id": pl.String(),
    "video_id": pl.String(),
    "channel_id": pl.String(),
    "author_channel_id_hash": pl.String(),
    "text": pl.String(),
    "like_count": pl.Int64(),
    "reply_count": pl.Int64(),
    "published_at": UTC_DATETIME,
    "updated_at": UTC_DATETIME,
    "content_hash": pl.String(),
    "snapshot_date": pl.Date(),
    "ingested_at": UTC_DATETIME,
}
YOUTUBE_COMMENTS_PK: tuple[str, ...] = ("comment_id", "snapshot_date")

BLUESKY_PROFILES_SCHEMA: PolarsSchema = {
    "did": pl.String(),
    "handle": pl.String(),
    "display_name": pl.String(),
    "followers_count": pl.Int64(),
    "follows_count": pl.Int64(),
    "posts_count": pl.Int64(),
    "snapshot_date": pl.Date(),
    "ingested_at": UTC_DATETIME,
}
BLUESKY_PROFILES_PK: tuple[str, ...] = ("did", "snapshot_date")

BLUESKY_POSTS_SCHEMA: PolarsSchema = {
    "uri": pl.String(),
    "cid": pl.String(),
    "author_did": pl.String(),
    "text": pl.String(),
    "created_at": UTC_DATETIME,
    "like_count": pl.Int64(),
    "repost_count": pl.Int64(),
    "reply_count": pl.Int64(),
    "quote_count": pl.Int64(),
    "snapshot_date": pl.Date(),
    "ingested_at": UTC_DATETIME,
}
BLUESKY_POSTS_PK: tuple[str, ...] = ("uri", "snapshot_date")

BLUESKY_REPLIES_SCHEMA: PolarsSchema = {
    "uri": pl.String(),
    "root_uri": pl.String(),
    "parent_uri": pl.String(),
    "author_did_hash": pl.String(),
    "text": pl.String(),
    "created_at": UTC_DATETIME,
    "like_count": pl.Int64(),
    "content_hash": pl.String(),
    "snapshot_date": pl.Date(),
    "ingested_at": UTC_DATETIME,
}
BLUESKY_REPLIES_PK: tuple[str, ...] = ("uri", "snapshot_date")

ENTITY_SPECS: dict[str, EntitySpec] = {
    "youtube/channels": EntitySpec(YOUTUBE_CHANNELS_SCHEMA, YOUTUBE_CHANNELS_PK),
    "youtube/videos": EntitySpec(YOUTUBE_VIDEOS_SCHEMA, YOUTUBE_VIDEOS_PK),
    "youtube/comments": EntitySpec(YOUTUBE_COMMENTS_SCHEMA, YOUTUBE_COMMENTS_PK),
    "bluesky/profiles": EntitySpec(BLUESKY_PROFILES_SCHEMA, BLUESKY_PROFILES_PK),
    "bluesky/posts": EntitySpec(BLUESKY_POSTS_SCHEMA, BLUESKY_POSTS_PK),
    "bluesky/replies": EntitySpec(BLUESKY_REPLIES_SCHEMA, BLUESKY_REPLIES_PK),
}

SCHEMAS: dict[str, PolarsSchema] = {name: spec.schema for name, spec in ENTITY_SPECS.items()}
PRIMARY_KEYS: dict[str, tuple[str, ...]] = {
    name: spec.primary_key for name, spec in ENTITY_SPECS.items()
}


def get_entity_spec(entity: str) -> EntitySpec:
    """Return the schema and primary key for a `<source>/<entity>` identifier."""
    try:
        return ENTITY_SPECS[entity]
    except KeyError as error:
        known = ", ".join(sorted(ENTITY_SPECS))
        raise ValueError(f"unknown bronze entity '{entity}' (expected one of: {known})") from error
