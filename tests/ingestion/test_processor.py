import datetime as dt

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from socialpulse.ingestion.processor import (
    SchemaValidationError,
    content_hash,
    hash_id,
    to_frame,
)
from socialpulse.ingestion.schemas import ENTITY_SPECS, PRIMARY_KEYS, SCHEMAS, UTC_DATETIME


def test_all_six_bronze_entities_have_schemas_and_valid_primary_keys():
    expected_entities = {
        "youtube/channels",
        "youtube/videos",
        "youtube/comments",
        "bluesky/profiles",
        "bluesky/posts",
        "bluesky/replies",
    }
    assert set(ENTITY_SPECS) == expected_entities
    assert set(SCHEMAS) == expected_entities
    assert set(PRIMARY_KEYS) == expected_entities

    for entity, spec in ENTITY_SPECS.items():
        assert spec.schema["snapshot_date"] == pl.Date(), entity
        assert spec.schema["ingested_at"] == UTC_DATETIME, entity
        assert spec.primary_key, entity
        for col in spec.primary_key:
            assert col in spec.schema, f"{entity}: primary key {col!r} missing from schema"


def test_content_hash_is_stable_nfc_normalising_and_edge_trimmed():
    composed = "caf\u00e9"
    decomposed = "cafe\u0301"
    assert composed != decomposed

    h_composed = content_hash(composed)
    assert len(h_composed) == 64
    assert h_composed == content_hash(decomposed)
    assert h_composed == content_hash(f"  \t\n{decomposed}\r\n  ")
    assert content_hash("hello world") != content_hash("hello  world")


def test_hash_id_is_deterministic_sha256_hex():
    digest = hash_id("UCX6OQ3DkcsbYNE6H8uQQuVA")
    assert len(digest) == 64
    assert digest == hash_id("UCX6OQ3DkcsbYNE6H8uQQuVA")
    assert digest != hash_id("UC-lHJZR3Gqxm24_Vd_AJ5Yw")


def test_to_frame_casts_types_handles_nullables_and_orders_columns():
    records = [
        {
            "ingested_at": "2026-04-10T14:00:00Z",
            "snapshot_date": "2026-04-10",
            "comment_count": None,
            "like_count": None,
            "view_count": "1500000",
            "duration_seconds": 612,
            "published_at": "2026-04-09T18:30:00+02:00",
            "description": "Wild challenge",
            "title": "I Built a Lake",
            "channel_id": "UC123",
            "video_id": "vid_1",
        }
    ]

    df = to_frame(records, "youtube/videos")

    assert list(df.columns) == list(SCHEMAS["youtube/videos"])
    assert df.schema == SCHEMAS["youtube/videos"]
    assert df["view_count"].to_list() == [1_500_000]
    assert df["like_count"].to_list() == [None]
    assert df["comment_count"].to_list() == [None]
    assert df["published_at"].to_list() == [dt.datetime(2026, 4, 9, 16, 30, tzinfo=dt.UTC)]
    assert df["snapshot_date"].to_list() == [dt.date(2026, 4, 10)]


def test_to_frame_returns_empty_typed_frame_for_empty_records():
    df = to_frame([], "bluesky/replies")

    assert df.height == 0
    assert df.schema == SCHEMAS["bluesky/replies"]


def test_to_frame_rejects_missing_and_extra_columns():
    base = {
        "did": "did:plc:abc",
        "handle": "alice.bsky.social",
        "display_name": "Alice",
        "followers_count": 100,
        "follows_count": 10,
        "posts_count": 5,
        "snapshot_date": dt.date(2026, 4, 10),
        "ingested_at": dt.datetime(2026, 4, 10, 12, 0, tzinfo=dt.UTC),
    }

    missing = {k: v for k, v in base.items() if k != "followers_count"}
    with pytest.raises(SchemaValidationError, match="missing columns: followers_count"):
        to_frame([missing], "bluesky/profiles")

    extra = {**base, "unexpected_field": 1}
    with pytest.raises(SchemaValidationError, match="extra columns: unexpected_field"):
        to_frame([extra], "bluesky/profiles")

    # Ragged input: first row valid, second row missing a key.
    with pytest.raises(SchemaValidationError, match="missing columns: followers_count"):
        to_frame([base, missing], "bluesky/profiles")


def test_to_frame_rejects_unknown_entity():
    with pytest.raises(ValueError, match="unknown bronze entity"):
        to_frame([], "tiktok/videos")


def test_to_frame_deduplicates_on_primary_key_keeping_last():
    ingested_1 = dt.datetime(2026, 4, 10, 10, 0, tzinfo=dt.UTC)
    ingested_2 = dt.datetime(2026, 4, 10, 12, 0, tzinfo=dt.UTC)
    published = dt.datetime(2026, 4, 9, 9, 0, tzinfo=dt.UTC)

    records = [
        {
            "comment_id": "c1",
            "video_id": "v1",
            "channel_id": "ch1",
            "author_channel_id_hash": hash_id("author1"),
            "text": "first version",
            "like_count": 1,
            "reply_count": 0,
            "published_at": published,
            "updated_at": published,
            "content_hash": content_hash("first version"),
            "snapshot_date": dt.date(2026, 4, 10),
            "ingested_at": ingested_1,
        },
        {
            "comment_id": "c1",
            "video_id": "v1",
            "channel_id": "ch1",
            "author_channel_id_hash": hash_id("author1"),
            "text": "edited version",
            "like_count": 5,
            "reply_count": 1,
            "published_at": published,
            "updated_at": ingested_2,
            "content_hash": content_hash("edited version"),
            "snapshot_date": dt.date(2026, 4, 10),
            "ingested_at": ingested_2,
        },
        {
            "comment_id": "c1",
            "video_id": "v1",
            "channel_id": "ch1",
            "author_channel_id_hash": hash_id("author1"),
            "text": "next day snapshot",
            "like_count": 9,
            "reply_count": 2,
            "published_at": published,
            "updated_at": ingested_2,
            "content_hash": content_hash("next day snapshot"),
            "snapshot_date": dt.date(2026, 4, 11),
            "ingested_at": ingested_2,
        },
    ]

    df = to_frame(records, "youtube/comments")

    assert df.height == 2
    expected = pl.DataFrame(
        {
            "comment_id": ["c1", "c1"],
            "text": ["edited version", "next day snapshot"],
            "like_count": [5, 9],
            "snapshot_date": [dt.date(2026, 4, 10), dt.date(2026, 4, 11)],
        }
    )
    assert_frame_equal(
        df.select("comment_id", "text", "like_count", "snapshot_date"),
        expected,
    )
