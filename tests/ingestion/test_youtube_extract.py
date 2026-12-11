import json
from datetime import UTC, date, datetime
from pathlib import Path

import httpx
import polars as pl
import pytest
import respx

from socialpulse.accounts import Creator
from socialpulse.ingestion.processor import hash_id
from socialpulse.ingestion.schemas import SCHEMAS
from socialpulse.ingestion.youtube_client import BASE_URL, QuotaExceededError, YouTubeClient
from socialpulse.ingestion.youtube_extract import youtube_extract

FIXTURES = Path(__file__).parent.parent / "fixtures" / "youtube"
NOW = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
SNAPSHOT = date(2026, 12, 6)


def load(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


@pytest.fixture
def creator() -> Creator:
    channel_id = load("channels.json")["items"][0]["id"]
    return Creator(
        slug="mrbeast",
        display_name="MrBeast",
        youtube_handle="@MrBeast",
        youtube_channel_id=channel_id,
    )


def run(creator: Creator) -> tuple[dict[str, pl.DataFrame], YouTubeClient]:
    with YouTubeClient("key", sleep=lambda _: None) as client:
        frames = youtube_extract(
            [creator],
            SNAPSHOT,
            client=client,
            lookback_days=30,
            comment_sample_per_video=300,
            now=NOW,
        )
    return frames, client


def mock_api(comments: httpx.Response | None = None) -> None:
    respx.get(f"{BASE_URL}/channels").respond(json=load("channels.json"))
    respx.get(f"{BASE_URL}/playlistItems").respond(json=load("playlist_items.json"))
    respx.get(f"{BASE_URL}/videos").respond(json=load("videos.json"))
    respx.get(f"{BASE_URL}/commentThreads").mock(
        return_value=comments or httpx.Response(200, json=load("comment_threads.json"))
    )


@respx.mock
def test_extract_matches_bronze_schemas(creator: Creator) -> None:
    mock_api()
    frames, _ = run(creator)
    assert set(frames) == {"youtube/channels", "youtube/videos", "youtube/comments"}
    for entity, frame in frames.items():
        assert frame.schema == pl.Schema(SCHEMAS[entity]), entity
    assert frames["youtube/channels"].height == 1
    assert frames["youtube/videos"].height == 3
    assert frames["youtube/channels"]["handle"][0] == "@MrBeast"
    assert (frames["youtube/videos"]["duration_seconds"] > 0).all()


@respx.mock
def test_comments_hashed_and_no_raw_author_ids(creator: Creator) -> None:
    mock_api()
    frames, _ = run(creator)
    comments = frames["youtube/comments"]
    raw_ids = {
        t["snippet"]["topLevelComment"]["snippet"]["authorChannelId"]["value"]
        for t in load("comment_threads.json")["items"]
    }
    hashes = set(comments["author_channel_id_hash"].to_list())
    assert hashes == {hash_id(i) for i in raw_ids}
    assert raw_ids.isdisjoint(hashes)
    assert comments["content_hash"].null_count() == 0
    assert "author_channel_id" not in comments.columns


@respx.mock
def test_quota_units_for_fixture_run(creator: Creator) -> None:
    mock_api()
    _, client = run(creator)
    # channels (1) + playlistItems (1) + videos (1) + commentThreads (1 per video x 3)
    assert client.units_used == 6


@respx.mock
def test_comments_disabled_video_skipped(creator: Creator) -> None:
    body = {"error": {"errors": [{"reason": "commentsDisabled"}]}}
    mock_api(comments=httpx.Response(403, json=body))
    frames, _ = run(creator)
    assert frames["youtube/videos"].height == 3
    assert frames["youtube/comments"].height == 0


@respx.mock
def test_quota_exceeded_propagates(creator: Creator) -> None:
    mock_api(
        comments=httpx.Response(403, json={"error": {"errors": [{"reason": "quotaExceeded"}]}})
    )
    with pytest.raises(QuotaExceededError):
        run(creator)


@respx.mock
def test_handle_resolved_when_channel_id_missing() -> None:
    channel_id = load("channels.json")["items"][0]["id"]
    creator = Creator(slug="mrbeast", display_name="MrBeast", youtube_handle="@MrBeast")
    mock_api()
    respx.get(f"{BASE_URL}/channels", params={"forHandle": "@MrBeast"}).respond(
        json={"items": [{"id": channel_id}]}
    )
    frames, _ = run(creator)
    assert frames["youtube/channels"]["channel_id"].to_list() == [channel_id]
