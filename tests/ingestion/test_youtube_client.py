import json
import logging
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
import respx

from socialpulse.ingestion.youtube_client import (
    BASE_URL,
    CommentsDisabledError,
    QuotaExceededError,
    YouTubeAPIError,
    YouTubeClient,
    parse_duration_seconds,
)

FIXTURES = Path(__file__).parent.parent / "fixtures" / "youtube"
SECRET = "test-secret-key-123"


def load(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def error_body(reason: str, code: int = 403) -> dict:
    return {"error": {"code": code, "message": "boom", "errors": [{"reason": reason}]}}


@pytest.fixture
def sleeps() -> list[float]:
    return []


@pytest.fixture
def client(sleeps: list[float]):
    with YouTubeClient(SECRET, sleep=sleeps.append) as c:
        yield c


@respx.mock
def test_resolve_channel_id_uses_for_handle(client: YouTubeClient) -> None:
    route = respx.get(f"{BASE_URL}/channels").respond(json={"items": [{"id": "UC123"}]})
    assert client.resolve_channel_id("@MrBeast") == "UC123"
    request = route.calls.last.request
    assert request.url.params["forHandle"] == "@MrBeast"
    assert client.units_used == 1


@respx.mock
def test_resolve_channel_id_missing_returns_none(client: YouTubeClient) -> None:
    respx.get(f"{BASE_URL}/channels").respond(json={"pageInfo": {}})
    assert client.resolve_channel_id("@nobody") is None


@respx.mock
def test_get_videos_batches_of_50(client: YouTubeClient) -> None:
    route = respx.get(f"{BASE_URL}/videos").respond(json={"items": []})
    client.get_videos([f"v{i}" for i in range(120)])
    assert route.call_count == 3
    sizes = [len(call.request.url.params["id"].split(",")) for call in route.calls]
    assert sizes == [50, 50, 20]
    assert client.units_used == 3


@respx.mock
def test_recent_video_ids_stop_at_lookback_cutoff(client: YouTubeClient) -> None:
    page1 = {
        "items": [
            {"contentDetails": {"videoId": "new1", "videoPublishedAt": "2026-12-01T00:00:00Z"}},
            {"contentDetails": {"videoId": "new2", "videoPublishedAt": "2026-11-20T00:00:00Z"}},
        ],
        "nextPageToken": "p2",
    }
    page2 = {
        "items": [
            {"contentDetails": {"videoId": "new3", "videoPublishedAt": "2026-11-10T00:00:00Z"}},
            {"contentDetails": {"videoId": "old", "videoPublishedAt": "2026-09-01T00:00:00Z"}},
        ],
        "nextPageToken": "p3",
    }
    route = respx.get(f"{BASE_URL}/playlistItems").mock(
        side_effect=[httpx.Response(200, json=page1), httpx.Response(200, json=page2)]
    )
    since = datetime(2026, 11, 1, tzinfo=UTC)
    assert client.get_recent_video_ids("UU1", since) == ["new1", "new2", "new3"]
    assert route.call_count == 2  # never requested p3
    assert route.calls[0].request.url.params["maxResults"] == "50"


@respx.mock
def test_top_comments_stop_at_cap(client: YouTubeClient) -> None:
    def page(start: int, token: str | None) -> httpx.Response:
        body: dict = {"items": [{"id": f"c{i}"} for i in range(start, start + 100)]}
        if token:
            body["nextPageToken"] = token
        return httpx.Response(200, json=body)

    route = respx.get(f"{BASE_URL}/commentThreads").mock(
        side_effect=[page(0, "p2"), page(100, "p3"), page(200, "p4")]
    )
    comments = client.get_top_comments("vid", 250)
    assert len(comments) == 250
    assert route.call_count == 3
    params = route.calls[0].request.url.params
    assert params["order"] == "relevance"
    assert params["textFormat"] == "plainText"
    assert params["maxResults"] == "100"


@respx.mock
def test_top_comments_stop_when_no_more_pages(client: YouTubeClient) -> None:
    respx.get(f"{BASE_URL}/commentThreads").respond(json={"items": [{"id": "c1"}]})
    assert len(client.get_top_comments("vid", 300)) == 1


@respx.mock
def test_comments_disabled_raises(client: YouTubeClient) -> None:
    respx.get(f"{BASE_URL}/commentThreads").respond(403, json=error_body("commentsDisabled"))
    with pytest.raises(CommentsDisabledError):
        client.get_top_comments("vid", 10)


@respx.mock
def test_quota_exceeded_raises_without_retry(client: YouTubeClient, sleeps: list[float]) -> None:
    route = respx.get(f"{BASE_URL}/videos").respond(403, json=error_body("quotaExceeded"))
    with pytest.raises(QuotaExceededError):
        client.get_videos(["a"])
    assert route.call_count == 1
    assert sleeps == []


@respx.mock
def test_503_retried_then_succeeds(client: YouTubeClient, sleeps: list[float]) -> None:
    route = respx.get(f"{BASE_URL}/videos").mock(
        side_effect=[
            httpx.Response(503),
            httpx.Response(429),
            httpx.Response(200, json={"items": [{"id": "a"}]}),
        ]
    )
    assert client.get_videos(["a"]) == [{"id": "a"}]
    assert route.call_count == 3
    assert sleeps == [1, 2]


@respx.mock
def test_gives_up_after_four_attempts(client: YouTubeClient) -> None:
    route = respx.get(f"{BASE_URL}/videos").respond(500)
    with pytest.raises(YouTubeAPIError):
        client.get_videos(["a"])
    assert route.call_count == 4


@respx.mock
def test_quota_warning_above_threshold(
    client: YouTubeClient, caplog: pytest.LogCaptureFixture
) -> None:
    respx.get(f"{BASE_URL}/channels").respond(json={"items": []})
    client.units_used = 5_000
    with caplog.at_level(logging.WARNING):
        client.get_channels(["a"])
        client.get_channels(["a"])
    warnings = [r for r in caplog.records if "quota" in r.getMessage()]
    assert len(warnings) == 1


@respx.mock
def test_api_key_in_header_only_and_never_leaked(
    client: YouTubeClient, caplog: pytest.LogCaptureFixture
) -> None:
    route = respx.get(f"{BASE_URL}/videos").respond(404, json=error_body("notFound", 404))
    with caplog.at_level(logging.DEBUG), pytest.raises(YouTubeAPIError) as excinfo:
        client.get_videos(["a"])
    request = route.calls.last.request
    assert request.headers["x-goog-api-key"] == SECRET
    assert SECRET not in str(request.url)
    assert SECRET not in str(excinfo.value)
    assert SECRET not in caplog.text


@respx.mock
def test_transport_error_message_has_no_key(client: YouTubeClient) -> None:
    respx.get(f"{BASE_URL}/videos").mock(side_effect=httpx.ConnectError("down"))
    with pytest.raises(YouTubeAPIError) as excinfo:
        client.get_videos(["a"])
    assert SECRET not in str(excinfo.value)


@pytest.mark.parametrize(
    ("iso", "seconds"),
    [("PT45S", 45), ("PT3M20S", 200), ("PT1H2M3S", 3723), ("P1DT1H", 90_000), ("PT0S", 0)],
)
def test_parse_duration(iso: str, seconds: int) -> None:
    assert parse_duration_seconds(iso) == seconds


def test_parse_duration_rejects_garbage() -> None:
    with pytest.raises(ValueError):
        parse_duration_seconds("3 minutes")
