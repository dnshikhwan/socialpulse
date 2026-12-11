import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import dagster as dg
import httpx
import polars as pl
import pytest
import respx

from socialpulse.config import get_settings
from socialpulse.ingestion.lake import partition_uri
from socialpulse.ingestion.youtube_client import BASE_URL, YouTubeClient
from socialpulse.orchestration.assets import (
    INGEST_RETRY_POLICY,
    YOUTUBE_ENTITIES,
    YouTubeResource,
    bronze_key,
    build_youtube_bronze,
    daily_partitions,
)

FIXTURES = Path(__file__).parent.parent / "fixtures" / "youtube"
TODAY = datetime.now(UTC).date()
PARTITIONS = daily_partitions(date(2020, 1, 1))
NO_DELAY_RETRY = dg.RetryPolicy(max_retries=2)


def load(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


CHANNEL_ID = load("channels.json")["items"][0]["id"]


class FakeYouTube(YouTubeResource):
    """Real client against respx-mocked endpoints, with no sleeping between HTTP retries."""

    def open_client(self) -> YouTubeClient:
        return YouTubeClient("test-key", sleep=lambda _: None)


@pytest.fixture
def lake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    accounts = tmp_path / "accounts.yml"
    accounts.write_text(
        "creators:\n"
        "  - slug: mrbeast\n"
        "    display_name: MrBeast\n"
        "    youtube_handle: '@MrBeast'\n"
        f"    youtube_channel_id: {CHANNEL_ID}\n",
        encoding="utf-8",
    )
    lake_dir = tmp_path / "lake"
    monkeypatch.setenv("LAKE_URI", lake_dir.as_posix())
    monkeypatch.setenv("TRACKED_ACCOUNTS_PATH", accounts.as_posix())
    # Fixture videos have fixed publish dates; keep them inside the window as time passes.
    monkeypatch.setenv("VIDEO_LOOKBACK_DAYS", "36500")
    get_settings.cache_clear()
    return lake_dir


def mock_api(channels: httpx.Response | None = None) -> respx.Route:
    route = respx.get(f"{BASE_URL}/channels").mock(
        return_value=channels or httpx.Response(200, json=load("channels.json"))
    )
    respx.get(f"{BASE_URL}/playlistItems").respond(json=load("playlist_items.json"))
    respx.get(f"{BASE_URL}/videos").respond(json=load("videos.json"))
    respx.get(f"{BASE_URL}/commentThreads").respond(json=load("comment_threads.json"))
    return route


def materialize(
    partition: str, retry_policy: dg.RetryPolicy = NO_DELAY_RETRY
) -> dg.ExecuteInProcessResult:
    asset = build_youtube_bronze(PARTITIONS, retry_policy=retry_policy)
    return dg.materialize(
        [asset],
        partition_key=partition,
        resources={"youtube": FakeYouTube()},
        raise_on_error=False,
    )


def failure_message(result: dg.ExecuteInProcessResult) -> str:
    failures = result.get_step_failure_events()
    assert failures, "expected the step to fail"
    data = failures[-1].step_failure_data
    return (data.user_failure_data.description if data.user_failure_data else "") or (
        data.error.message if data.error else ""
    )


def parquet_files(lake: Path) -> list[Path]:
    return sorted(lake.rglob("*.parquet"))


@respx.mock
def test_materialises_todays_partition_with_metadata(lake: Path) -> None:
    mock_api()

    result = materialize(TODAY.isoformat())

    assert result.success
    for entity in YOUTUBE_ENTITIES:
        path = Path(partition_uri("youtube", entity, TODAY, lake_uri=lake.as_posix()))
        assert path.exists(), entity
        frame = pl.read_parquet(path)
        materialization = result.asset_materializations_for_node("youtube_bronze")
        meta = next(m for m in materialization if m.asset_key == bronze_key("youtube", entity))
        assert meta.metadata["dagster/row_count"].value == frame.height
        assert meta.metadata["youtube_quota_units"].value > 0
        assert meta.partition == TODAY.isoformat()


@respx.mock
def test_rejects_a_partition_that_is_not_today(lake: Path) -> None:
    channels = mock_api()
    yesterday = (TODAY - timedelta(days=1)).isoformat()

    result = materialize(yesterday)

    assert not result.success
    assert "only today's (UTC) partition" in failure_message(result)
    assert channels.call_count == 0
    assert parquet_files(lake) == []


@respx.mock
def test_quota_exceeded_fails_without_retry(lake: Path) -> None:
    quota = httpx.Response(403, json={"error": {"errors": [{"reason": "quotaExceeded"}]}})
    channels = mock_api(channels=quota)

    result = materialize(TODAY.isoformat())

    assert not result.success
    assert "quota exhausted" in failure_message(result)
    assert channels.call_count == 1  # one attempt: no step retry
    assert parquet_files(lake) == []


@respx.mock
def test_transient_error_is_retried(lake: Path) -> None:
    channels = mock_api(channels=httpx.Response(400, json={"error": {"message": "bad"}}))

    result = materialize(TODAY.isoformat())

    assert not result.success
    assert channels.call_count == 3  # first attempt + max_retries=2


@respx.mock
def test_missing_creator_fails_and_writes_nothing(
    lake: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    mock_api()  # the API only knows the first channel
    accounts = tmp_path / "two.yml"
    accounts.write_text(
        "creators:\n"
        "  - slug: mrbeast\n"
        "    display_name: MrBeast\n"
        f"    youtube_channel_id: {CHANNEL_ID}\n"
        "  - slug: gone\n"
        "    display_name: Gone\n"
        "    youtube_channel_id: UCdeletedchannel000000000\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("TRACKED_ACCOUNTS_PATH", accounts.as_posix())
    get_settings.cache_clear()

    result = materialize(TODAY.isoformat())

    assert not result.success
    assert "extracted 1 of 2" in failure_message(result)
    assert parquet_files(lake) == []


def test_default_retry_policy_backs_off_exponentially() -> None:
    assert INGEST_RETRY_POLICY.max_retries == 2
    assert INGEST_RETRY_POLICY.backoff == dg.Backoff.EXPONENTIAL
    assert INGEST_RETRY_POLICY.delay and INGEST_RETRY_POLICY.delay > 0
