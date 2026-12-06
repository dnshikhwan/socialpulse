"""Thin YouTube Data API v3 client built on httpx, with retries and quota accounting.

The API key is sent in the `x-goog-api-key` header, never in the URL, so it cannot leak through
httpx request logs or exception messages. `search.list` (100 units) is deliberately not exposed.
"""

import logging
import re
import time
from collections.abc import Callable, Iterator, Sequence
from datetime import datetime
from typing import Any

import httpx

logger = logging.getLogger(__name__)

BASE_URL = "https://www.googleapis.com/youtube/v3"
MAX_BATCH = 50
MAX_ATTEMPTS = 4
QUOTA_WARNING_UNITS = 5_000
_RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})
_DURATION_RE = re.compile(
    r"^P(?:(?P<days>\d+)D)?(?:T(?:(?P<hours>\d+)H)?(?:(?P<minutes>\d+)M)?(?:(?P<seconds>\d+)S)?)?$"
)


class YouTubeAPIError(RuntimeError):
    """A non-retryable YouTube API failure (message never contains the API key)."""


class QuotaExceededError(YouTubeAPIError):
    """The daily API quota is exhausted; the run must stop."""


class CommentsDisabledError(YouTubeAPIError):
    """Comments are disabled for the requested video."""


def parse_duration_seconds(duration: str) -> int:
    """Convert an ISO-8601 duration such as `PT1H2M3S` to whole seconds."""
    match = _DURATION_RE.match(duration)
    if match is None:
        raise ValueError(f"unsupported ISO-8601 duration: {duration!r}")
    parts = {key: int(value) for key, value in match.groupdict(default="0").items()}
    return (
        parts["days"] * 86_400 + parts["hours"] * 3_600 + parts["minutes"] * 60 + parts["seconds"]
    )


def parse_timestamp(value: str) -> datetime:
    """Parse an API RFC-3339 timestamp (`...Z`) into an aware datetime."""
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _batches(items: Sequence[str], size: int = MAX_BATCH) -> Iterator[list[str]]:
    for start in range(0, len(items), size):
        yield list(items[start : start + size])


def _error_reason(response: httpx.Response) -> tuple[str, str]:
    try:
        error = response.json()["error"]
        return error["errors"][0].get("reason", ""), error.get("message", "")
    except (ValueError, KeyError, IndexError, TypeError):
        return "", ""


class YouTubeClient:
    """Each call costs 1 quota unit per request; `units_used` tracks the running total."""

    def __init__(
        self,
        api_key: str,
        *,
        client: httpx.Client | None = None,
        sleep: Callable[[float], None] = time.sleep,
        timeout: float = 30.0,
    ) -> None:
        self._http = client or httpx.Client(timeout=timeout)
        self._owns_http = client is None
        self._headers = {"x-goog-api-key": api_key}
        self._sleep = sleep
        self.units_used = 0
        self._warned = False

    def close(self) -> None:
        if self._owns_http:
            self._http.close()

    def __enter__(self) -> "YouTubeClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    # -- low level -------------------------------------------------------------------------

    def _count_unit(self) -> None:
        self.units_used += 1
        if self.units_used > QUOTA_WARNING_UNITS and not self._warned:
            self._warned = True
            logger.warning(
                "youtube quota usage above warning threshold",
                extra={"units_used": self.units_used, "threshold": QUOTA_WARNING_UNITS},
            )

    def _get(self, endpoint: str, params: dict[str, Any]) -> dict[str, Any]:
        url = f"{BASE_URL}/{endpoint}"
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                response = self._http.get(url, params=params, headers=self._headers)
            except httpx.TransportError as error:
                if attempt == MAX_ATTEMPTS:
                    raise YouTubeAPIError(
                        f"{endpoint}: transport error {type(error).__name__}"
                    ) from None
                self._backoff(endpoint, attempt, type(error).__name__)
                continue

            self._count_unit()
            if response.status_code in _RETRYABLE_STATUS:
                if attempt == MAX_ATTEMPTS:
                    raise YouTubeAPIError(f"{endpoint}: HTTP {response.status_code} after retries")
                self._backoff(endpoint, attempt, str(response.status_code))
                continue
            if response.is_success:
                return response.json()
            self._raise_for_error(endpoint, response)
        raise AssertionError("unreachable")  # pragma: no cover

    def _backoff(self, endpoint: str, attempt: int, cause: str) -> None:
        delay = 2 ** (attempt - 1)
        logger.warning(
            "retrying youtube request",
            extra={"endpoint": endpoint, "attempt": attempt, "cause": cause, "delay_s": delay},
        )
        self._sleep(delay)

    @staticmethod
    def _raise_for_error(endpoint: str, response: httpx.Response) -> None:
        reason, message = _error_reason(response)
        if reason in {"quotaExceeded", "dailyLimitExceeded", "rateLimitExceeded"}:
            raise QuotaExceededError(f"{endpoint}: {reason}")
        if reason == "commentsDisabled":
            raise CommentsDisabledError(f"{endpoint}: commentsDisabled")
        raise YouTubeAPIError(f"{endpoint}: HTTP {response.status_code} {reason} {message}".strip())

    # -- endpoints -------------------------------------------------------------------------

    def resolve_channel_id(self, handle: str) -> str | None:
        """Resolve an `@handle` to a channel ID (1 unit); `None` if not found."""
        data = self._get("channels", {"part": "id", "forHandle": handle})
        items = data.get("items", [])
        return items[0]["id"] if items else None

    def get_channels(self, ids: Sequence[str]) -> list[dict[str, Any]]:
        """Fetch snippet, statistics and contentDetails for channels (1 unit per ≤50 IDs)."""
        items: list[dict[str, Any]] = []
        for batch in _batches(ids):
            data = self._get(
                "channels",
                {"part": "snippet,statistics,contentDetails", "id": ",".join(batch)},
            )
            items.extend(data.get("items", []))
        return items

    def get_recent_video_ids(self, uploads_playlist_id: str, since: datetime) -> list[str]:
        """Video IDs from the uploads playlist published at or after `since` (1 unit per page).

        The uploads playlist is newest-first, so paging stops at the first older item.
        """
        video_ids: list[str] = []
        page_token: str | None = None
        while True:
            params: dict[str, Any] = {
                "part": "contentDetails",
                "playlistId": uploads_playlist_id,
                "maxResults": MAX_BATCH,
            }
            if page_token:
                params["pageToken"] = page_token
            data = self._get("playlistItems", params)
            for item in data.get("items", []):
                details = item["contentDetails"]
                published = parse_timestamp(details["videoPublishedAt"])
                if published < since:
                    return video_ids
                video_ids.append(details["videoId"])
            page_token = data.get("nextPageToken")
            if not page_token:
                return video_ids

    def get_videos(self, ids: Sequence[str]) -> list[dict[str, Any]]:
        """Fetch snippet, statistics and contentDetails for videos (1 unit per ≤50 IDs)."""
        items: list[dict[str, Any]] = []
        for batch in _batches(ids):
            data = self._get(
                "videos",
                {"part": "snippet,statistics,contentDetails", "id": ",".join(batch)},
            )
            items.extend(data.get("items", []))
        return items

    def get_top_comments(self, video_id: str, limit: int) -> list[dict[str, Any]]:
        """Top-level comment threads by relevance, up to `limit` (1 unit per page of 100).

        Raises `CommentsDisabledError` if the video has comments turned off.
        """
        comments: list[dict[str, Any]] = []
        page_token: str | None = None
        while len(comments) < limit:
            params: dict[str, Any] = {
                "part": "snippet",
                "videoId": video_id,
                "order": "relevance",
                "maxResults": 100,
                "textFormat": "plainText",
            }
            if page_token:
                params["pageToken"] = page_token
            data = self._get("commentThreads", params)
            comments.extend(data.get("items", []))
            page_token = data.get("nextPageToken")
            if not page_token:
                break
        return comments[:limit]
