"""Daily ingestion entry point: `python -m socialpulse.ingestion.run`.

Extracts every enabled source and writes one Bronze partition per entity. Source APIs only
return *current* values, so a run always describes "now"; `--date` just labels the partition.
"""

import argparse
import json
import logging
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl

from socialpulse.accounts import Creator, load_accounts
from socialpulse.config import Settings, get_settings
from socialpulse.ingestion.lake import write_partition
from socialpulse.ingestion.youtube_client import YouTubeClient
from socialpulse.ingestion.youtube_extract import youtube_extract
from socialpulse.logging import configure_logging

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SourceResult:
    """What one source produced: frames keyed `<source>/<entity>`, plus YouTube quota used."""

    frames: dict[str, pl.DataFrame]
    youtube_units: int = 0


SourceFn = Callable[[Sequence[Creator], date, Settings], SourceResult]


def _run_youtube(
    creators: Sequence[Creator], snapshot_date: date, settings: Settings
) -> SourceResult:
    if settings.youtube_api_key is None:
        raise RuntimeError("YOUTUBE_API_KEY is not set")
    with YouTubeClient(settings.youtube_api_key.get_secret_value()) as client:
        frames = youtube_extract(
            creators,
            snapshot_date,
            client=client,
            lookback_days=settings.video_lookback_days,
            comment_sample_per_video=settings.comment_sample_per_video,
        )
        return SourceResult(frames, client.units_used)


# Register new sources here (a second platform is deferred, D16); the runner needs no changes.
SOURCES: Mapping[str, SourceFn] = {"youtube": _run_youtube}


class DateNotAllowedError(ValueError):
    """The requested partition date is not today (UTC) and `--allow-past-date` was not given."""


@dataclass
class RunSummary:
    date: str
    dry_run: bool = False
    rows: dict[str, int] = field(default_factory=dict)
    youtube_units: int = 0
    duration_seconds: float = 0.0
    failures: dict[str, str] = field(default_factory=dict)

    def to_json(self) -> str:
        return json.dumps(
            {
                "date": self.date,
                "dry_run": self.dry_run,
                "rows": self.rows,
                "youtube_units": self.youtube_units,
                "duration_seconds": round(self.duration_seconds, 2),
                "failures": self.failures,
            }
        )


def resolve_date(requested: date | None, *, allow_past: bool, today: date | None = None) -> date:
    """Default to today (UTC); refuse other dates so current data is never labelled as history."""
    today = today or datetime.now(UTC).date()
    chosen = requested or today
    if chosen != today and not allow_past:
        raise DateNotAllowedError(
            f"--date {chosen} is not today ({today}); APIs only return current values. "
            "Pass --allow-past-date to label the partition anyway."
        )
    return chosen


def run_ingestion(
    snapshot_date: date,
    source_names: Sequence[str],
    *,
    registry: Mapping[str, SourceFn] = SOURCES,
    creators: Sequence[Creator],
    settings: Settings,
    lake_uri: str | Path | None = None,
    dry_run: bool = False,
) -> RunSummary:
    """Run each source independently; one failing source never blocks the others."""
    started = time.monotonic()
    summary = RunSummary(date=snapshot_date.isoformat(), dry_run=dry_run)

    for name in source_names:
        try:
            result = registry[name](creators, snapshot_date, settings)
            summary.youtube_units += result.youtube_units
            for key, frame in result.frames.items():
                source, entity = key.split("/", 1)
                if not dry_run:
                    write_partition(frame, source, entity, snapshot_date, lake_uri=lake_uri)
                summary.rows[key] = frame.height
        except Exception as error:  # noqa: BLE001 - isolate per-source failures
            logger.exception("source failed", extra={"source": name})
            summary.failures[name] = f"{type(error).__name__}: {error}"

    summary.duration_seconds = time.monotonic() - started
    return summary


def _parse_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"invalid date {value!r}, expected YYYY-MM-DD") from error


def build_parser(available: Sequence[str]) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m socialpulse.ingestion.run", description=__doc__
    )
    parser.add_argument("--date", type=_parse_date, help="partition date (default: today, UTC)")
    parser.add_argument(
        "--allow-past-date",
        action="store_true",
        help="allow a --date other than today (data is still fetched as of now)",
    )
    parser.add_argument(
        "--sources",
        default=",".join(available),
        help=f"comma-separated subset of: {', '.join(available)} (default: all)",
    )
    parser.add_argument("--dry-run", action="store_true", help="fetch and validate, write nothing")
    return parser


def main(argv: Sequence[str] | None = None, *, registry: Mapping[str, SourceFn] = SOURCES) -> int:
    parser = build_parser(list(registry))
    args = parser.parse_args(argv)

    names = [n.strip() for n in args.sources.split(",") if n.strip()]
    unknown = [n for n in names if n not in registry]
    if unknown or not names:
        parser.error(f"unknown source(s) {unknown or args.sources!r}; choose from {list(registry)}")

    try:
        snapshot_date = resolve_date(args.date, allow_past=args.allow_past_date)
    except DateNotAllowedError as error:
        parser.error(str(error))

    configure_logging()
    settings = get_settings()
    summary = run_ingestion(
        snapshot_date,
        names,
        registry=registry,
        creators=load_accounts(),
        settings=settings,
        dry_run=args.dry_run,
    )
    print(summary.to_json(), flush=True)  # final line of stdout; logs precede it
    return 1 if summary.failures else 0


if __name__ == "__main__":
    sys.exit(main())
