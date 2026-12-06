import json
from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl
import pytest

from socialpulse.config import get_settings
from socialpulse.ingestion.lake import partition_uri, read_partition
from socialpulse.ingestion.run import SourceResult, main, resolve_date

TODAY = datetime.now(UTC).date()


def frame(n: int) -> pl.DataFrame:
    return pl.DataFrame({"id": list(range(n))})


def ok_youtube(creators, snapshot_date, settings) -> SourceResult:
    return SourceResult({"youtube/channels": frame(2), "youtube/videos": frame(5)}, youtube_units=7)


def ok_bluesky(creators, snapshot_date, settings) -> SourceResult:
    return SourceResult({"bluesky/profiles": frame(3)})


def broken_bluesky(creators, snapshot_date, settings) -> SourceResult:
    raise RuntimeError("bluesky is down")


@pytest.fixture
def lake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    accounts = tmp_path / "accounts.yml"
    accounts.write_text(
        "creators:\n  - slug: mrbeast\n    display_name: MrBeast\n    youtube_handle: '@MrBeast'\n",
        encoding="utf-8",
    )
    lake_dir = tmp_path / "lake"
    monkeypatch.setenv("LAKE_URI", lake_dir.as_posix())
    monkeypatch.setenv("TRACKED_ACCOUNTS_PATH", accounts.as_posix())
    get_settings.cache_clear()
    return lake_dir


def run_main(capsys: pytest.CaptureFixture[str], registry, *args: str) -> tuple[int, dict]:
    code = main(list(args), registry=registry)
    last_line = capsys.readouterr().out.strip().splitlines()[-1]
    return code, json.loads(last_line)


def parquet_files(lake: Path) -> list[Path]:
    return sorted(lake.rglob("part.parquet"))


def test_writes_every_entity_and_reports_summary(lake, capsys):
    registry = {"youtube": ok_youtube, "bluesky": ok_bluesky}

    code, summary = run_main(capsys, registry)

    assert code == 0
    assert summary["date"] == TODAY.isoformat()
    assert summary["rows"] == {"youtube/channels": 2, "youtube/videos": 5, "bluesky/profiles": 3}
    assert summary["youtube_units"] == 7
    assert summary["failures"] == {}
    assert summary["duration_seconds"] >= 0
    assert len(parquet_files(lake)) == 3
    assert read_partition("youtube", "videos", TODAY, lake_uri=lake).height == 5


def test_rerun_same_date_is_idempotent(lake, capsys):
    registry = {"youtube": ok_youtube}

    _, first = run_main(capsys, registry)
    files_after_first = parquet_files(lake)
    _, second = run_main(capsys, registry)

    assert parquet_files(lake) == files_after_first
    assert first["rows"] == second["rows"]
    assert read_partition("youtube", "channels", TODAY, lake_uri=lake).height == 2


def test_failing_source_does_not_block_others_and_exits_nonzero(lake, capsys):
    registry = {"youtube": ok_youtube, "bluesky": broken_bluesky}

    code, summary = run_main(capsys, registry)

    assert code == 1
    assert "bluesky" in summary["failures"]
    assert "bluesky is down" in summary["failures"]["bluesky"]
    assert summary["rows"] == {"youtube/channels": 2, "youtube/videos": 5}
    assert len(parquet_files(lake)) == 2


def test_past_date_requires_flag(lake, capsys):
    with pytest.raises(SystemExit) as exit_info:
        main(["--date", "2020-01-01"], registry={"youtube": ok_youtube})

    assert exit_info.value.code == 2
    assert "--allow-past-date" in capsys.readouterr().err
    assert parquet_files(lake) == []


def test_past_date_allowed_with_flag(lake, capsys):
    code, summary = run_main(
        capsys, {"youtube": ok_youtube}, "--date", "2020-01-01", "--allow-past-date"
    )

    assert code == 0
    assert summary["date"] == "2020-01-01"
    assert partition_uri("youtube", "videos", "2020-01-01", lake_uri=lake).endswith(
        "date=2020-01-01/part.parquet"
    )
    assert read_partition("youtube", "videos", date(2020, 1, 1), lake_uri=lake) is not None


def test_dry_run_writes_nothing(lake, capsys):
    code, summary = run_main(capsys, {"youtube": ok_youtube}, "--dry-run")

    assert code == 0
    assert summary["dry_run"] is True
    assert summary["rows"]["youtube/videos"] == 5
    assert parquet_files(lake) == []


def test_sources_flag_limits_run(lake, capsys):
    registry = {"youtube": ok_youtube, "bluesky": ok_bluesky}

    _, summary = run_main(capsys, registry, "--sources", "bluesky")

    assert list(summary["rows"]) == ["bluesky/profiles"]


def test_unknown_source_is_rejected(lake, capsys):
    with pytest.raises(SystemExit) as exit_info:
        main(["--sources", "tiktok"], registry={"youtube": ok_youtube})

    assert exit_info.value.code == 2
    assert "tiktok" in capsys.readouterr().err


def test_resolve_date_defaults_to_today():
    assert resolve_date(None, allow_past=False, today=date(2026, 12, 6)) == date(2026, 12, 6)
