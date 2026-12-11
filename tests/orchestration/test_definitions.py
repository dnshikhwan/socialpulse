"""Needs the dbt manifest: `uv run dbt deps && uv run dbt parse` (CI does this first)."""

import os
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest

from socialpulse.config import get_settings
from socialpulse.orchestration.dbt import dbt_env, patched_environ


@pytest.fixture(scope="module")
def defs() -> dg.Definitions:
    from socialpulse.orchestration.definitions import defs

    return defs


def key(path: str) -> dg.AssetKey:
    return dg.AssetKey.from_user_string(path)


def test_definitions_load(defs: dg.Definitions) -> None:
    dg.Definitions.validate_loadable(defs)


def test_lineage_runs_from_bronze_to_marts(defs: dg.Definitions) -> None:
    graph = defs.resolve_asset_graph()
    for entity in ("channels", "videos", "comments"):
        staging = graph.get(key(f"silver/stg_youtube__{entity}"))
        assert key(f"bronze/youtube/{entity}") in staging.parent_keys
    assert key("silver/stg_youtube__videos") in graph.get(key("gold/fct_video_daily")).parent_keys
    assert graph.get(key("gold/dim_creator")).group_name == "gold"


def test_bronze_assets_are_daily_partitioned_from_the_setting(defs: dg.Definitions) -> None:
    node = defs.resolve_asset_graph().get(key("bronze/youtube/channels"))
    partitions = node.partitions_def
    assert isinstance(partitions, dg.DailyPartitionsDefinition)
    assert partitions.start.date() == get_settings().dagster_partitions_start
    today = datetime.now(UTC).date().isoformat()
    assert partitions.get_last_partition_key() == today  # today is materialisable


def test_dbt_env_makes_local_paths_absolute(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("LAKE_URI", "file://./data/lake")
    monkeypatch.setenv("DUCKDB_PATH", "data/warehouse.duckdb")
    get_settings.cache_clear()

    env = dbt_env(get_settings())

    assert env["LAKE_URI"] == (tmp_path / "data" / "lake").resolve().as_posix()
    assert env["DUCKDB_PATH"] == (tmp_path / "data" / "warehouse.duckdb").resolve().as_posix()


def test_dbt_env_keeps_remote_lake_uri(monkeypatch) -> None:
    monkeypatch.setenv("LAKE_URI", "gs://bucket/prefix")
    get_settings.cache_clear()

    assert dbt_env(get_settings())["LAKE_URI"] == "gs://bucket/prefix"


def test_patched_environ_restores_previous_values(monkeypatch) -> None:
    monkeypatch.setenv("SP_KEEP", "old")
    monkeypatch.delenv("SP_NEW", raising=False)

    with patched_environ({"SP_KEEP": "new", "SP_NEW": "x"}):
        assert os.environ["SP_KEEP"] == "new"
        assert os.environ["SP_NEW"] == "x"

    assert os.environ["SP_KEEP"] == "old"
    assert "SP_NEW" not in os.environ
