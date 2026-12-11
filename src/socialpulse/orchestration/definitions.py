"""Dagster entry point: `uv run dagster dev -m socialpulse.orchestration.definitions`."""

import dagster as dg
from dagster_dbt import DbtCliResource

from socialpulse.config import get_settings
from socialpulse.orchestration.assets import (
    YouTubeResource,
    build_youtube_bronze,
    daily_partitions,
)
from socialpulse.orchestration.dbt import dbt_project, socialpulse_dbt_assets

partitions = daily_partitions(get_settings().dagster_partitions_start)

defs = dg.Definitions(
    assets=[build_youtube_bronze(partitions), socialpulse_dbt_assets],
    resources={
        "youtube": YouTubeResource(),
        "dbt": DbtCliResource(project_dir=dbt_project),
    },
)
