"""Every dbt model, seed and test as a Dagster asset, linked to the Bronze ingestion assets."""

import os
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from socialpulse.config import Settings, get_settings
from socialpulse.ingestion.lake import uri_to_local_path
from socialpulse.orchestration.assets import bronze_key

# The dbt project ships inside the repo, next to `src/`; locate it from this file so it is
# found whatever the working directory is.
DBT_PROJECT_DIR = Path(__file__).resolve().parents[3] / "warehouse" / "dbt_socialpulse"

dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR, profiles_dir=DBT_PROJECT_DIR)
# Under `dagster dev`, re-run `dbt parse` on load so model edits show up without a manual step.
# Elsewhere (tests, CI, Docker) the manifest must already exist: `dbt deps && dbt parse`.
dbt_project.prepare_if_dev()


class SocialPulseTranslator(DagsterDbtTranslator):
    """Map dbt sources onto the Bronze asset keys and group models by medallion layer."""

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> dg.AssetKey:
        if dbt_resource_props["resource_type"] == "source":
            return bronze_key(dbt_resource_props["source_name"], dbt_resource_props["name"])
        return super().get_asset_key(dbt_resource_props)

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        # dbt_project.yml puts staging and seeds in schema `silver`, marts in `gold`.
        return dbt_resource_props.get("config", {}).get("schema") or super().get_group_name(
            dbt_resource_props
        )


def dbt_env(settings: Settings) -> dict[str, str]:
    """Absolute `LAKE_URI` and `DUCKDB_PATH` for the dbt subprocess.

    dagster-dbt runs dbt from the project folder, but our paths are relative to the repo root
    (where the CLI commands run), so resolve them against the current directory first.
    """
    lake = settings.lake_uri
    if "://" not in lake or lake.startswith("file://"):
        lake = uri_to_local_path(lake).resolve().as_posix()
    return {
        "LAKE_URI": lake,
        "DUCKDB_PATH": settings.duckdb_path.resolve().as_posix(),
    }


@contextmanager
def patched_environ(values: Mapping[str, str]) -> Iterator[None]:
    """Set environment variables for the duration of the block, then restore them."""
    saved = {key: os.environ.get(key) for key in values}
    os.environ.update(values)
    try:
        yield
    finally:
        for key, old in saved.items():
            if old is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = old


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    dagster_dbt_translator=SocialPulseTranslator(),
)
def socialpulse_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    """`dbt build`: seeds, Silver views, Gold tables, and their tests, in dependency order."""
    # dbt-core copies os.environ when it starts the subprocess.
    with patched_environ(dbt_env(get_settings())):
        yield from dbt.cli(["build"], context=context).stream()
