"""Application settings, loaded from environment variables and an optional `.env` file."""

from datetime import date
from functools import lru_cache
from pathlib import Path

from pydantic import PositiveInt, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Every setting maps to the upper-cased environment variable of the same name."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_ignore_empty=True,
        extra="ignore",
    )

    lake_uri: str = "file://./data/lake"
    youtube_api_key: SecretStr | None = None
    tracked_accounts_path: Path = Path("config/tracked_accounts.yml")
    comment_sample_per_video: PositiveInt = 300
    video_lookback_days: PositiveInt = 30
    log_level: str = "INFO"
    # dbt's DuckDB warehouse file (also read by dbt's profiles.yml as DUCKDB_PATH)
    duckdb_path: Path = Path("data/warehouse.duckdb")
    # First Dagster ingestion partition: the first local run. Past days can never be filled
    # (APIs return current values only), so an earlier start would show permanent gaps.
    dagster_partitions_start: date = date(2026, 12, 11)


@lru_cache
def get_settings() -> Settings:
    """Return the process-wide settings instance."""
    return Settings()
