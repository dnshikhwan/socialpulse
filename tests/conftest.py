"""Shared fixtures: keep tests independent of the developer's environment."""

from pathlib import Path

import pytest

from socialpulse.config import Settings, get_settings


@pytest.fixture(autouse=True)
def isolated_settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Run each test without real env vars, a real `.env`, or cached settings."""
    for field in Settings.model_fields:
        monkeypatch.delenv(field.upper(), raising=False)
    monkeypatch.chdir(tmp_path)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()
