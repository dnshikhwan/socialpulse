from pathlib import Path

import pytest
from pydantic import ValidationError

from socialpulse.config import Settings, get_settings

ENV_EXAMPLE = Path(__file__).parents[1] / ".env.example"


def test_defaults():
    settings = Settings()

    assert settings.lake_uri == "file://./data/lake"
    assert settings.youtube_api_key is None
    assert settings.tracked_accounts_path == Path("config/tracked_accounts.yml")
    assert settings.comment_sample_per_video == 300
    assert settings.video_lookback_days == 30
    assert settings.log_level == "INFO"


def test_env_vars_override_defaults(monkeypatch):
    monkeypatch.setenv("LAKE_URI", "gs://bucket/lake")
    monkeypatch.setenv("COMMENT_SAMPLE_PER_VIDEO", "50")

    settings = Settings()

    assert settings.lake_uri == "gs://bucket/lake"
    assert settings.comment_sample_per_video == 50


def test_reads_dotenv_file_and_ignores_unknown_keys():
    Path(".env").write_text("VIDEO_LOOKBACK_DAYS=7\nUNRELATED=1\n", encoding="utf-8")

    assert Settings().video_lookback_days == 7


def test_youtube_api_key_is_never_shown(monkeypatch):
    monkeypatch.setenv("YOUTUBE_API_KEY", "super-secret-value")

    settings = Settings()

    assert "super-secret-value" not in repr(settings)
    assert "super-secret-value" not in str(settings)
    assert "super-secret-value" not in settings.model_dump_json()
    assert settings.youtube_api_key.get_secret_value() == "super-secret-value"


def test_empty_values_fall_back_to_defaults(monkeypatch):
    monkeypatch.setenv("YOUTUBE_API_KEY", "")
    monkeypatch.setenv("LAKE_URI", "")

    settings = Settings()

    assert settings.youtube_api_key is None
    assert settings.lake_uri == "file://./data/lake"


@pytest.mark.parametrize("name", ["COMMENT_SAMPLE_PER_VIDEO", "VIDEO_LOOKBACK_DAYS"])
def test_non_positive_limits_are_rejected(monkeypatch, name):
    monkeypatch.setenv(name, "0")

    with pytest.raises(ValidationError):
        Settings()


def test_get_settings_is_cached():
    assert get_settings() is get_settings()


def test_env_example_lists_every_setting():
    lines = ENV_EXAMPLE.read_text(encoding="utf-8").splitlines()
    keys = {line.split("=", 1)[0] for line in lines if "=" in line and not line.startswith("#")}

    assert keys == {field.upper() for field in Settings.model_fields}
