"""Tracked creators, loaded from the YAML file named by `Settings.tracked_accounts_path`."""

from pathlib import Path
from typing import Annotated, Self

import yaml
from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    ValidationError,
    model_validator,
)

from socialpulse.config import get_settings


class AccountsConfigError(ValueError):
    """The tracked accounts file is missing or invalid."""


def _blank_to_none(value: object) -> object:
    return None if isinstance(value, str) and not value.strip() else value


OptionalHandle = Annotated[str | None, BeforeValidator(_blank_to_none)]


class Creator(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, str_strip_whitespace=True)

    slug: str = Field(pattern=r"^[a-z0-9]+(-[a-z0-9]+)*$")
    display_name: str = Field(min_length=1)
    youtube_handle: OptionalHandle = None
    youtube_channel_id: OptionalHandle = None
    bluesky_handle: OptionalHandle = None

    @model_validator(mode="after")
    def _require_platform(self) -> Self:
        if not (self.youtube_handle or self.youtube_channel_id or self.bluesky_handle):
            raise ValueError(f"creator '{self.slug}' needs at least one platform")
        return self


class TrackedAccounts(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    creators: list[Creator] = Field(min_length=1)

    @model_validator(mode="after")
    def _require_unique_slugs(self) -> Self:
        slugs = [creator.slug for creator in self.creators]
        duplicates = sorted({slug for slug in slugs if slugs.count(slug) > 1})
        if duplicates:
            raise ValueError(f"duplicate slug: {', '.join(duplicates)}")
        return self


def load_accounts(path: Path | None = None) -> list[Creator]:
    """Read and validate the tracked creators, defaulting to the configured path."""
    path = path or get_settings().tracked_accounts_path
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
        return TrackedAccounts.model_validate(data).creators
    except (OSError, yaml.YAMLError, ValidationError) as error:
        raise AccountsConfigError(f"invalid tracked accounts file {path}: {error}") from error
