from pathlib import Path

import pytest

from socialpulse.accounts import AccountsConfigError, load_accounts

REPO_ACCOUNTS = Path(__file__).parents[1] / "config" / "tracked_accounts.yml"


def write_accounts(text: str) -> Path:
    path = Path("accounts.yml")
    path.write_text(text, encoding="utf-8")
    return path


def test_valid_file_parses():
    path = write_accounts(
        """
creators:
  - slug: alice
    display_name: Alice
    youtube_handle: "@alice"
    youtube_channel_id:
    bluesky_handle: ""
  - slug: bob-b
    display_name: Bob
    bluesky_handle: bob.bsky.social
"""
    )

    alice, bob = load_accounts(path)

    assert alice.slug == "alice"
    assert alice.youtube_handle == "@alice"
    assert alice.youtube_channel_id is None
    assert alice.bluesky_handle is None
    assert bob.bluesky_handle == "bob.bsky.social"


def test_duplicate_slug_is_rejected():
    path = write_accounts(
        """
creators:
  - {slug: alice, display_name: Alice, youtube_handle: "@a"}
  - {slug: alice, display_name: Other, youtube_handle: "@b"}
"""
    )

    with pytest.raises(AccountsConfigError, match="duplicate slug.*alice"):
        load_accounts(path)


def test_creator_without_platform_is_rejected():
    path = write_accounts("creators:\n  - {slug: ghost, display_name: Ghost}\n")

    with pytest.raises(AccountsConfigError, match="ghost.*at least one platform"):
        load_accounts(path)


@pytest.mark.parametrize(
    "text",
    [
        "",
        "creators: []\n",
        "creators:\n  - {slug: 'Not A Slug', display_name: X, youtube_handle: '@x'}\n",
        "creators:\n  - {slug: x, display_name: X, youtube_handle: '@x', youtub_id: y}\n",
        "creators: [unclosed\n",
    ],
    ids=["empty-file", "no-creators", "unsafe-slug", "unknown-key", "bad-yaml"],
)
def test_invalid_file_error_names_the_file(text):
    path = write_accounts(text)

    with pytest.raises(AccountsConfigError, match="accounts.yml"):
        load_accounts(path)


def test_missing_file_is_reported():
    with pytest.raises(AccountsConfigError, match="nope.yml"):
        load_accounts(Path("nope.yml"))


def test_default_path_comes_from_settings(monkeypatch):
    path = write_accounts("creators:\n  - {slug: x, display_name: X, youtube_handle: '@x'}\n")
    monkeypatch.setenv("TRACKED_ACCOUNTS_PATH", str(path))

    assert [creator.slug for creator in load_accounts()] == ["x"]


def test_repo_config_tracks_the_launch_creators():
    creators = load_accounts(REPO_ACCOUNTS)

    assert {c.slug: c.youtube_handle for c in creators} == {
        "mrbeast": "@MrBeast",
        "ishowspeed": "@IShowSpeed",
    }
