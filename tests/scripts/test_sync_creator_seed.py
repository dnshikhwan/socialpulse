import pytest
from script_loader import REPO_ROOT, load_script

from socialpulse.accounts import Creator

seed = load_script("sync_creator_seed")


def test_render_seed_sorts_by_slug_and_skips_non_youtube_creators() -> None:
    creators = [
        Creator(slug="zed", display_name="Zed", youtube_channel_id="UCzed"),
        Creator(slug="bsky-only", display_name="B", bluesky_handle="b.bsky.social"),
        Creator(
            slug="amy", display_name="Amy, Inc", youtube_handle="@amy", youtube_channel_id="UCa"
        ),
    ]

    assert seed.render_seed(creators) == (
        "creator_slug,display_name,youtube_handle,youtube_channel_id\n"
        'amy,"Amy, Inc",@amy,UCa\n'
        "zed,Zed,,UCzed\n"
    )


def test_render_seed_requires_channel_id_for_youtube_handles() -> None:
    creators = [Creator(slug="amy", display_name="Amy", youtube_handle="@amy")]

    with pytest.raises(ValueError, match="youtube_channel_id missing for: amy"):
        seed.render_seed(creators)


def test_committed_seed_matches_tracked_accounts() -> None:
    assert seed.main(["--check", "--accounts", str(REPO_ROOT / "config/tracked_accounts.yml")]) == 0


def test_check_fails_when_seed_is_stale(tmp_path) -> None:
    stale = tmp_path / "creators.csv"
    stale.write_text("creator_slug\n", encoding="utf-8")

    assert seed.main(["--check", "--seed", str(stale)]) == 1
