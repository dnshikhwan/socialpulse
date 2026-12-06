"""Print YouTube channel IDs for the handles in `tracked_accounts.yml`.

Usage: `uv run python -m socialpulse.ingestion.resolve_youtube`
"""

import sys

from socialpulse.accounts import load_accounts
from socialpulse.config import get_settings
from socialpulse.ingestion.youtube_client import YouTubeClient


def main() -> int:
    api_key = get_settings().youtube_api_key
    if api_key is None:
        print("YOUTUBE_API_KEY is not set (add it to .env)", file=sys.stderr)
        return 1

    with YouTubeClient(api_key.get_secret_value()) as client:
        for creator in load_accounts():
            if not creator.youtube_handle:
                continue
            channel_id = client.resolve_channel_id(creator.youtube_handle)
            if channel_id is None:
                print(f"{creator.slug}\t{creator.youtube_handle}\tNOT FOUND")
                continue
            title = client.get_channels([channel_id])[0]["snippet"]["title"]
            print(f"{creator.slug}\t{creator.youtube_handle}\t{channel_id}\t{title}")
        print(f"units used: {client.units_used}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
