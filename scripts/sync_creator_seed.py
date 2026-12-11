"""Generate the dbt `creators` seed from `config/tracked_accounts.yml`.

The YAML file stays the single source of truth for tracked creators; the seed is a committed copy
so `dbt build` needs no Python step. CI runs `--check` to catch drift.

Usage:
    uv run python scripts/sync_creator_seed.py           # rewrite the seed
    uv run python scripts/sync_creator_seed.py --check   # exit 1 if the seed is out of date
"""

import argparse
import csv
import io
import sys
from collections.abc import Sequence
from pathlib import Path

from socialpulse.accounts import Creator, load_accounts

REPO_ROOT = Path(__file__).resolve().parents[1]
SEED_PATH = REPO_ROOT / "warehouse/dbt_socialpulse/seeds/creators.csv"
COLUMNS = ("creator_slug", "display_name", "youtube_handle", "youtube_channel_id")


def render_seed(creators: Sequence[Creator]) -> str:
    """Return the seed CSV for YouTube creators, sorted by slug, with LF line endings."""
    missing = [c.slug for c in creators if c.youtube_handle and not c.youtube_channel_id]
    if missing:
        raise ValueError(
            f"youtube_channel_id missing for: {', '.join(missing)} "
            "(look it up with `uv run python -m socialpulse.ingestion.resolve_youtube`)"
        )
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(COLUMNS)
    for creator in sorted(creators, key=lambda c: c.slug):
        if not creator.youtube_channel_id:
            continue
        writer.writerow(
            (
                creator.slug,
                creator.display_name,
                creator.youtube_handle or "",
                creator.youtube_channel_id,
            )
        )
    return buffer.getvalue()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="fail if the seed is out of date")
    parser.add_argument("--accounts", type=Path, default=REPO_ROOT / "config/tracked_accounts.yml")
    parser.add_argument("--seed", type=Path, default=SEED_PATH)
    args = parser.parse_args(argv)

    expected = render_seed(load_accounts(args.accounts))
    current = args.seed.read_text(encoding="utf-8") if args.seed.exists() else None
    if args.check:
        if current != expected:
            print(f"{args.seed} is out of date: run scripts/sync_creator_seed.py", file=sys.stderr)
            return 1
        print(f"{args.seed} is up to date")
        return 0
    args.seed.parent.mkdir(parents=True, exist_ok=True)
    args.seed.write_text(expected, encoding="utf-8", newline="")
    print(f"wrote {args.seed}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
