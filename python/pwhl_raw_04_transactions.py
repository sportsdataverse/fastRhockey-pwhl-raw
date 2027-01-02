"""Stage 04 — the league site's transactions page and roster-status news posts, per season.

Usage::

    python -m pwhl_raw_04_transactions -s 2027 [-e 2027] [--out pwhl]
    PWHL_RAW_ARGS="-s 2027" scripts/pwhl_raw.sh 04

Exit code 1 when the page or any post could not be read; what could be read is saved.
"""

from __future__ import annotations

import argparse


def main(argv: list[str] | None = None) -> int:
    from pwhl_raw.transactions import FIRST_SEASON, capture

    ap = argparse.ArgumentParser(prog="python -m pwhl_raw_04_transactions")
    ap.add_argument("-s", "--start", type=int, required=True, help="season END year (2026 = 2025-26)")
    ap.add_argument("-e", "--end", type=int, help="end season END year (default: --start)")
    ap.add_argument("--out", default="pwhl")
    a = ap.parse_args(argv)
    if a.start < FIRST_SEASON:
        ap.error(f"the first season is {FIRST_SEASON}")
    return 1 if sum(capture(y, a.out) for y in range(a.start, (a.end or a.start) + 1)) else 0


if __name__ == "__main__":
    raise SystemExit(main())
