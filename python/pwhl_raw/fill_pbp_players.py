"""Fill empty player, goalie and team fields in the saved plays of every captured game. No network.

sdv-py #1860 reads the shooter and blocker from the feed, and its second-player change reads the visiting faceoff
taker, the player hit and the goalie going out. Games captured before those have them empty. Each game's payloads are
parsed again and only an EMPTY field of an ``EVENTS`` row is filled: a full re-parse would also drop the ``skaters_*`` /
``strength_state*`` columns and round coordinates differently. An id of 0, the feed's "nobody", counts as empty on
every row and becomes null. ``uv.lock`` pins the parser, so refresh it first; an older parser is refused. Then rebuild
``pwhl_pbp`` in fastRhockey-pwhl-data::

    uv lock --upgrade-package sportsdataverse && uv sync
    PYTHONPATH=python python -m pwhl_raw.fill_pbp_players --dry-run  # count
    PYTHONPATH=python python -m pwhl_raw.fill_pbp_players            # write

A game whose rows would change in number or order is reported and left alone.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path
from typing import Any

from pwhl_raw.client import cast_ids_int64

EVENTS = {"blocked_shot", "shootout", "penaltyshot", "faceoff", "hit", "goalie_change"}
FIELDS = [
    "team_id",
    "player_team_id",
    "goal",
    *(f"{who}_{part}" for who in ("player", "player_two") for part in ("id", "name_first", "name_last", "position")),
    *(f"{who}_{part}" for who in ("goalie", "goalie_out") for part in ("id", "first", "last")),
]
NOBODY = (0, "0")


def reparse(final: dict[str, Any], gid: int) -> list[dict[str, Any]]:
    """The plays of one game, parsed today from its saved payloads."""
    from sportsdataverse.pwhl import pwhl_api

    saved = {
        "gameCenterPlayByPlay": "pbp_raw",
        "gamesummary": "gc_raw",
        "gameshifts": "shifts_raw",
    }

    def from_disk(league: str, feed: str, view: str, params: dict | None = None, **kwargs: Any) -> Any:
        return final.get(saved[view]) or {}

    live = pwhl_api.hockeytech_api
    pwhl_api.hockeytech_api = from_disk
    try:
        return cast_ids_int64(pwhl_api.pwhl_pbp(game_id=gid)).to_dicts()
    finally:
        pwhl_api.hockeytech_api = live


def fill(old: list[dict[str, Any]], new: list[dict[str, Any]]) -> Counter[tuple[str, str]] | None:
    """Fill ``old`` in place from ``new``; None when the two are not the same rows in the same order."""
    same = ("event", "period_of_game", "time_of_period")
    if len(old) != len(new) or any(o.get(k) != n.get(k) for o, n in zip(old, new) for k in same):
        return None
    filled: Counter[tuple[str, str]] = Counter()
    for o, n in zip(old, new):
        for k in ("player_id", "player_two_id", "goalie_id"):
            if o.get(k) in NOBODY:
                o[k] = None if n.get(k) in NOBODY else n.get(k)
                filled[o["event"], f"{k} (was 0)"] += 1
        if o["event"] in EVENTS:
            for k in FIELDS:
                nobody = n.get(k) is None or (k.endswith("_id") and n[k] in NOBODY)
                if o.get(k) is None and not nobody:
                    o[k] = n[k]
                    filled[o["event"], k] += 1
    return filled


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--final-dir", type=Path, default=Path("pwhl/json/final"))
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    total: Counter[tuple[str, str]] = Counter()
    games = changed = 0
    left: list[str] = []
    for path in sorted(a.final_dir.glob("*.json"), key=lambda p: int(p.stem)):
        final = json.loads(path.read_text(encoding="utf-8"))
        if not final.get("pbp") or not final.get("pbp_raw"):
            continue
        games += 1
        new = reparse(final, int(path.stem))
        if new and "goalie_out_id" not in new[0]:
            sys.exit(
                "the installed sportsdataverse has no second-player fields: uv lock --upgrade-package sportsdataverse"
            )
        filled = fill(final["pbp"], new)
        if filled is None:
            left.append(path.stem)
        elif filled:
            changed += 1
            total += filled
            if not a.dry_run:
                # compact, as the R scraper writes it: the commit shows only what changed
                text = json.dumps(final, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
                path.write_text(text + "\n", encoding="utf-8", newline="\n")
    print(f"{games} games read, {changed} {'would be filled' if a.dry_run else 'filled'}, left alone: {left or 'none'}")
    for (event, column), n in sorted(total.items()):
        print(f"  {event:14} {column:24} {n}")
    return 1 if left else 0


if __name__ == "__main__":
    sys.exit(main())
