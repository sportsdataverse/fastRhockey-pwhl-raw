"""Stage 04 on a shortened copy of the 2025-26 transactions page and on sentences from real posts."""

import json
from pathlib import Path

from pwhl_raw import transactions as tx

PAGE = (Path(__file__).parent / "fixtures" / "transactions" / "transactions_2025_26.html").read_text(encoding="utf-8")


def test_tables_keep_headings_rows_line_breaks_and_links():
    signings, trades = tx.parse_tables(PAGE)
    assert (signings["section"], trades["section"]) == ("Signings", "Trades")
    assert signings["columns"] == ["Team", "Player", "Position", "Previous Team", "Contract Type", "Date"]
    assert signings["rows"][0][1:4] == ["Nadia Mattivi", "D", "Montréal Victoire (Reserve Player)"]
    assert signings["links"][0][0].endswith("/stats/player/320/9/nadia-mattivi")
    assert trades["rows"][1][1] == "F Kristin O'Neill\n2025 Fourth Round Pick (Callie Shanahan)"


def test_post_dates_and_seasons():
    site = "https://www.thepwhl.com/en/"
    dates = {
        "news/2026/january/09/charges-ahola-activated": "2026-01-09",
        "teams/boston-fleet/news/2026/february/13/fleet-activate-brengman": "2026-02-13",
        "news/teams/montreal-victoire/2026/april/01/victoire-activate-ambrose": "2026-04-01",
        "news/2026/february/26VICTOIRE-ELEVATE-GIAQUINTO": "2026-02-26",
        "teams/montreal-victoire/equipes/victoire-de-montreal/news/2026/january/04/LINA-LJUNGBLOM": "2026-01-04",
        "news/2024/june/31/x": "2024-06-30",
        "news/2026/december/5-things-to-know": None,
        "transactions": None,
    }
    assert {u: tx.post_date(site + u) for u in dates} == dates
    assert (tx.season_of("2026-06-30"), tx.season_of("2026-07-01"), tx.season_label(2027)) == (2026, 2027, "2026-27")


def test_a_post_keeps_only_its_roster_sentences():
    page = """<h1>FLEET SIGN ZAFUTO</h1><script>var LTIR</script>
      <p>The Fleet signed Olivia Zafuto today. Rookie Olivia Mobley was placed on Long-Term Injured Reserve (LTIR).</p>
      <p>Tickets are on sale.</p><p>Reserves (1):<br>LTIR (1):<br>Hadley Hartmetz</p>"""
    assert tx.parse_post(page) == {
        "title": "FLEET SIGN ZAFUTO",
        "sentences": ["Rookie Olivia Mobley was placed on Long-Term Injured Reserve (LTIR).", "LTIR (1):; Hadley Hartmetz"],
    }


class Answer:
    def __init__(self, text, status=200):
        self.text, self.status_code = text, status

    def raise_for_status(self):
        if self.status_code >= 400:
            raise tx.requests.HTTPError(str(self.status_code))


def test_capture_reads_a_post_once_and_never_shrinks_what_is_saved(tmp_path, monkeypatch, capsys):
    post = "https://www.thepwhl.com/en/news/2026/january/09/a"
    broken = "https://www.thepwhl.com/en/news/2026/january/10/b"
    site = {
        f"{tx.SITE}/transactions-2025-26": Answer(PAGE),
        f"{tx.SITE}/sitemap.xml": Answer(f"<loc>{post}</loc><loc>{broken}</loc><loc>{tx.SITE}/schedule</loc>"),
        post: Answer("<h1>T</h1><p>She is on LTIR.</p>"),
        broken: Answer("", 403),
    }
    asked = []
    monkeypatch.setattr(tx, "_get", lambda url: (asked.append(url), site[url])[1])
    assert tx.capture(2026, tmp_path) == 1  # the 403 is counted, and left out so the next run asks again
    news = tmp_path / tx.OUT / "news_2026.json"
    assert [p["url"] for p in json.loads(news.read_text(encoding="utf-8"))] == [post]
    site[broken] = Answer("<h1>B</h1><p>Nothing here.</p>")
    site[f"{tx.SITE}/transactions-2025-26"] = Answer(PAGE[: PAGE.index("<h2>Trades")])
    saved = (tmp_path / tx.OUT / "transactions_2026.json").read_bytes()
    assert tx.capture(2026, tmp_path) == 1 and "keeping those" in capsys.readouterr().out
    assert (tmp_path / tx.OUT / "transactions_2026.json").read_bytes() == saved
    assert asked.count(post) == 1 and len(json.loads(news.read_text(encoding="utf-8"))) == 2
