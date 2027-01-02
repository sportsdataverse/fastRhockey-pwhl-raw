# **fastRhockey-pwhl-raw** <a href='https://fastRhockey.sportsdataverse.org/'><img alt="fastRhockey hex logo" src='https://raw.githubusercontent.com/sportsdataverse/fastRhockey/main/logo.png' align="right" width="20%" min-width="100px"/></a>

**Raw PWHL data: one JSON file per game plus season schedules, saved daily in season from HockeyTech and built into tables by `fastRhockey-pwhl-data`.**

<!-- badges: start -->

[![daily scrape](https://img.shields.io/github/actions/workflow/status/sportsdataverse/fastRhockey-pwhl-raw/scrape_pwhl_raw.yml?branch=main&label=daily%20scrape&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/fastRhockey-pwhl-raw/actions/workflows/scrape_pwhl_raw.yml?query=branch%3Amain)
[![tests](https://img.shields.io/github/actions/workflow/status/sportsdataverse/fastRhockey-pwhl-raw/tests.yml?branch=main&label=tests&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/fastRhockey-pwhl-raw/actions/workflows/tests.yml?query=branch%3Amain)
[![orphan scripts](https://img.shields.io/github/actions/workflow/status/sportsdataverse/fastRhockey-pwhl-raw/orphan_scripts.yml?branch=main&label=orphan%20scripts&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/fastRhockey-pwhl-raw/actions/workflows/orphan_scripts.yml?query=branch%3Amain)
[![License: CC BY 4.0](https://img.shields.io/badge/License-CC%20BY%204.0-blue.svg?style=for-the-badge)](https://github.com/sportsdataverse/fastRhockey-pwhl-raw/blob/main/LICENSE)
[![Contributors](https://img.shields.io/github/contributors/sportsdataverse/fastRhockey-pwhl-raw?style=for-the-badge)](https://github.com/sportsdataverse/fastRhockey-pwhl-raw/graphs/contributors)
[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/fastRhockey-pwhl-raw?logo=github&style=for-the-badge)](https://github.com/sportsdataverse/fastRhockey-pwhl-raw)
[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

<!-- badges: end -->

## **fastRhockey PWHL workflow diagram**

This repository saves what HockeyTech's feeds return for the PWHL, one JSON file per game. [`fastRhockey-pwhl-data`](https://github.com/sportsdataverse/fastRhockey-pwhl-data)
compiles those files into one table per season and publishes them as GitHub releases on
[`sportsdataverse-data`](https://github.com/sportsdataverse/sportsdataverse-data/releases).

```mermaid
flowchart TB;
    subgraph A[fastRhockey-pwhl-raw];
        direction TB;
        A1[scripts/daily_pwhl_scraper.sh]-->A2[R/scrape_pwhl_raw.R];
        A3[scripts/pwhl_raw.sh]-->A4[python/pwhl_raw_01_schedules.py ... 04_transactions.py];
    end;

    subgraph B[fastRhockey-pwhl-data];
        direction TB;
        B1[scripts/daily_pwhl_R_processor.sh]-->B2[R/pwhl_data_creation.R];
    end;

    subgraph C[sportsdataverse Releases];
        direction TB;
        C1[pwhl_pbp];
        C2[pwhl_player_boxscores];
        C3[pwhl_rosters];
        C4[pwhl_schedules];
    end;

    A-->B;
    B-->C1;
    B-->C2;
    B-->C3;
    B-->C4;

    click C1 "https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_pbp" _blank;
    click C2 "https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_player_boxscores" _blank;
    click C3 "https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_rosters" _blank;
    click C4 "https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/pwhl_schedules" _blank;

```

## **What it produces**

The files are committed here. This repository publishes no releases. A season is the year it ends in: 2027 is
2026-27. Seasons start in 2023-24.

| Folder or file | What it holds |
|---|---|
| `pwhl/pwhl_schedule_master.parquet` | Every game of every season, in one table |
| `pwhl/schedules/` | One schedule per season |
| `pwhl/json/raw/` | Each game as HockeyTech returned it, one file per game id |
| `pwhl/json/final/` | Each game after cleaning. The build reads these |
| `pwhl/json/transactions/transactions_<season>.json` | The league's transactions page: signings, trades and expansion moves, as printed |
| `pwhl/json/transactions/news_<season>.json` | Every dated news post, with only its sentences on injured reserve, the reserve list and day-to-day players |

### **Data sources**

- **HockeyTech statviewfeed** — play-by-play, game summary, schedule
- **HockeyTech gc feed** — game center summary (scoring, penalties, shots, three stars)
- **HockeyTech modulekit** — game shifts (`view=gameshifts`)
- **thepwhl.com** — transactions pages and news posts. The 2024-25 page lost its signings table, so only that season's two trades are here

## **Usage**

### **Use the data**

Most people want the finished tables, not these files. [`fastRhockey`](https://fastRhockey.sportsdataverse.org/) loads them in R, and
[`sportsdataverse`](https://py.sportsdataverse.org/) loads them in Python. To read one stored game yourself:

```python
import requests

base = "https://raw.githubusercontent.com/sportsdataverse/fastRhockey-pwhl-raw/main"
game = requests.get(f"{base}/pwhl/json/final/98.json").json()
```

Other game ids are in `pwhl/pwhl_schedule_master.parquet`.

### **Run the scrapers**

| Command | What it does |
|---|---|
| `bash scripts/daily_pwhl_scraper.sh -s 2027 -e 2027` | Scrapes the season's schedule, games, transactions page and new news posts, commits and **pushes** |
| `bash scripts/daily_pwhl_scraper.sh -s 2027 -e 2027 -r FALSE` | The same, skipping games already saved |
| `PWHL_RAW_ARGS="-s 2027 -e 2027" bash scripts/pwhl_raw.sh 01` | Runs the numbered stages you name and commits nothing |

- **Reprocess or recreate:** `-r TRUE`, the default, fetches every game of the season again. Use `-r FALSE` to resume a run that stopped.
- **A push to `main` starts the PWHL data build** through `fastRhockey_pwhl_data_trigger.yml`. Put `[skip ci]` in the message of a commit that changes no data.

## **Repository layout**

<!-- BEGIN GENERATED: layout -->

```
fastRhockey-pwhl-raw/
├── R/   # R pipeline stages and publish toolchain
│   └── scrape_pwhl_raw.R
├── logs/   # per-run logs (gitignored where large)
├── pwhl/
│   ├── json/
│   └── schedules/
├── python/   # Python pipeline stages, numbered in build order
│   ├── pwhl_raw/
│   ├── pwhl_raw_01_schedules.py
│   ├── pwhl_raw_02_games.py
│   ├── pwhl_raw_03_link_master.py
│   └── pwhl_raw_04_transactions.py
├── scripts/   # bash drivers (the daily/weekly entry points)
│   ├── daily_pwhl_scraper.sh
│   └── pwhl_raw.sh
└── tests/   # test suite
    ├── test_flat_parsers.py
    ├── test_scripts_and_workflows.py
    └── test_transactions.py
```

<!-- END GENERATED: layout -->

## **Reports & explainers**

<!-- BEGIN GENERATED: reports -->

| Report | What it is | Last updated |
|---|---|---|
| _none yet_ | — | — |

<!-- END GENERATED: reports -->

## **Automation & status**

<!-- BEGIN GENERATED: status -->

| workflow | schedule | last run |
|---|---|---|
| [![fastRhockey_pwhl_data_trigger.yml](https://github.com/sportsdataverse/fastRhockey-pwhl-raw/actions/workflows/fastRhockey_pwhl_data_trigger.yml/badge.svg)](https://github.com/sportsdataverse/fastRhockey-pwhl-raw/actions/workflows/fastRhockey_pwhl_data_trigger.yml) | on push / dispatch | 2026-07-18 |
| [![scrape_pwhl_raw.yml](https://github.com/sportsdataverse/fastRhockey-pwhl-raw/actions/workflows/scrape_pwhl_raw.yml/badge.svg)](https://github.com/sportsdataverse/fastRhockey-pwhl-raw/actions/workflows/scrape_pwhl_raw.yml) | daily 08:00 UTC in Nov-Dec; daily 08:00 UTC in Jan-Mar; daily 08:00 UTC in Apr-May | 2026-05-31 |

<!-- END GENERATED: status -->
- **Scraping workflow** runs daily during the PWHL season (Nov-May)
- On push, triggers the [fastRhockey-pwhl-data](https://github.com/sportsdataverse/fastRhockey-pwhl-data) repo to compile datasets

## **Consumers**

The packages that read what this repo produces:

- **R:** [fastRhockey](https://fastRhockey.sportsdataverse.org): docs at <https://fastRhockey.sportsdataverse.org>
- **Python:** [`sportsdataverse.pwhl`](https://github.com/sportsdataverse/sportsdataverse-py): docs at <https://py.sportsdataverse.org>

Related repositories:

- [fastRhockey-pwhl-data repository (source: HockeyTech API)](https://github.com/sportsdataverse/fastRhockey-pwhl-data)
- [fastRhockey-nhl-raw data repository (source: NHL API)](https://github.com/sportsdataverse/fastRhockey-nhl-raw)
- [fastRhockey-nhl-data repository (source: NHL API)](https://github.com/sportsdataverse/fastRhockey-nhl-data)
- [fastRhockey-data legacy repository (archived; sources: NHL Stats API + PHF)](https://github.com/sportsdataverse/fastRhockey-data)

## **Stage inventory**

Every numbered pipeline stage in `python/` (auto-listed; run subsets with the `scripts/*.sh` drivers by number or name):

- `python/pwhl_raw_01_schedules.py`
- `python/pwhl_raw_02_games.py`
- `python/pwhl_raw_03_link_master.py`
- `python/pwhl_raw_04_transactions.py`

## **Maintainer setup**

- **Python 3 with [uv](https://docs.astral.sh/uv/).** These are the checks `tests.yml` runs:

  ```sh
  uv sync --frozen --dev
  uv run pytest -q
  uv run ruff check tests
  ```

- **Secrets (names only):** `SDV_GH_TOKEN` lets the trigger workflow start the build in `fastRhockey-pwhl-data`; the built-in `GITHUB_TOKEN` commits to this repository.
- Contributions are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) has the commit and pull request rules; run the checks above instead of its R package steps.

## **The SportsDataverse**

`fastRhockey-pwhl-raw` is part of the [SportsDataverse](https://sportsdataverse.org/), a set of
open-source packages for sports data. It stores the raw PWHL data behind the tables that `fastRhockey` and the Python package load.

| Package | Sport / Scope |
|---|---|
| [**cfbfastR**](https://cfbfastR.sportsdataverse.org/) | College football |
| [**hoopR**](https://hoopR.sportsdataverse.org/) | Men's basketball (NBA and NCAA) |
| [**wehoop**](https://wehoop.sportsdataverse.org/) | Women's basketball (WNBA and NCAA) |
| [**fastRhockey**](https://fastRhockey.sportsdataverse.org/) | Hockey (NHL and PWHL) |
| [**baseballr**](https://billpetti.github.io/baseballr/) | Baseball (MLB, MiLB, NCAA) |
| [**softballR**](https://github.com/sportsdataverse/softballR) | College softball |
| [**oddsapiR**](https://oddsapiR.sportsdataverse.org/) | Sports betting odds |
| [**recruitR**](https://recruitR.sportsdataverse.org/) | College football recruiting |
| [**usfootballR**](https://usfootballR.sportsdataverse.org/) | US soccer |
| [**cfbseedR**](https://cfbseedR.sportsdataverse.org/) · [**cfb4th**](https://cfb4th.sportsdataverse.org/) | CFB playoff simulation · fourth-down decisions |
| [**cfbplotR**](https://cfbplotR.sportsdataverse.org/) · [**sdvplotR**](https://sdvplotR.sportsdataverse.org/) · [**sportyR**](https://sportyR.sportsdataverse.org/) | Logos, colors, tables · playing surfaces |
| [**sportsdataverse-R**](https://r.sportsdataverse.org/) | Umbrella R metapackage |
| [**sportsdataverse-py**](https://py.sportsdataverse.org/) · [**sportsdataverse.js**](https://js.sportsdataverse.org/) | Python and Node.js |

See the full ecosystem at [sportsdataverse.org](https://sportsdataverse.org/).

## **Follow the [SportsDataverse](https://x.com/SportsDataverse) on X and star this repo**

[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/fastRhockey-pwhl-raw.svg?color=eee&logo=github&style=for-the-badge&label=Star%20fastRhockey--pwhl--raw&maxAge=2592000)](https://github.com/sportsdataverse/fastRhockey-pwhl-raw)

## **Our Authors**

- [Ben Howell](https://x.com/BenHowell71)
  <a href="https://x.com/BenHowell71" target="blank"><img src="https://img.shields.io/twitter/follow/BenHowell71?color=blue&label=%40BenHowell71&logo=x&style=for-the-badge" alt="@BenHowell71" /></a>
  <a href="https://github.com/BenHowell71" target="blank"><img src="https://img.shields.io/github/followers/BenHowell71?color=eee&logo=Github&style=for-the-badge" alt="@BenHowell71" /></a>

- [Saiem Gilani](https://x.com/saiemgilani)
  <a href="https://x.com/saiemgilani" target="blank"><img src="https://img.shields.io/twitter/follow/saiemgilani?color=blue&label=%40saiemgilani&logo=x&style=for-the-badge" alt="@saiemgilani" /></a>
  <a href="https://github.com/saiemgilani" target="blank"><img src="https://img.shields.io/github/followers/saiemgilani?color=eee&logo=Github&style=for-the-badge" alt="@saiemgilani" /></a>

Contributor: [Alyssa Longmuir](https://x.com/alyssastweeting).

## **Code of Conduct**

This project has a [Code of Conduct](CODE_OF_CONDUCT.md). By contributing, you agree to follow it.

## **Citations**

To cite this data in publications, please use:

```bibtex
@misc{fastRhockey_pwhl_raw,
  author = {Howell, Ben and Gilani, Saiem},
  title = {fastRhockey-pwhl-raw: raw PWHL data for the SportsDataverse},
  url = {https://github.com/sportsdataverse/fastRhockey-pwhl-raw},
  year = {2026}
}
```

## **License**

The data in this repository and its releases is licensed under the [Creative Commons Attribution 4.0 International license (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/); see [LICENSE](LICENSE). You may share and adapt SportsDataverse's part of it for any purpose, including commercially, as long as you give credit. Suggested credit: "Data: SportsDataverse (sportsdataverse.org), CC BY 4.0."

The license covers SportsDataverse's rights in the data: how it was collected, cleaned, joined and modeled. It doesn't grant rights a source holds itself, such as league or team names and logos or a provider's own terms, and it doesn't cover betting lines or odds that appear in the data.

How this applies to private research, commercial use and upstream providers' terms: see [DATA-USE.md](https://github.com/sportsdataverse/sportsdataverse-data/blob/main/DATA-USE.md).
