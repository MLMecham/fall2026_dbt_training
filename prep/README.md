# Prep — turning Lichess PGN into the RAW tables

This is the **instructor-side** step. It runs once (per rebuild) to turn raw Lichess
PGN dumps into the four tables students find in Snowflake's `RAW` schema. Students never
run any of this — see [`../docs/01_what_we_start_with.md`](../docs/01_what_we_start_with.md)
for the exact schema this produces, and [`../README.md`](../README.md) for the big
picture.

```
  database.lichess.org
        │
        ▼
  prep/download_months.py   ← step 0  (network-bound, ~38 GB)
        │
        ▼
  data/raw/lichess_db_standard_rated_2017-*.pgn.zst
        │
        ▼
  prep/census.py            ← step 1  (scan all 148M games, replay none)  ~12 min
        │                              data/census/player_index.parquet
        ▼
  prep/build_dataset.py     ← step 2  (replay the kept games, 12 processes)  ~3 h
        │                              data/out/moves/, data/work/games_*
        ▼
  prep/finalize.py          ← step 3  (players + openings, finish games)   ~5 min
        │
        ▼
  data/out/{players,openings}.parquet + games/ + moves/
        │
        ▼
  Snowflake stage + COPY INTO  →  RAW schema   ← where students start
```

Download and parse are **separate scripts on purpose**. The fetch is ~38 GB and
network-bound; the parse is CPU-bound and takes hours. Splitting them means a dropped
connection can't kill a parse that's hours in, and the fetch can run unattended well
ahead of it.

## What it costs, measured on this data

| | Rate | Whole year |
|---|---|---|
| Slice + header-filter a game | 14 µs (69,400 games/s) | ~36 min |
| Replay one **kept** game | 5.2–7 ms | dominates everything |

Replay is ~99% of the runtime, and it is irreducible: a streaming `chess.pgn` Visitor
instead of the game-tree walk benchmarks at **1.05x**, verified row-identical over 12,000
games. So the only lever is parallelism, which is why the year is split across one process
per month.

Output is **337 B of Parquet per kept game** before the clock cutover and **428 B** after.
`moves` is 90% of the bytes and 67.5 rows per game.

## Why there are three steps

`build_dataset.py` runs one process per month, and a month process only ever reasons about
the single game in front of it. Two columns can't be produced that way:

- **`players.first_game_month`** must be right for every player, including the ~94% who
  are only in the data because they faced a cohort member. Their first game is usually one
  we *discard*, so it is observable only by scanning everything.
- **`player_id`** must be globally unique, and twelve processes each numbering from 1 would
  collide.

`census.py` resolves both up front — it reads every byte but never builds a chess board, so
it costs about 1/13th of the parse. `finalize.py` handles the one thing left that needs
agreement between months: `opening_id`.

Both id assignments are **append-only**. Re-running after adding a month preserves every id
already handed out, so ids already loaded into Snowflake can never shift.

## How the sampling works

`census.py` reports what any `--cohort-fraction` would cost before you spend the time. The
rule is: **keep a game if either player is in the cohort.** Membership is a stable hash of
the username, identical in every month with no coordination.

That guarantees cohort players have a **complete** 2017 history (every game → rating
continuity → SCD2 works downstream) and unavoidably pulls in **opponents** observed only
partially, flagged `is_cohort = FALSE`. At `--cohort-fraction 0.03`:

| | |
|---|---|
| Games in the window | 148,112,162 |
| Kept | 8,806,641 (5.95%) |
| `moves` rows | 594,246,076 |
| Players | 454,586, of which 26,893 are cohort (5.92%) |
| Openings | 3,272 pairs over 494 ECO codes |
| New cohort players per month | 1,434–2,434 (Feb–Dec) |
| Output | 3.45 GB in 39 files |

There is no new-player panel. At 0.03 the bulk cohort alone yields well over a thousand
newcomers a month, and a panel would make `is_cohort = TRUE` a stratified sample that
over-weights them — a bias students can't see or correct.

Because membership is a hash *threshold*, the sample is **nested** in the fraction: raising
it only ever adds players. `--cohort-min` runs the delta, so going from 0.03 to 0.09 later
does not redo work already on disk.

## The 2017 window

The window is 2017 exactly, and both passes enforce it identically — `first_game_month`
only equals `MIN(played_at)` if they agree.

Every monthly dump opens with games that *started* on the last day of the previous month
and finished after midnight UTC. So the January file carries **10,907 games dated
2016-12-31** (dropped, along with 93 players who appear nowhere else), and the December
file is missing the tail of 2017-12-31 — those games landed in the 2018-01 dump we don't
have, leaving that one day about 5% short.

## Running it

Dependencies are managed with **uv** (`chess`, `zstandard`, `pyarrow`):

```bash
uv sync                      # install into .venv from pyproject/uv.lock
```

### Step 0 — download the months

```bash
uv run python prep/download_months.py --months 2017-01     # one month
uv run python prep/download_months.py                      # all of 2017 (~38 GB)
uv run python prep/download_months.py --check              # verify what's on disk
```

Files land in `data/raw/`. The downloader is **resumable** (the server supports HTTP range
requests, so an interrupted 4 GB transfer picks up where it stopped) and every completed
file is **verified against Lichess's published `sha256sums.txt`** before being moved into
place. A file sitting at its final path has been checksum-verified; anything still named
`.part` has not.

Actual 2017 sizes, if you're budgeting disk (compressed):

| Months | Each | Year total |
|--------|------|------------|
| Jan–Mar | 1.7–2.0 GB | **38.5 GB** |
| Apr–Sep | 3.2–3.6 GB | |
| Oct–Dec | 3.9–4.6 GB | |

### Step 1 — census

```bash
uv run python prep/census.py                    # all 12 months, 12 processes
uv run python prep/census.py --report-only      # re-size without re-scanning
```

Prints per-month game and player counts, then a table of what each candidate
`--cohort-fraction` would produce. Use it to pick the fraction before step 2.

### Step 2 — parse

```bash
uv run python prep/build_dataset.py --cohort-fraction 0.03
uv run python prep/build_dataset.py --months 2017-07 --jobs 1        # one month
uv run python prep/build_dataset.py --cohort-min 0.03 --cohort-fraction 0.09
```

Each month is independent, so a month that fails can be re-run alone and its `player_id`s
still line up. `moves` parts are written straight to `data/out/moves/`; `games` lands in
`data/work/` carrying `eco_code` and `opening_name` as text until step 3.

### Step 3 — finalize

```bash
uv run python prep/finalize.py
```

Assigns `opening_id`, writes `players.parquet` and `openings.parquet`, and rewrites `games`
into `data/out/games/`. Ends with three checks:

- total `moves` rows against `SUM(games.ply_count)`
- `clock_seconds` NULL count against the plies of games that started before the
  `2017-03-28 04:57:47` clock cutover, plus every correspondence game
- `first_game_month` against each player's earliest delivered game — exact for cohort
  players, and it reports how many opponents have a `first_game_month` earlier than
  anything we delivered, which is the partially-observed trap quantified

### Key flags

| Flag | Meaning |
|------|---------|
| `--input-dir` | where `.pgn.zst` files live (default `data/raw`) |
| `--census-dir` | where step 1's output lives (default `data/census`) |
| `--work-dir` | staging for `games` between steps 2 and 3 (default `data/work`) |
| `--out-dir` | the four final tables (default `data/out`) |
| `--months` | months to process; any subset, any order |
| `--cohort-fraction` | fraction of players whose complete history we keep — the size dial |
| `--cohort-min` | floor for a top-up run; skips games an earlier fraction already wrote |
| `--jobs` | months processed concurrently |
| `--moves-rows-per-file` | rows per `moves` part (default 30M ≈ 175 MB) |
| `--max-games` | stop after N games per month — dev runs only; it truncates histories, so `first_game_month` will not match |

The reader also accepts a plain `.pgn`, not just `.pgn.zst`.

## Practical notes

- **Keep the raw files.** The parse is the step most likely to need a re-run, and
  re-downloading 38 GB to fix a parsing bug costs far more than storing it.
- **File sizes are chosen for Snowflake.** `moves` rolls at 30M rows (~175 MB), inside the
  100–250 MB range where `COPY INTO` parallelizes well. One 3.3 GB `moves.parquet` would
  load through a single thread.
- **Memory:** each month process holds the player index (~130 MB) plus its write buffers,
  so budget ~500 MB per job. The census needs ~250 MB per job.
- **Large zstd window:** Lichess dumps use a big compression window; the reader sets
  `max_window_size` accordingly, or decompression errors out.
- **2017 speed categories are six values, and the vocabulary changes mid-year.**
  `UltraBullet` (from 2017-04-01), `Bullet`, `Blitz`, `Classical`, `Standard` (from
  2017-11-01), `Correspondence`. On 2017-11-01 Lichess split `Classical` by estimated
  duration at 1500 s; the shorter side became `Standard`. There is **no `Rapid`** in 2017.
  A year-long `GROUP BY speed_category` will show Classical dropping 93% in November, which
  is a rename, not behaviour.
- **`Termination` is coarse.** `Normal` is two thirds of all games and covers checkmate
  (26%), resignation (37%) and draws (3%) alike. Splitting mate from resignation requires
  the last ply's `is_checkmate` from `moves`.
