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
  prep/download_months.py   ← step 1 (network-bound)
        │
        ▼
  data/raw/lichess_db_standard_rated_2017-*.pgn.zst
        │
        ▼
  prep/build_dataset.py     ← step 2 (CPU-bound)
        │
        ▼
  data/out/{players,openings,games,moves}.parquet
        │
        ▼
  Snowflake stage + COPY INTO  →  RAW schema   ← where students start
```

Download and parse are **separate scripts on purpose**. The fetch is ~38 GB and
network-bound; the parse is CPU-bound and takes hours. Splitting them means a dropped
connection can't kill a parse that's hours in, and the download can run unattended well
ahead of the parse.

## What the script does

`build_dataset.py` makes a **single forward pass**, month by month in order, and for
each game decides — from the header alone — whether to keep it.

1. **Slice into games.** The compressed dump is streamed and split into per-game text
   blocks (constant memory; the file is never fully decompressed to disk or RAM).
2. **Header peek.** A regex pulls just the two usernames. No movetext is parsed yet.
3. **Record first appearance.** The first time a username is seen, its
   `first_game_month` is set to the current month, and it may be added to that month's
   new-player panel. This happens for *every* game, so the metadata is accurate even for
   players we mostly discard.
4. **Keep decision.** Keep the game if **either** player is in the cohort
   (`is_cohort`). This is what guarantees cohort players get their *complete* history
   (every game → rating continuity → SCD2 works downstream).
5. **Discard → next game.** If neither player is in the cohort (~99% of games), the
   block is dropped without ever parsing the moves. This is the whole performance trick.
6. **Keep → full replay.** For the ~1% we keep, `python-chess` replays the game to
   derive per-ply facts: piece moved, captures + captured piece, checks/mate, castling,
   en passant, promotion, `[%clk]` clock seconds, and a running white-POV material
   balance. These become `moves`; one summary row becomes `games`.

Players and openings accumulate in memory as dedup tables and are written at the end.

### Why the cohort sampling (the short version)

A full year of 2017 is hundreds of GB. We keep a random **player cohort** plus a small
monthly **new-player panel**, targeting ~3–10 GB of output. Membership is a deterministic
hash of the username, so it's consistent across all 12 months with no pre-scan. Keeping
a game when *either* side is in the cohort means cohort players are fully observed, while
their opponents come along only partially — flagged `is_cohort = FALSE`. Both tiers, and
the honest caveats, are documented in `docs/01`.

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

Files land in `data/raw/`. The downloader is **resumable** (the server supports HTTP
range requests, so an interrupted 4 GB transfer picks up where it stopped) and every
completed file is **verified against Lichess's published `sha256sums.txt`** before being
moved into place. A file sitting at its final path has been checksum-verified; anything
still named `.part` has not. Re-run the same command to resume or repair — a partial that
fails verification is discarded so the next run starts clean.

Actual 2017 sizes, if you're budgeting disk (compressed):

| Months | Each | Year total |
|--------|------|------------|
| Jan–Mar | 1.7–2.0 GB | **38.5 GB** |
| Apr–Sep | 3.2–3.6 GB | |
| Oct–Dec | 3.9–4.6 GB | |

### Step 1 — one month, measure

Always start with a single month to get real numbers on your machine:

```bash
uv run python prep/build_dataset.py \
    --months 2017-01 \
    --cohort-fraction 0.005 --panel-fraction 0.002 \
    --output-dir data/out
```

Watch the `scanned` / `kept` progress. When it finishes, note the `kept` count and the
size of `data/out`. Multiply by ~12 to project the full-year size.

### Step 2 — tune, then run all 12

Adjust `--cohort-fraction` up or down to hit the 3–10 GB target (`kept ≈ 2 ×
cohort-fraction × total games`), then run the whole year:

```bash
uv run python prep/build_dataset.py \
    --months 2017-01 2017-02 2017-03 2017-04 2017-05 2017-06 \
            2017-07 2017-08 2017-09 2017-10 2017-11 2017-12 \
    --cohort-fraction <tuned> --panel-fraction 0.002 \
    --output-dir data/out
```

This is a multi-hour CPU-bound job. Run it in the background / overnight, with the
downloads already complete.

### Key flags

| Flag | Meaning |
|------|---------|
| `--input-dir` | where `.pgn.zst` files live (default `data/raw`) |
| `--output-dir` | where the four `.parquet` tables are written (default `data/out`) |
| `--months` | months to process, **in chronological order** |
| `--cohort-fraction` | fraction of players in the bulk cohort — the main size dial |
| `--panel-fraction` | fraction of each month's *new* players added to the panel (0 = off) |
| `--max-games` | stop after N games per month — for quick test runs |

The reader also accepts a plain `.pgn` (not just `.pgn.zst`), which is how the pipeline
was validated against a sample month locally.

## Practical notes

- **Download size:** the full 2017 year is 38.5 GB compressed — 1.7 GB in February rising
  to 4.6 GB in December. That fits on disk comfortably, so keep the raw files rather than
  deleting each after use: the parse is the step most likely to need a re-run, and
  re-downloading 38 GB to fix a parsing bug costs more than storing it.
- **Memory:** the `seen` set holds every username encountered in the year (a few million)
  plus the kept-players table — expect a few hundred MB. Move rows are streamed to
  Parquet in batches, so they don't accumulate.
- **Large zstd window:** Lichess dumps use a big compression window; the script sets the
  decompressor's `max_window_size` accordingly (otherwise decompression errors out).
- **Output format:** Parquet (zstd-compressed). Load into Snowflake via a stage +
  `COPY INTO`. Parquet is far smaller and faster to load than CSV at this scale.
- **2017 speed categories:** include `Rapid` and `UltraBullet` in addition to
  `Bullet`/`Blitz`/`Classical`/`Correspondence` — worth remembering when the dbt
  `accepted_values` test on `speed_category` gets written.
