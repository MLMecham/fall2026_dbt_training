# Prep — turning Lichess PGN into the RAW tables

This is the **instructor-side** step. It runs once (per rebuild) to turn raw Lichess
PGN dumps into the four tables students find in Snowflake's `RAW` schema. Students never
run any of this — see [`../docs/01_what_we_start_with.md`](../docs/01_what_we_start_with.md)
for the exact schema this produces, and [`../README.md`](../README.md) for the big
picture.

```
  Lichess monthly PGN dumps (.pgn.zst, 2017)
        │
        ▼
  prep/build_dataset.py     ← this step
        │
        ▼
  data/out/{players,openings,games,moves}.parquet
        │
        ▼
  Snowflake stage + COPY INTO  →  RAW schema   ← where students start
```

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

### Step 1 — one month, measure

Always start with a single month to get real numbers on your machine and connection:

```bash
uv run python prep/build_dataset.py --download \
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
uv run python prep/build_dataset.py --download \
    --months 2017-01 2017-02 2017-03 2017-04 2017-05 2017-06 \
            2017-07 2017-08 2017-09 2017-10 2017-11 2017-12 \
    --cohort-fraction <tuned> --panel-fraction 0.002 \
    --output-dir data/out
```

This is a multi-hour job (download-bound once the header-first filter is in). Run it in
the background / overnight.

### Key flags

| Flag | Meaning |
|------|---------|
| `--download` | fetch each month from database.lichess.org if not already present |
| `--input-dir` | where `.pgn.zst` files live (default `data/raw_pgn`) |
| `--output-dir` | where the four `.parquet` tables are written (default `data/out`) |
| `--months` | months to process, **in chronological order** |
| `--cohort-fraction` | fraction of players in the bulk cohort — the main size dial |
| `--panel-fraction` | fraction of each month's *new* players added to the panel (0 = off) |
| `--max-games` | stop after N games per month — for quick test runs |

The reader also accepts a plain `.pgn` (not just `.pgn.zst`), which is how the pipeline
was validated against a sample month locally.

## Practical notes

- **Download size:** 2017 months are ~15–30 GB compressed each. Process sequentially and
  the raw files can be deleted after each month; you don't need all 12 on disk at once.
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
