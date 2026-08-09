# playground — poking at the delivered data with Polars

Scratch space for exploring `data/out/` before any of it goes near a warehouse. Nothing
here is part of the curriculum or the prep pipeline; it exists to answer "does this data
actually support the models `docs/02` promises?" without waiting on Snowflake.

```bash
uv run python playground/eda.py                        # list the sections
uv run python playground/eda.py overview players
uv run python playground/eda.py clocks --months 2017-07
uv run python playground/eda.py material --all-months   # all 594M rows
```

| Section | What it shows | Reads `moves` |
|---------|---------------|:---:|
| `overview` | row counts, null profile, games and plies per month | |
| `players` | the two population tiers and the partial-history trap | |
| `speed` | the November `Classical` → `Standard` rename, raw and conformed | |
| `openings` | ECO non-uniqueness; white win rate by family | |
| `endings` | checkmate vs resignation vs clock | ✓ |
| `clocks` | coverage by month; seconds spent per move by phase | ✓ |
| `material` | biggest swings per game and the comeback rate | ✓ |

Sections that only touch `games` (8.8 M rows) run over the whole year in seconds. Sections
that touch `moves` (594 M rows) default to one month; `--months` widens them and
`--all-months` runs the lot. One month of the clock derivation — join, sort, `LAG` over
48.7 M rows — takes about 18 seconds.

## `dataset.py`

Import it for lazy frames and the derivations that are easy to get wrong:

```python
import polars as pl
from dataset import scan_games, scan_moves, has_clocks, with_time_spent

games = has_clocks(scan_games("2017-07"))
moves = with_time_spent(scan_moves("2017-07"), games)
```

- `scan_players`, `scan_openings`, `scan_games(months)`, `scan_moves(months)` — all lazy.
- `with_time_control` splits `600+8`; `with_speed_conformed` folds `Standard` back onto
  `Classical`; `with_score` derives white's score and the winner; `with_time_spent` does
  the `LAG`-minus-clock-plus-increment derivation; `with_opening_family` splits on `:`.
- `has_clocks` filters to games whose moves carry clocks; `cohort_only` filters to the
  26,893 players with complete histories.
- `CLOCKS_START` is the one place the `2017-03-28 04:57:47` cutover is written down.

It is deliberately not called `chess.py`, which would shadow the `python-chess` package
that `prep/` imports.

## Three things that will trip you up

**`played_at` must be microseconds, not seconds.** Parquet has no seconds time unit, so a
`pa.timestamp("s")` column gets written as `INT64`/`Timestamp(millis)` holding
second-valued integers, with the true unit only in pyarrow's own metadata. Polars 1.43
then decodes the values correctly but prunes **every row group** for any predicate on that
column — a silent empty result, no error. `prep/finalize.py` now writes `timestamp("us")`.
If you ever see a timestamp filter return zero rows, check the unit first.

**The file month is not the `played_at` month.** `moves_2017-01-*.parquet` means "from the
January dump", and each dump opens with games that started on the last day of the previous
month. So grouping `games` by `played_at` month gives different per-month totals than
counting rows per file. Both are right; they answer different questions. The year totals
reconcile exactly (594,246,076).

**`opening_family` is not just "split on the colon".** Lichess names carry variation
suffixes outside the colon — `Philidor Defense #3`, `Queen's Pawn Game #2` — so the naive
split leaves `#3` attached. Real wrinkle in the source, and a fair exercise.
