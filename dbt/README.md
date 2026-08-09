# dbt — the warehouse, built locally on DuckDB

This is the **instructor-side** dbt project: the "answer key" from
[`../docs/02_what_we_end_with.md`](../docs/02_what_we_end_with.md), running against the
Parquet in `../data/out/` with no warehouse. Students get a separate skeleton repo
pointing at Snowflake; this one exists to prove the data supports the curriculum and to
demo it.

Same CLI either way: **dbt Fusion** with the DuckDB adapter (Beta, CLI-only). The driver
downloads itself on first use, so there is nothing to install beyond `dbt`.

## Running it

```bash
cd dbt
dbt run-operation create_raw_views    # stand up the RAW schema over the Parquet
dbt build                             # models, seeds, tests
dbt docs generate && dbt docs serve   # the lineage graph
```

Current timings on 20 logical cores: `create_raw_views` under a second, `dbt build`
**28.8s** for 4 models, 28 tests and 1 seed. The heavy items are the `accepted_values`
tests on `moves` (8–27s each, 594M rows) and `assert_clock_window` at 23s.

## The one difference from Snowflake

`create_raw_views` replaces the stage + `COPY INTO` step. It creates `raw.players`,
`raw.openings`, `raw.games` and `raw.moves` as **views over Parquet** — nothing is copied,
which is why it is instant and why `chess.duckdb` stays small. On Snowflake those four are
real tables. `sources.yml` and every model above it are identical either way.

## What's here

| | |
|---|---|
| `models/staging/` | `stg_players`, `stg_openings`, `stg_games`, `stg_moves` as views, plus 28 tests |
| `macros/result_to_score.sql` | `result` → numeric score; `*` scores NULL |
| `macros/create_raw_views.sql` | the local RAW setup |
| `seeds/dim_pieces.csv` | symbol → name → point value, chosen rather than inherited |
| `tests/assert_clock_window.sql` | the exact clock-coverage if-and-only-if |

`stg_games` does the real staging work: splits `600+8`, derives `game_url`, applies
`result_to_score`, and **conforms `speed_category`** — folding the post-November `Standard`
back onto `Classical` while keeping the original as `speed_category_raw`. Both are tested
with their own `accepted_values` list, so the vocabulary break is machine-checked.

Not built yet: `dim_players`, `dim_openings`, `dim_date`, `fct_games`, `fct_moves`, and the
marts.

## Two things that will bite

**Fusion wants generic-test parameters under `arguments:`.** Most dbt tutorials still show
them at the top level, which Fusion rejects outright rather than warning about:

```yaml
- accepted_values:
    arguments:            # <- required
      values: [white, black]
    config:               # <- stays a sibling
      where: "..."
```

**`fct_moves` is the model to plan for.** A `LAG` partitioned by `(game_id, color)` over
594M rows needs an out-of-core sort; `profiles.yml` sets `memory_limit` and a
`temp_directory` for it. Everything else here is seconds. Polars does the same derivation
over one month in 18s, so it is tractable — just not free.

## The clock constant

`clocks_start` in `dbt_project.yml` is the single definition of `2017-03-28 04:57:47`, the
instant Lichess switched `[%clk]` on. Anything touching `clock_seconds` reads it from
there. See `../docs/01_what_we_start_with.md`.
