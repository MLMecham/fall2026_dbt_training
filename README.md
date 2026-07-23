# Chess Analytics Engineering — a dbt Training Project

A hands-on curriculum for learning **analytics engineering with dbt on Snowflake**,
built on real [Lichess](https://database.lichess.org/) chess data.

Students connect to Snowflake, are handed a normalized source schema, and build a
complete warehouse the way it's done in industry: **staging → dimensions → facts →
marts**, with tests and documentation at every layer. The dataset is chess, but the
skills are the point — sources vs. refs, grain, conformed and role-playing dimensions,
window functions, testing, and a data mart a dashboard can actually query.

## Two halves of this repo

This repo contains **both** the instructor-side data prep and the student-facing
curriculum. They are deliberately separate.

```
  Lichess PGN (Jan 2013, ~1GB)
          │
          │   ── INSTRUCTOR SIDE (students never see this) ──
          ▼
  [ this repo: Python + Polars + python-chess ]
    parse PGN, replay moves, normalize
          │
          ▼
  CSV / Parquet  ──►  Snowflake  RAW schema   ◄── students START HERE
          │
          │   ── STUDENT SIDE (the curriculum) ──
          ▼
  [ dbt ]  staging  ──►  dims + facts  ──►  marts
          │
          ▼
  (optional) Streamlit dashboard on the marts
```

**Students only ever touch Snowflake and dbt.** Everything upstream of the `RAW`
schema — the PGN, the parsing, Polars — is instructor tooling used once to produce the
source tables. The curriculum docs contain no Polars, no Python, no PGN parsing.

## Tech

| Side | Tools |
|------|-------|
| Student curriculum | Snowflake, dbt, (optional) Streamlit |
| Instructor prep (this repo) | Python, Polars, `python-chess` |

## Dataset

Lichess standard **rated** games, **January 2013**, trimmed to roughly **1 GB** for
convenience. One month is plenty for the curriculum; students who want more can pull
additional months from the Lichess database themselves. This vintage has **no clock or
engine-eval annotations** — the curriculum is designed around what the data actually
contains (see `docs/02`).

## Docs

| File | What it is |
|------|-----------|
| [`docs/01_what_we_start_with.md`](docs/01_what_we_start_with.md) | The RAW Snowflake schema students are handed — the source of truth for the prep script |
| [`docs/02_what_we_end_with.md`](docs/02_what_we_end_with.md) | The finished warehouse: dims, facts, marts, the DAG, and where each test lives |
| [`docs/03_learning_goals.md`](docs/03_learning_goals.md) | Week-by-week learning path (skeleton, filled in later) |
