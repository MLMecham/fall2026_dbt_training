# Chess Analytics Engineering — a dbt Training Project

A hands-on curriculum for learning **analytics engineering with dbt on Snowflake**,
built on real [Lichess](https://database.lichess.org/) chess data.

Students connect to Snowflake, are handed a lightly normalized source schema, and build a
complete warehouse the way it's done in industry: **staging → dimensions → facts →
marts**, with tests and documentation at every layer. The dataset is chess, but the
skills are the point — sources vs. refs, grain, conformed and role-playing dimensions,
window functions, testing, and a data mart a dashboard can actually query.

## Two halves of this repo

This repo contains **both** the instructor-side data prep and the student-facing
curriculum. They are deliberately separate.

```
  Lichess PGN, all 12 months of 2017 (38.5 GB compressed, 148M games)
          │
          │   ── INSTRUCTOR SIDE (students never see this) ──
          ▼
  [ prep/: Python + python-chess + pyarrow ]
    census -> parse & replay -> finalize
          │
          ▼
  Parquet (~3.5 GB)  ──►  Snowflake  RAW schema   ◄── students START HERE
          │
          │   ── STUDENT SIDE (the curriculum) ──
          ▼
  [ dbt ]  staging  ──►  dims + facts  ──►  marts
          │
          ▼
  (optional) Streamlit dashboard on the marts
```

**Students only ever touch Snowflake and dbt.** Everything upstream of the `RAW`
schema — the PGN, the sampling, the board replay — is instructor tooling run once to
produce the source tables. The curriculum docs contain no Python and no PGN parsing.

## Tech

| Side | Tools |
|------|-------|
| Student curriculum | Snowflake, dbt, (optional) Streamlit |
| Instructor prep (this repo) | Python, `python-chess`, `pyarrow`, `zstandard`, uv |

## Dataset

Lichess standard **rated** games, **all 12 months of 2017** — 148,112,162 games by
895,071 players. The full year is 38.5 GB compressed, so the prep keeps a **3% player
cohort** and delivers roughly **3.5 GB** across four tables:

| Table | Rows |
|-------|------|
| `players` | 454,586 (26,893 with complete histories) |
| `openings` | 3,272 |
| `games` | 8,806,641 |
| `moves` | 594,246,076 (one row per half-move) |

The sampling rule — keep a game if *either* player is in the cohort — is what gives cohort
players complete 2017 histories, and it deliberately leaves everyone else partially
observed. That distinction, plus the fact that per-move **clocks only exist from
2017-03-28**, shapes several models and is documented rather than hidden. See `docs/01`.

## Docs

| File | What it is |
|------|-----------|
| [`docs/01_what_we_start_with.md`](docs/01_what_we_start_with.md) | The RAW Snowflake schema students are handed — the contract for the prep scripts |
| [`docs/02_what_we_end_with.md`](docs/02_what_we_end_with.md) | The finished warehouse: dims, facts, marts, the DAG, and where each test lives |
| [`docs/03_learning_goals.md`](docs/03_learning_goals.md) | Week-by-week learning path (skeleton, filled in later) |
| [`prep/README.md`](prep/README.md) | How the three prep steps work, what they cost, and how to run them |
