# 03 — Learning Goals (weekly path)

> **Skeleton — to be filled in.** This is the student-facing curriculum. It covers
> **Snowflake + dbt only**; nothing about how the source data was produced. Each week
> pairs a concept with the model students build and the dbt feature it exercises,
> following Palmer's "demo it, then a small task on the same connection" pattern.

## Format for each week (template)

- **Concept:** the analytics-engineering idea.
- **Demo:** what the instructor builds live.
- **Your task:** the small parallel exercise students do on the same `profiles.yml` /
  Snowflake connection.
- **dbt feature:** what's being practiced.
- **Definition of done:** the test(s) that must pass.

---

## Weeks (draft outline)

| Week | Concept | Builds | dbt feature | Status |
|------|---------|--------|-------------|--------|
| 1 | Connecting & the dbt project | `profiles.yml`, first `dbt run` | project structure, `profiles.yml`, Snowflake target | TODO |
| 2 | Sources vs. refs | `sources.yml` over the RAW tables | `source()`, source freshness, the DAG | TODO |
| 3 | Staging models | `stg_*` views | `ref()`, materializations, casting/parsing | TODO |
| 4 | Testing | schema tests on staging | `unique`, `not_null`, `accepted_values` | TODO |
| 5 | Dimensions | `dim_players`, `dim_openings` | `SELECT DISTINCT`, surrogate keys, hierarchies | TODO |
| 6 | The date dimension | `dim_date` | generated dimension, calendar attributes | TODO |
| 7 | Fact tables & role-playing dims | `fct_games` | grain, foreign keys, joining a dim twice | TODO |
| 8 | Custom logic | `result` → score macro | Jinja, macros, `relationships` tests | TODO |
| 9 | Move-grain facts & window functions | `fct_moves`, `mart_material_swings` | `LAG`/`OVER`, grain mismatch | TODO |
| 10 | Marts | `mart_opening_win_rates`, `mart_player_performance` | aggregation, bucketing, range tests | TODO |
| 11 | Docs & lineage | `dbt docs generate` | docs blocks, exposures, the lineage graph | TODO |
| 12 | (Optional) Streamlit capstone | dashboard on the marts | querying the mart layer | TODO |

---

## To decide when filling this in

- Total number of weeks / session length.
- Which optional marts (doc 02) become graded tasks vs. demos.
- Whether the SCD Type 2 rating-history module is in scope.
- Whether Streamlit is a capstone or dropped.
