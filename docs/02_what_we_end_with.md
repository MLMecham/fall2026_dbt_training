# 02 — What We End With (the finished warehouse)

This is the "answer key": what a completed student project looks like, built entirely in
dbt on top of the four `RAW` tables from
[`01_what_we_start_with.md`](01_what_we_start_with.md). It's also what the instructor
demo shows before students do their own version.

Everything here is built from the four raw tables. The 2017 data includes per-move
**clocks from April onward** (so time analysis is in scope, for nine of the twelve months)
but **no engine evals** (so no automated blunder/centipawn analysis) — see doc 01.

## Working with the sampled data (applies to every player-level model)

The RAW `players` table carries two pieces of **sampling metadata** (doc 01):

- **`is_cohort`** — `TRUE` only for players whose *entire* 2017 history we kept. Any
  model that computes a per-player longitudinal stat (win rate, rating trajectory,
  retention) **must filter `is_cohort = TRUE`**, or partially-observed opponents pollute
  the numbers (the "3 games, 100% win rate" trap). Models that only aggregate *games*
  (opening win rates, activity by hour) use everyone.
- **`first_game_month`** — the month we first tracked a player. Students can also derive
  it themselves as `MIN(played_at)` per cohort player; it's honest for all players but
  **window-censored** at `2017-01` (a January value means "already active at window
  start," not "new to Lichess").

These two ideas — filter the cohort, mind the censored edge — recur throughout the
marts and are called out where they bite.

A third boundary, **stated openly rather than left as a trap**, is the clock window:
`clock_seconds` is NULL for every game before **2017-04-01** (doc 01). Any model touching
clocks filters to `played_at >= '2017-04-01'`. This affects exactly two things —
`fct_moves.time_spent` and `mart_time_management` — and nothing else in the DAG.

## Layers

```
  RAW (given)
   players   openings   games   moves
      │         │          │       │
      ▼         ▼          ▼       ▼
  STAGING  (views, 1:1 with sources — cast, rename, light parse)
   stg_players  stg_openings  stg_games  stg_moves
      │              │            │           │
      ├──────────────┴─────┐      │           │
      ▼                    ▼      ▼           ▼
  DIMS + FACTS (the star schema)
   dim_players  dim_openings  dim_date/dim_time     fct_games   fct_moves
        └──────── role-playing (white & black) ────────┘  │        │
                                                           ▼        ▼
  MARTS (aggregated, dashboard-facing)
   mart_opening_win_rates   mart_player_performance   mart_material_swings
   mart_activity_by_time    mart_time_management
      │
      ▼
  (optional) Streamlit
```

Every model below `RAW` uses `ref()`. Only the four `stg_` models use `source()`. That
single rule is what lets dbt derive the whole lineage graph automatically.

## Staging (`stg_`)

One model per raw table, materialized as **views**, doing light work only:

- `stg_games` — cast types; split `time_control` `600+8` → `initial_seconds`,
  `increment_seconds`; parse signed rating diffs; keep `game_id` as the key.
- `stg_moves` — cast types and booleans; cast `clock_seconds`; preserve `ply_number`
  ordering.
- `stg_players` — rename/cast; pass through `is_cohort` and `first_game_month`.
- `stg_openings` — rename/cast; derive `opening_family` from `opening_name`.

**Tests here:** `unique`/`not_null` on `game_id`, `player_id`; `accepted_values` on
`result`, `speed_category`, `termination`.

## Dimensions

| Model | Grain | Notes / lesson |
|-------|-------|----------------|
| `dim_players` | one row per player | carries `is_cohort` + derived attributes (total games, W/D/L, win %, first/last seen, avg opponent Elo). **Built, not copied** from `stg_players` + facts. Per-player stats are computed over the cohort. |
| `dim_openings` | one row per opening | adds the `opening_family` hierarchy for roll-ups. Handles the non-unique ECO wrinkle. |
| `dim_date` | one row per calendar date | `date_key`, `day_of_week`, `is_weekend`, `month`, `quarter`, etc. Students **generate** this — it isn't in RAW. |
| `dim_time` *(optional)* | one row per hour-of-day | companion to `dim_date` for time-of-day analysis. |

**Role-playing dimension:** `dim_players` is joined to `fct_games` **twice** — once as
white, once as black. Core lesson.

**Stretch — SCD Type 2 (`dim_player_rating_history`):** every game carries a player's
Elo *at that moment* (and `rating + rating_diff` = their rating *after*), so a
slowly-changing rating history can be reconstructed from the games stream, one
`effective_from`/`effective_to` row per rating version. Two real subtleties make it a
strong module: it must be partitioned **per `speed_category`** (bullet/blitz/classical
are separate Elo pools), and it only works cleanly for **`is_cohort = TRUE`** players
(complete histories). Enables as-of joins: "what was this player's blitz rating on
date D?"

## Facts

| Model | Grain | Keys | Measures |
|-------|-------|------|----------|
| `fct_games` | one game | `game_id`, `white_player_id`, `black_player_id`, `opening_id`, `date_key` | `white_elo`, `black_elo`, `rating_diff`, `ply_count`, `white_score` (1/0.5/0), derived `winner_player_id`, `is_draw` |
| `fct_moves` | one ply | `game_id`, `ply_number`, `player_id` | `piece_moved`, `is_capture`, `is_check`, `clock_seconds`, `material_balance_after`, and window-derived `material_swing`, `time_spent` |

`fct_games` degenerate dimensions: `time_control`, `speed_category`, `termination` ride
along as columns. `winner_player_id` / `white_score` are **derived** from the raw
`result` string — a good custom-macro / `CASE WHEN` exercise.

`fct_moves` window derivations: `time_spent = LAG(clock_seconds) - clock_seconds +
increment_seconds` (remember to add the increment back!) partitioned by
`(game_id, color)` ordered by `ply_number`; `material_swing` from `LAG(material_balance
_after)`. These two columns are where window functions earn their keep. `time_spent` is
NULL for pre-April games — `material_swing` is populated all year.

## Marts

Aggregated, user-facing models — the layer a dashboard queries. **Core five** below;
more in the optional list.

### Core

**`mart_opening_win_rates`** — which openings win, and for whom.
Grain: opening family × rating band. Fields: `opening_family`, `rating_band`
(`1200-1400`, …), `total_games`, `white_win_pct`, `black_win_pct`, `draw_pct`,
`avg_game_length_moves`. *All players (game-level aggregate).*
*Teaches:* `SUM`/`COUNT` aggregation, `CASE WHEN` bucketing, range tests (pct ∈ [0,1]).

**`mart_player_performance`** — a player leaderboard. **Filters `is_cohort = TRUE`.**
Grain: one row per cohort player. Fields: `username`, `games_played`, `wins`, `draws`,
`losses`, `win_pct`, `avg_opponent_elo`, `net_elo_change`, `favorite_opening_family`.
*Teaches:* unwinding the role-playing dimension (a player is white in some games, black
in others), the `is_cohort` filter, aggregation. Streamlit-ready.

**`mart_material_swings`** — momentum and comebacks.
Grain: one row per game (rolled up from `fct_moves`). Fields: `game_id`,
`opening_family`, `rating_band`, `max_white_advantage`, `max_black_advantage`,
`final_result`, `biggest_swing`, `came_back_from_losing` (bool).
*Teaches:* window functions (`LAG`/`MIN`/`MAX OVER (PARTITION BY game_id ORDER BY
ply)`), joining a move-grain fact back to a game-grain fact (grain mismatch).

**`mart_time_management`** — where the clock bites.
Grain: speed_category × move-number bucket (early 1–10, mid 11–30, late 30+). Fields:
`speed_category`, `move_bucket`, `avg_time_spent_per_move`, `pct_moves_under_5s`
(time-scramble rate), `total_moves`. *Uses `fct_moves.time_spent` (from clocks).*
**Filters `played_at >= '2017-04-01'`** — the only mart with a date floor, because clocks
don't exist before then. The filter is written explicitly and explained, not discovered by
getting a wrong number.
*Teaches:* the `LAG`-on-clock derivation, joining `fct_moves` back to `fct_games` for
`speed_category`, multi-level aggregation, and scoping a model to a column's coverage
window.

**`mart_activity_by_time`** — when people play and how they do.
Grain: hour-of-day × day-of-week. Fields: `day_of_week`, `hour_of_day`, `total_games`,
`decisive_pct`, `avg_rating`. *All players (game-level aggregate).*
*Teaches:* using the calendar/time dimension, `is_weekend` roll-ups.

### Optional / stretch

- **`mart_acquisition_cohorts`** — join-month cohort analysis on `first_game_month`
  (Feb–Dec cohorts; January is window-censored — say so). Grain: cohort month × months-
  since-join. Fields: `cohort_month`, `months_since_first_game`, `active_players`,
  `retention_pct`, `avg_rating`. **Filters `is_cohort = TRUE`.** *Teaches:* deriving
  `first_game_month`, retention/rating-development cohorts, honest handling of the
  censored edge. Pairs with the new-player panel in the source data.
- **`mart_player_rating_trajectory`** — running Elo per cohort player across 2017 via
  window functions (per `speed_category`); pairs with the SCD module.
- **`mart_white_advantage`** — first-move edge overall, by opening, by rating band.
- **`mart_time_control_summary`** — bullet vs. blitz vs. classical: length, decisive
  rate, popular openings.
- **`mart_capture_dynamics`** — which pieces get traded most, capture-heavy openings,
  first-capture move number.
- **`mart_checkmate_patterns`** — mate vs. resign vs. timeout, mating piece, mate
  move-number distribution.

## Tests, by layer

- **Staging:** `unique` + `not_null` keys; `accepted_values` on enums (`result`,
  `speed_category`, `termination`).
- **Dims/facts:** `relationships` (every `white_player_id`/`black_player_id` in
  `fct_games` exists in `dim_players`; every `game_id` in `fct_moves` exists in
  `fct_games`); `not_null` on surrogate keys.
- **Marts:** custom range tests (win/retention pct ∈ [0,1]); row-count / grain sanity;
  a guard that player-level marts contain **only** `is_cohort = TRUE` rows; a guard that
  `mart_time_management` contains no rows dated before `2017-04-01`.
- **Singular test — the clock window:** assert `clock_seconds IS NULL` **if and only if**
  `played_at < '2017-04-01'`. Written as a query that should return zero rows, it fails on
  either a stray pre-April clock or an unexpected post-April null. This is a good first
  singular (bespoke SQL) test: the condition can't be expressed with a generic schema test,
  and it makes a documented coverage boundary machine-checked rather than tribal knowledge.
- **Custom macro:** `result` (`1-0`/`0-1`/`1/2-1/2`) → numeric score, reused across
  `fct_games` and the marts.

## Optional payoff: Streamlit

A read-only app on the marts: an opening win-rate explorer, a player leaderboard from
`mart_player_performance`, a material-balance **and** clock line chart for a selected
game from `fct_moves`, and a join-month retention curve from `mart_acquisition_cohorts`.
Proves the mart layer did its job — a simple app queries it without re-deriving a single
join.
