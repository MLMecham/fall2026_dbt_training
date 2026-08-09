# 02 — What We End With (the finished warehouse)

This is the "answer key": what a completed student project looks like, built entirely in
dbt on top of the four `RAW` tables from
[`01_what_we_start_with.md`](01_what_we_start_with.md). It's also what the instructor
demo shows before students do their own version.

Everything here is built from those four tables. The 2017 data includes per-move
**clocks from 2017-03-28 onward** (so time analysis is in scope for nine of the twelve
months) but **no engine evals** (so no automated blunder/centipawn analysis) — see doc 01.

## Three boundaries that shape every model

The RAW tables carry three facts that decide how models must be written. All three are
stated openly in doc 01 rather than left as traps, because none of them is a data-quality
problem to be cleaned — they are coverage and vocabulary facts to be respected.

**1. Sampling.** `players.is_cohort` is `TRUE` for only 26,893 of ~477,600 rows (5.6%),
and it marks the only players whose *entire* 2017 history we kept. Any model computing a
per-player longitudinal stat (win rate, rating trajectory, retention) **must filter
`is_cohort = TRUE`**, or partially-observed opponents pollute the numbers — the "3 games,
100% win rate" trap, which here is the *majority* of the dimension. Models that only
aggregate *games* (opening win rates, activity by hour) use everyone.

`players.first_game_month` is honest for all players but only *derivable* for cohort
players; for opponents it predates anything we delivered. Students can reproduce it as
`MIN(played_at)` **only** under the cohort filter.

**2. The clock window.** `clock_seconds` is NULL before `2017-03-28 04:57:47` — the instant
Lichess switched the annotation on — and for every correspondence game, in every month.
Any model touching clocks scopes itself past that cutover, and the timestamp belongs in a
dbt `var` rather than pasted into each model. This affects exactly two things —
`fct_moves.time_spent` and `mart_time_management`.

**3. The speed vocabulary changes mid-year.** On 2017-11-01 Lichess split `Classical` by
estimated duration at 1500 s and renamed the shorter side `Standard`. October is 20.8%
`Classical` / 0% `Standard`; November is 1.4% / 18.9%. **Grouping by raw
`speed_category` across the year reports a 93% collapse in Classical that never happened.**
Conforming it is a staging job (below), and it also puts a real discontinuity in the SCD2
rating module.

## Layers

```
  RAW (given)
   players   openings   games   moves
      │         │          │       │
      ▼         ▼          ▼       ▼
  STAGING  (views, 1:1 with sources — cast, rename, light parse, conform)
   stg_players  stg_openings  stg_games  stg_moves
      │              │            │           │
      ├──────────────┴─────┐      │           │
      ▼                    ▼      ▼           ▼
  DIMS + FACTS (the star schema)         + dim_pieces (seed)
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
  `increment_seconds`; parse signed rating diffs; derive
  `game_url = 'https://lichess.org/' || game_id`; keep `game_id` as the key. **And conform
  `speed_category`:** map the post-November `Standard` back onto a single year-long
  vocabulary (or map old `Classical` forward — either way, document the choice and keep the
  raw value alongside as `speed_category_raw`).
- `stg_moves` — cast types and booleans; cast `clock_seconds`; preserve `ply_number`
  ordering.
- `stg_players` — rename/cast; pass through `is_cohort`, `first_game_month`, `title`.
- `stg_openings` — rename/cast; derive `opening_family` from `opening_name`.

**Tests here:** `unique`/`not_null` on `game_id`, `player_id`; `accepted_values` on
`result` (**including `*`**), `speed_category` (**six values**), `termination` (**five,
including `Unterminated`**).

> The `speed_category` conforming step is the single most realistic task in the project: an
> upstream system changed an enum partway through your history, nothing is broken, and the
> fix is a documented mapping in staging. It's worth building the naive year-long
> `GROUP BY` first so the 93% cliff shows up, then fixing it.

## Seeds

| Seed | Rows | Why it's a seed |
|------|------|-----------------|
| `dim_pieces` | 6 | symbol → name → point value. The values (1/3/3/5/9) are an analytical *convention*, not source data, so students choose and document them rather than inherit them. Pairs with `material_balance_after`, which already has 1/3/3/5/9 baked in — seeding different weights and reconciling by recomputing from `fct_moves.piece_captured` is the lesson that a pre-aggregated measure carries its assumptions with it. |

## Dimensions

| Model | Grain | Notes / lesson |
|-------|-------|----------------|
| `dim_players` | one row per player | carries `is_cohort`, `title`, and derived attributes (total games, W/D/L, win %, first/last seen, avg opponent Elo). **Built, not copied** from `stg_players` + facts. Per-player stats are computed over the cohort. `title` is ~99.5% NULL — a sparse-attribute / `COALESCE` exercise, and a titled-vs-untitled Elo comparison. |
| `dim_openings` | one row per opening | adds the `opening_family` hierarchy for roll-ups. Handles the non-unique ECO wrinkle (~3,000 variations over ~440 codes). |
| `dim_date` | one row per calendar date | `date_key`, `day_of_week`, `is_weekend`, `month`, `quarter`. Students **generate** this — it isn't in RAW. Spans 2017 exactly. |
| `dim_time` *(optional)* | one row per hour-of-day | companion for time-of-day analysis. |

**Role-playing dimension:** `dim_players` is joined to `fct_games` **twice** — once as
white, once as black. Core lesson.

**Stretch — SCD Type 2 (`dim_player_rating_history`):** every game carries a player's
Elo *going in* and their `rating_diff`, so `elo + diff` is their rating *after* — a
slowly-changing rating history reconstructs from the games stream, one
`effective_from`/`effective_to` row per version. Three real subtleties make it a strong
module: it must be partitioned **per `speed_category`** (bullet/blitz/classical are
separate Elo pools), it only works cleanly for **`is_cohort = TRUE`** players, and the
November `Classical`→`Standard` split means a player's Classical rating series genuinely
**discontinues** mid-history — decide whether to treat the two as one pool or two, and
say why. Enables as-of joins: "what was this player's blitz rating on date D?"

## Facts

| Model | Grain | Keys | Measures |
|-------|-------|------|----------|
| `fct_games` | one game | `game_id`, `white_player_id`, `black_player_id`, `opening_id`, `tournament_id`, `date_key` | `white_elo`, `black_elo`, `rating_diff`, `ply_count`, `white_score` (1/0.5/0), derived `winner_player_id`, `is_draw`, derived `ending_type` |
| `fct_moves` | one ply | `game_id`, `ply_number`, `player_id` | `piece_moved`, `is_capture`, `is_check`, `clock_seconds`, `material_balance_after`, and window-derived `material_swing`, `time_spent` |

`fct_games` degenerate dimensions: `time_control`, `speed_category`, `termination`,
`tournament_id` ride along as columns. `tournament_id` is NULL for ~83% of games (open
play), which makes it a genuinely nullable key — a `LEFT JOIN` and NULL-safe grouping
lesson, plus a real question: do people play worse in arena tournaments?

`winner_player_id` / `white_score` are **derived** from the raw `result` string — a good
custom-macro / `CASE WHEN` exercise. Remember `result = '*'` exists and has no winner.

**`ending_type` is the interesting one.** `termination` alone can't tell you how a game
ended: `Normal` is two thirds of games and lumps checkmate, resignation and draws. Deriving
it needs the game's **last ply** from `fct_moves` (`is_checkmate`), which is a grain
mismatch plus a last-row-per-partition window function:

```
checkmate     last ply has is_checkmate
resignation   termination = 'Normal', decisive result, no mate
draw          termination = 'Normal', result = '1/2-1/2'
clock         termination = 'Time forfeit'   (careful: ~0.7% of these are draws)
abandoned     termination IN ('Abandoned', 'Unterminated'), often ply_count = 0
```

`fct_moves` window derivations: `time_spent = LAG(clock_seconds) - clock_seconds +
increment_seconds` (remember to add the increment back!) partitioned by
`(game_id, color)` ordered by `ply_number`; `material_swing` from
`LAG(material_balance_after)`. These two columns are where window functions earn their
keep. `time_spent` is NULL before the clock cutover and for correspondence games;
`material_swing` is populated all year.

> **`fct_moves` is 593 M rows.** A full refresh with a window function partitioned by
> `game_id` is the one model in this project that will make a small Snowflake warehouse
> work for its money. That makes it the natural home for two lessons doc 03 should cover:
> an **incremental** materialization keyed on `played_at`, and a dev-target row limit
> (`{% if target.name == 'dev' %} where played_at >= '2017-10-01' {% endif %}`) so students
> aren't waiting on a billion rows to iterate.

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
Grain: one row per cohort player. Fields: `username`, `title`, `games_played`, `wins`,
`draws`, `losses`, `win_pct`, `avg_opponent_elo`, `net_elo_change`,
`favorite_opening_family`.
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
(time-scramble rate), `total_moves`. *Uses `fct_moves.time_spent`.*
**Filters past the clock cutover** — the only mart with a date floor, because clocks don't
exist before it. The filter is written explicitly and explained, not discovered by getting a
wrong number.
*Teaches:* the `LAG`-on-clock derivation, joining `fct_moves` back to `fct_games` for
`speed_category`, multi-level aggregation, and scoping a model to a column's coverage
window.

**`mart_activity_by_time`** — when people play and how they do.
Grain: hour-of-day × day-of-week. Fields: `day_of_week`, `hour_of_day`, `total_games`,
`decisive_pct`, `avg_rating`. *All players (game-level aggregate).*
*Teaches:* using the calendar/time dimension, `is_weekend` roll-ups. Note 2017-12-31 is
~5% short (doc 01), so day-level volume rankings need that caveat.

### Optional / stretch

- **`mart_acquisition_cohorts`** — join-month cohort analysis on `first_game_month`
  (Feb–Dec cohorts; **January is window-censored and must be excluded** — 97% of its
  actives are "new", and it retains 37% at month 11 against 16–18% for every real cohort,
  which is the censoring bias made visible). Grain: cohort month × months-since-join.
  Fields: `cohort_month`, `months_since_first_game`, `active_players`, `retention_pct`,
  `avg_rating`. **Filters `is_cohort = TRUE`.** Cohort sizes are 1,434–2,434 players per
  month. *Teaches:* retention cohorts and honest handling of a censored edge.
- **`mart_checkmate_patterns`** — built on `fct_games.ending_type`: mate vs resign vs
  timeout, mating piece, mate move-number distribution. About 26% of games end in mate.
- **`mart_tournament_effect`** — arena games vs open play: length, decisive rate, time
  scrambles, rating change. Exercises the nullable `tournament_id`.
- **`mart_player_rating_trajectory`** — running Elo per cohort player across 2017 via
  window functions (per `speed_category`); pairs with the SCD module.
- **`mart_white_advantage`** — first-move edge overall, by opening, by rating band.
- **`mart_time_control_summary`** — bullet vs blitz vs classical: length, decisive rate,
  popular openings.
- **`mart_capture_dynamics`** — which pieces get traded most, capture-heavy openings,
  first-capture move number.

## Tests, by layer

- **Staging:** `unique` + `not_null` keys; `accepted_values` on enums — `result` (four
  values, `*` included), `speed_category` (six), `termination` (five), `piece_moved` (six),
  `piece_captured` (five, no `K`), `promotion_piece` (four, no `P`/`K`).
- **Dims/facts:** `relationships` (every `white_player_id`/`black_player_id` in
  `fct_games` exists in `dim_players`; every `game_id` in `fct_moves` exists in
  `fct_games`); `not_null` on surrogate keys.
- **Marts:** custom range tests (win/retention pct ∈ [0,1]); row-count / grain sanity;
  a guard that player-level marts contain **only** `is_cohort = TRUE` rows; a guard that
  `mart_time_management` contains no rows from before the clock cutover.
- **Singular test — `first_game_month`:** for `is_cohort = TRUE` players only, assert
  `DATE_TRUNC('month', MIN(played_at)) = first_game_month`. It must return zero rows under
  the cohort filter and will return plenty without it — which is the point, and the
  cleanest demonstration of why the column is handed over rather than derived.
- **Singular test — the clock window.** An exact if-and-only-if, written as a query that
  must return zero rows:

  ```sql
  select m.game_id, m.ply_number
  from {{ ref('fct_moves') }} m
  join {{ ref('fct_games') }} g using (game_id)
  where (m.clock_seconds is null)
     <> (g.played_at < '{{ var("clocks_start") }}'
         or g.speed_category = 'Correspondence')
  ```

  It holds across all 594 M move rows. This is a good first singular test: the condition
  can't be expressed with a generic schema test, it fails on either a stray early clock or
  an unexpected later null, and it turns a documented coverage boundary into something
  machine-checked rather than tribal knowledge. `prep/finalize.py` asserts the same rule on
  the Parquet before load. Note the naive version — dropping the correspondence clause, or
  rounding the boundary to `2017-04-01` — fails, and by millions of rows.
- **Custom macro:** `result` (`1-0`/`0-1`/`1/2-1/2`/`*`) → numeric score, reused across
  `fct_games` and the marts.

## Optional payoff: Streamlit

A read-only app on the marts: an opening win-rate explorer, a player leaderboard from
`mart_player_performance`, a material-balance **and** clock line chart for a selected
game from `fct_moves` (with a link out to `game_url` so you can replay it on Lichess),
and a join-month retention curve from `mart_acquisition_cohorts`. Proves the mart layer
did its job — a simple app queries it without re-deriving a single join.
