# 01 — What We Start With (the RAW source schema)

This is the schema students find waiting for them in Snowflake, in a schema named
`RAW`. It is also the **contract for the instructor prep script**: the streaming
Polars + `python-chess` job must emit exactly these tables and columns.

It is modeled to look like a **lightly normalized operational (OLTP) export** — the
kind of thing a real application would hand an analytics team. It is *not* a warehouse:
no surrogate dimension keys beyond the source's own, no conformed dimensions, no date
table. Building those is the students' work.

## The data behind it

- **Source:** Lichess standard **rated** games, all **12 months of 2017**
  (`lichess_db_standard_rated_2017-*.pgn`).
- **Clocks:** per-move clock annotations (`[%clk]`) appear from **April 2017 onward**, not
  before — see "The clock window" below. Engine evals are **not** included (only a sparse
  minority of games ever had them), so there are no Stockfish/centipawn columns.
- **Sampled, not complete.** The full year is hundreds of GB. We keep a **player
  cohort** (plus a small monthly new-player panel) and target roughly **3–10 GB** of
  loaded tables. How the sampling works, and the two metadata columns it produces, is in
  the next section — it matters for how students interpret player-level stats.

## The sampled population (read this before trusting per-player numbers)

We keep a game if **either** player is in the cohort. That rule is what guarantees
cohort players have a **complete** 2017 history (every game present → rating continuity
→ SCD2 works). It also unavoidably pulls in **opponents** whose histories are only
partial (we kept just their games against a cohort member). So the delivered population
has tiers:

| Tier | Why they're in the data | Their game history | `is_cohort` |
|------|-------------------------|--------------------|-------------|
| Bulk cohort | randomly hash-selected | **complete** (all 2017 games) | `TRUE` |
| New-player panel | first appeared in a given month, sampled | **complete** (from their first game) | `TRUE` |
| Opponents | faced a cohort/panel player | **partial** | `FALSE` |

Two consequences students must respect:

- **Filter to `is_cohort = TRUE`** for any per-player *longitudinal* stat (games played,
  win rate, rating trajectory). If you don't, you'll find "players" with 3 games and a
  100% win rate — those are opponents we only partly observed. This is a real,
  named concept: a **partially-observed / left-censored** dimension member.
- **`first_game_month` is window-censored at January.** It records the first month we
  saw a player in 2017 — accurate for everyone — but a value of `2017-01` means "active
  at the start of our window," *not* "joined Lichess then." Their real tenure could
  predate 2017; we can't see it.

Both are honest limitations, and both are good teaching moments — the same
"observation has boundaries" idea shows up more than once, and again in the next section.

## The clock window (read this before using `clock_seconds`)

Lichess did not start writing per-move clock annotations into its exports until **April
2017**. Sampling the first 3,000 movetext lines of each month:

| Months | movetext carrying `[%clk]` |
|--------|----------------------------|
| 2017-01 … 2017-03 | 0% |
| 2017-04 … 2017-12 | 99.5%+ |

So `moves.clock_seconds` is **NULL for every game played before 2017-04-01** and populated
for essentially every game after — roughly a quarter of the year has no move times. Nothing
is broken and there is nothing to repair: the annotations simply do not exist in the source.

Unlike the sampling caveats above, this one is **stated up front rather than left as a
trap**, because it is not a data-quality problem to be cleaned — it is a *coverage* fact to
be respected. There is no way to impute a clock. The only correct response is to scope the
question:

- Any model using `clock_seconds` (or anything derived from it, like time-per-move) must
  filter to `played_at >= '2017-04-01'`, or it will report an average that silently
  describes only the last nine months of the year.
- The boundary is exact and testable — `clock_seconds IS NULL` if and only if
  `played_at < '2017-04-01'`. `docs/02` turns that into a dbt test.
- **`time_control` is unaffected.** The `600+8` header is present all year, so initial time
  and increment are always available. Only *elapsed* time per move is missing.

The blast radius is small: one core mart (`mart_time_management`) and one derived column
(`fct_moves.time_spent`). Ratings, openings, material balance, and every other mart are
untouched.

## Design principles

- **Normalization is a dial we set for pedagogy — and may turn up later.** The more the
  source is normalized, the more reassembly work students do downstream in dbt. That's
  the *point*, not a side effect: every table we split out is a join, a surrogate key,
  or a conforming step they have to build. Current setting: `players` and `openings` are
  their own tables; `time_control`, `speed_category`, and `termination` stay inline on
  `games` as string (degenerate) columns.
- **Two kinds of columns.** Most columns are *facts about the chess* (who played, what
  moves). A few — `is_cohort`, `first_game_month` — are *metadata about our sampling*.
  Students can't derive the sampling metadata from the games, so we hand it. Everything
  derivable (winner, first-seen date for cohort players, ply counts) we leave for them.
- **No enforced referential integrity.** Snowflake doesn't enforce foreign keys, and
  neither do we. `white_player_id` on `games` *should* point at a real `players` row —
  proving it does is a `relationships` test students write.
- **The quirks are intentional.** Missing rating diffs, a non-unique ECO code, the
  cohort/opponent split — left in on purpose as material for tests and defensive
  staging.

## Tables

Four tables: two lookups (`players`, `openings`), one game-grain transaction table
(`games`), one move-grain child table (`moves`).

### `players`
One row per unique username seen anywhere in the sampled data.

| Column | Type | Notes |
|--------|------|-------|
| `player_id` | NUMBER | surrogate key assigned during prep |
| `username` | VARCHAR | e.g. `BFG9k` — the only *chess* attribute we have |
| `is_cohort` | BOOLEAN | `TRUE` ⟺ we kept **all** their 2017 games (complete history). `FALSE` = opponent, partial history. **Sampling metadata.** |
| `first_game_month` | DATE | first-of-month of the player's first game in our 2017 window (e.g. `2017-03-01`). Accurate for all players; window-censored at `2017-01`. **Sampling metadata.** |

> No title, country, or account age exist in the PGN. Player *stats* (games played, win
> rate, rating history) are **derived** by students, not handed over.

### `openings`
One row per distinct `(eco_code, opening_name)` pair.

| Column | Type | Notes |
|--------|------|-------|
| `opening_id` | NUMBER | surrogate key |
| `eco_code` | VARCHAR | e.g. `C00` |
| `opening_name` | VARCHAR | e.g. `French Defense: Normal Variation` |

> **Deliberate wrinkle:** `eco_code` is **not unique** — one ECO code maps to many named
> variations (`C00` covers several French lines), so a student who assumes ECO is the
> primary key will have a `unique` test fail. The opening *family* (`French Defense`) is
> derivable from the text before the `:` and becomes a hierarchy in `dim_openings`.

### `games`
One row per game. The central transaction table.

| Column | Type | Notes |
|--------|------|-------|
| `game_id` | VARCHAR | Lichess slug from the `Site` URL, e.g. `j1dkb5dw` — natural key |
| `white_player_id` | NUMBER | → `players.player_id` (not enforced) |
| `black_player_id` | NUMBER | → `players.player_id` (not enforced) |
| `result` | VARCHAR | `1-0`, `0-1`, or `1/2-1/2` — winner is derived, not given |
| `white_elo` | NUMBER | white's rating snapshot at game time |
| `black_elo` | NUMBER | black's rating snapshot at game time |
| `white_rating_diff` | NUMBER | signed, e.g. `+5`; **nullable** (provisional players) |
| `black_rating_diff` | NUMBER | signed; **nullable** |
| `played_at` | TIMESTAMP_NTZ | from `UTCDate` + `UTCTime` |
| `opening_id` | NUMBER | → `openings.opening_id`; **nullable** (some games have no ECO) |
| `time_control` | VARCHAR | raw string, e.g. `600+8` (base+increment); `-` for correspondence |
| `speed_category` | VARCHAR | from `Event`: `Bullet` / `Blitz` / `Classical` / `Correspondence` |
| `termination` | VARCHAR | `Normal`, `Time forfeit`, `Abandoned`, `Rules infraction` |
| `ply_count` | NUMBER | number of half-moves (also this game's row count in `moves`) |

> **Degenerate columns:** `is_rated` isn't stored — the file is 100% rated (a good "why
> is this constant?" discussion). `time_control` is intentionally the raw `600+8`
> string; splitting it into `initial_seconds` / `increment_seconds` is a staging
> exercise. Game *duration* isn't stored either — with clocks now present in `moves`,
> deriving it is a downstream exercise.

### `moves`
One row per **ply** (half-move) — the large child table, tens of millions of rows.
Produced by replaying each game's SAN with `python-chess`, so captures, checks,
castling, and promotions come from real board state, not string matching. Clock values
are parsed from the `[%clk]` annotations.

| Column | Type | Notes |
|--------|------|-------|
| `game_id` | VARCHAR | → `games.game_id` |
| `ply_number` | NUMBER | 1, 2, 3, … within the game (ordering key) |
| `move_number` | NUMBER | printed move number (plies 1 & 2 are both move 1) |
| `color` | VARCHAR | `white` / `black` |
| `san` | VARCHAR | standard algebraic notation, e.g. `Nf3`, `exd5`, `O-O`, `Qe8#` |
| `piece_moved` | VARCHAR | `P`/`N`/`B`/`R`/`Q`/`K` |
| `from_square` | VARCHAR | e.g. `g1` |
| `to_square` | VARCHAR | e.g. `f3` |
| `is_capture` | BOOLEAN | |
| `piece_captured` | VARCHAR | nullable; piece type captured this ply |
| `is_check` | BOOLEAN | |
| `is_checkmate` | BOOLEAN | |
| `is_castle` | BOOLEAN | |
| `castle_side` | VARCHAR | nullable; `kingside` / `queenside` |
| `is_en_passant` | BOOLEAN | |
| `promotion_piece` | VARCHAR | nullable; e.g. `Q` |
| `clock_seconds` | NUMBER | clock remaining (seconds) for the moving side after this ply, from `[%clk]`. **NULL for all games before 2017-04-01** (see "The clock window"), and for correspondence games. Time-spent-per-move is derived downstream via `LAG`. |
| `material_balance_after` | NUMBER | running material from white's POV after this ply (+ = white ahead), standard 1/3/3/5/9 values |

> `clock_seconds` and `material_balance_after` are the workhorses of the move-level
> marts and the window-function lessons — chart either over `ply_number` to see a game's
> time pressure or its momentum. `material_balance_after` is available for the whole year;
> `clock_seconds` only from April on.

## What is deliberately NOT here

So nobody designs a lesson around data this file doesn't contain:

- **No engine evals** (Stockfish centipawns) — only a sparse minority of 2017 games had
  them; we don't carry them. No automated blunder detection.
- **No variants** — standard chess only.
- **No player titles / countries / account metadata** — and no true account age (hence
  the `first_game_month` window caveat above).

Everything the curriculum teaches is built from the four tables above.
