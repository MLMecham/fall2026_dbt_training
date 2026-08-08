# 01 — What We Start With (the RAW source schema)

This is the schema students find waiting for them in Snowflake, in a schema named
`RAW`. It is also the **contract for the instructor prep scripts** in `prep/`: they must
emit exactly these tables and columns.

It is modeled to look like a **lightly normalized operational (OLTP) export** — the
kind of thing a real application would hand an analytics team. It is *not* a warehouse:
no surrogate dimension keys beyond the source's own, no conformed dimensions, no date
table. Building those is the students' work.

## The data behind it

- **Source:** Lichess standard **rated** games, all **12 months of 2017**
  (`lichess_db_standard_rated_2017-*.pgn`). **148,112,162 games** by **895,071** distinct
  players.
- **Clocks:** per-move clock annotations (`[%clk]`) appear from **April 2017 onward**, and
  never for correspondence games — see "The clock window" below. Engine evals are **not**
  included (only a sparse minority of games ever had them), so there are no
  Stockfish/centipawn columns.
- **Sampled, not complete.** The full year is 38.5 GB compressed. We keep a **player
  cohort** — a 3% hash sample — which yields **8.68 M games** (5.9%), **593 M** move rows,
  and about **3.5 GB** loaded.

## The sampled population (read this before trusting per-player numbers)

We keep a game if **either** player is in the cohort. That rule is what guarantees
cohort players have a **complete** 2017 history (every game present → rating continuity
→ SCD2 works). It also unavoidably pulls in **opponents** whose histories are only
partial — we kept just their games against a cohort member. So the delivered population
has two tiers:

| Tier | Why they're in the data | Their game history | `is_cohort` | Rows |
|------|-------------------------|--------------------|-------------|------|
| Cohort | hash-selected, 3% of all players | **complete** for 2017 | `TRUE` | 26,893 |
| Opponents | faced a cohort player | **partial** | `FALSE` | ~450,700 |

**Only 5.6% of the `players` table has a trustworthy history.** That ratio is the point:
the trap is the common case, not an edge case.

Three consequences students must respect:

- **Filter to `is_cohort = TRUE`** for any per-player *longitudinal* stat (games played,
  win rate, rating trajectory). If you don't, you'll find "players" with 3 games and a
  100% win rate — those are opponents we only partly observed. This is a real,
  named concept: a **partially-observed / left-censored** dimension member.
- **`first_game_month` is not derivable for opponents.** It records the first month the
  player appeared anywhere in 2017 — including in games we discarded. For a cohort player
  it therefore equals the month of their `MIN(played_at)` exactly. For an opponent it is
  usually **earlier** than any game we delivered, so a student who "helpfully" recomputes
  it as `MIN(played_at)` gets the right answer for 5.6% of the table and a wrong one for
  the rest. This is why it is handed over rather than derived.
- **`first_game_month` is window-censored at January.** 218,489 of January's 224,841
  active players are "new" — 97% — because the window opens there. A value of `2017-01`
  means "active at the start of our window," *not* "joined Lichess then."

Cohort membership is a hash of the username with no date in it, so it is identical in
every month. Nobody is added to the cohort partway through the year, which is what makes
the completeness guarantee hold. `prep/finalize.py` proves it on every build by comparing
each cohort player's delivered game count against the count from a full scan.

## The clock window (read this before using `clock_seconds`)

Lichess did not write per-move clock annotations into its exports until **April 2017**.
Two facts define the boundary, and the second one is not where you'd expect:

**1. Correspondence games never have clocks**, in any month. They are 0.3% of games and
carry `time_control = '-'`.

**2. The cutoff follows the monthly dump, not `played_at`.** Lichess splits dumps by when
a game *finished*. A game that started 2017-03-31 and finished after midnight UTC sits in
the April dump and **does** carry clocks:

| Games dated in March | With clocks | Without |
|---|---|---|
| from the March dump | 0 | all |
| from the April dump (all dated 2017-03-31) | all | 0 |

We carry the start time, not the finish time. So the boundary is exact everywhere except
**2017-03-31**, where roughly 1,700 games have clocks and the rest do not, and no column in
this schema can tell you which is which.

That makes the honest statement two one-directional rules rather than an if-and-only-if:

- `clock_seconds IS NOT NULL` ⟹ `played_at >= '2017-03-31'`
- `played_at >= '2017-04-01'` AND `speed_category <> 'Correspondence'` ⟹
  `clock_seconds IS NOT NULL`

This is stated up front rather than left as a trap, because it is not a data-quality
problem to be cleaned — it is a *coverage* fact to be respected. There is no way to impute
a clock. Any model using `clock_seconds` (or anything derived from it, like time per move)
must scope itself to `played_at >= '2017-04-01'`, or it reports an average that silently
describes only the last nine months.

**`time_control` is unaffected.** The `600+8` header is present all year, so initial time
and increment are always available. Only *elapsed* time per move is missing.

The blast radius is small: one core mart (`mart_time_management`) and one derived column
(`fct_moves.time_spent`). Ratings, openings, material balance, and every other mart are
untouched.

## The 2017 window

Each monthly dump opens with games that *started* on the last day of the previous month and
finished after midnight UTC. Two edges follow:

- The January file carries **10,907 games dated 2016-12-31**. They are dropped, so the
  window is 2017 exactly and `dim_date` needs no 2016 rows.
- **2017-12-31 is about 5% short** — games that started that day and finished in January
  went into the 2018-01 dump, which we don't have. Anything ranking days by volume should
  expect the last day to dip.

## Design principles

- **Normalization is a dial we set for pedagogy.** The more the source is normalized, the
  more reassembly work students do downstream. Current setting: `players` and `openings`
  are their own tables; `time_control`, `speed_category`, `termination` and `tournament_id`
  stay inline on `games` as degenerate columns. Piece types stay inline as single-letter
  codes — the source has no piece entity, only the letter in `Nf3`, and the one attribute
  worth joining to (point value) is an analytical convention rather than source data, so
  `dim_pieces` is a student-built seed instead.
- **Two kinds of columns.** Most columns are *facts about the chess*. Two —
  `is_cohort`, `first_game_month` — are *metadata about our sampling*. Students can't
  derive those from the games, so we hand them over. Everything derivable (winner, ply
  counts, game URL, mate-vs-resignation) we leave for them.
- **No enforced referential integrity.** Snowflake doesn't enforce foreign keys, and
  neither do we. `white_player_id` *should* point at a real `players` row — proving it does
  is a `relationships` test students write.
- **The quirks are intentional.** Missing rating diffs, a non-unique ECO code, a
  vocabulary that changes mid-year, the cohort/opponent split — left in on purpose as
  material for tests and defensive staging.
- **One honest stretch.** `moves` at one row per half-move is not something an operational
  system would store; Lichess keeps games as compact binary movetext. That table is an
  analytics artifact wearing an operational costume. Everything else is close to a real
  export.

## Tables

Four tables: two lookups (`players`, `openings`), one game-grain transaction table
(`games`), one move-grain child table (`moves`).

### `players`
One row per unique username seen anywhere in the sampled data. **~477,600 rows.**

| Column | Type | Notes |
|--------|------|-------|
| `player_id` | NUMBER | surrogate key assigned during prep; ascends roughly with arrival |
| `username` | VARCHAR | e.g. `BFG9k` |
| `is_cohort` | BOOLEAN | `TRUE` ⟺ we kept **all** their 2017 games. 26,893 TRUE (5.6%). **Sampling metadata.** |
| `first_game_month` | DATE | first-of-month of the player's first game anywhere in our 2017 window, including games we discarded. Window-censored at `2017-01`. **Sampling metadata.** |
| `title` | VARCHAR | `GM`, `IM`, `FM`, `CM`, `NM`, `LM`, `WGM`, `WIM`, `WFM`, `WCM`; latest non-null seen. **~99.5% NULL** |

> `title` is genuinely sparse — about 700 titled players in the whole year — which makes it
> good material for `COALESCE`, sparse-attribute handling, and a titled-vs-untitled Elo
> comparison. `LM` is a Lichess site honorific, not a FIDE title. No country or account age
> exists in the PGN, and there is no true account age (hence the `first_game_month` caveat).

### `openings`
One row per distinct `(eco_code, opening_name)` pair. **~3,000 rows.**

| Column | Type | Notes |
|--------|------|-------|
| `opening_id` | NUMBER | surrogate key |
| `eco_code` | VARCHAR | e.g. `C00` |
| `opening_name` | VARCHAR | e.g. `French Defense: Normal Variation` |

> **Deliberate wrinkle:** `eco_code` is **not unique** — around 3,000 named variations map
> onto roughly 440 ECO codes, so a student who assumes ECO is the primary key will have a
> `unique` test fail. The opening *family* (`French Defense`) is derivable from the text
> before the `:` and becomes a hierarchy in `dim_openings`.

### `games`
One row per game. The central transaction table. **8.68 M rows.**

| Column | Type | Notes |
|--------|------|-------|
| `game_id` | VARCHAR | Lichess slug from the `Site` URL, e.g. `3cp0OFE6` — natural key. `'https://lichess.org/' \|\| game_id` rebuilds the URL exactly. **Case-sensitive**; never upper-case it |
| `white_player_id` | NUMBER | → `players.player_id` (not enforced) |
| `black_player_id` | NUMBER | → `players.player_id` (not enforced) |
| `result` | VARCHAR | `1-0`, `0-1`, `1/2-1/2`, and **`*`** for aborted games (~0.02%). Winner is derived, not given |
| `white_elo` | NUMBER | white's rating *going into* the game. Never NULL |
| `black_elo` | NUMBER | never NULL |
| `white_rating_diff` | NUMBER | signed change from this game, e.g. `+5`; `white_elo + white_rating_diff` is the rating *after*. **NULL** for ~0.06% (provisional, aborted) |
| `black_rating_diff` | NUMBER | signed; nullable |
| `played_at` | TIMESTAMP_NTZ | from `UTCDate` + `UTCTime`. This is when the game **started** |
| `opening_id` | NUMBER | → `openings.opening_id`; **NULL for ~0.3%** (games too short for Lichess to classify) |
| `time_control` | VARCHAR | raw string, e.g. `600+8` (base+increment); `-` for correspondence |
| `speed_category` | VARCHAR | six values, and the vocabulary changes mid-year — see below |
| `termination` | VARCHAR | `Normal`, `Time forfeit`, `Abandoned`, `Rules infraction`, `Unterminated` |
| `tournament_id` | NUMBER | arena tournament slug from the `Event` header; **NULL for ~83%** (open play) |
| `ply_count` | NUMBER | half-moves, and this game's row count in `moves`. **0 for ~0.22%** (aborted games, which have no `moves` rows at all) |

> **`speed_category` is six values with a break in it.** `UltraBullet` (only from
> 2017-04-01), `Bullet`, `Blitz`, `Classical`, `Standard` (only from 2017-11-01),
> `Correspondence`. On **2017-11-01** Lichess split the old `Classical` bucket by estimated
> duration (`base + 40 × increment`) at 1500 s; the shorter side was renamed `Standard`.
> October is 20.8% `Classical` and 0% `Standard`; November is 1.4% `Classical` and 18.9%
> `Standard`. **A year-long `GROUP BY speed_category` will report that Classical collapsed
> 93% in November, which is a rename, not behaviour.** Conforming the two vocabularies is a
> staging exercise. There is **no `Rapid`** anywhere in 2017.

> **`termination` is coarser than it looks.** `Normal` is two thirds of all games and
> covers checkmate (~26%), resignation (~37%) and draws (~3%) alike. Splitting mate from
> resignation requires the last ply's `is_checkmate` from `moves` — that join is the
> exercise. Also note `1/2-1/2` occurs with `Time forfeit` (~0.7%): a flag fell, but the
> opponent had insufficient material to mate, so it scores a draw. "Time forfeit implies
> decisive" is wrong.

> **Degenerate columns:** `is_rated` isn't stored — the file is 100% rated (a good "why is
> this constant?" discussion). `time_control` is intentionally the raw `600+8` string;
> splitting it is a staging exercise. Game *duration* isn't stored either.

### `moves`
One row per **ply** (half-move) — the large child table, **593 M rows**.
Produced by replaying each game's SAN with `python-chess`, so captures, checks,
castling, and promotions come from real board state, not string matching.

| Column | Type | Notes |
|--------|------|-------|
| `game_id` | VARCHAR | → `games.game_id` |
| `ply_number` | NUMBER | 1, 2, 3, … within the game (ordering key) |
| `move_number` | NUMBER | printed move number (plies 1 & 2 are both move 1) |
| `color` | VARCHAR | `white` / `black` |
| `san` | VARCHAR | standard algebraic notation, e.g. `Nf3`, `exd5`, `O-O`, `Qe8#` |
| `piece_moved` | VARCHAR | `P`/`N`/`B`/`R`/`Q`/`K` — six values, never NULL |
| `from_square` | VARCHAR | e.g. `g1` |
| `to_square` | VARCHAR | e.g. `f3` |
| `is_capture` | BOOLEAN | |
| `piece_captured` | VARCHAR | nullable; `P`/`N`/`B`/`R`/`Q` — **five** values, no `K` |
| `is_check` | BOOLEAN | state after this ply |
| `is_checkmate` | BOOLEAN | only ever `TRUE` on a game's final ply |
| `is_castle` | BOOLEAN | |
| `castle_side` | VARCHAR | nullable; `kingside` / `queenside` |
| `is_en_passant` | BOOLEAN | |
| `promotion_piece` | VARCHAR | nullable; `N`/`B`/`R`/`Q` — **four** values, no `P` or `K` |
| `clock_seconds` | NUMBER | clock remaining (seconds) for the moving side after this ply. NULL before April and for correspondence — see "The clock window". Time per move is derived downstream via `LAG` |
| `material_balance_after` | NUMBER | running material from white's POV after this ply (+ = white ahead), standard 1/3/3/5/9 values |

> The three piece columns are three deliberately different domains — six values, five (no
> king is ever captured), four (no promotion to pawn or king) — so they need three separate
> `accepted_values` tests.

> `material_balance_after` is a running total of captured material, white's point of view,
> never reset. It starts at 0; White taking a knight is +3, Black taking a rook is −5,
> promoting to a queen is +8. Plot it against `ply_number` and you have the game's momentum
> curve; `LAG` on it gives per-ply swings. **It counts material, not advantage — it is not
> an engine eval, and a position can be +9 and lost.** Unlike `clock_seconds` it is
> populated for the whole year, which is why it carries the window-function lesson.

## What is deliberately NOT here

So nobody designs a lesson around data this file doesn't contain:

- **No engine evals** (Stockfish centipawns) — only a sparse minority of 2017 games had
  them. No automated blunder detection.
- **No variants** — standard chess only.
- **No draw reason.** Stalemate, threefold repetition, insufficient material and mutual
  agreement all collapse into `Normal` + `1/2-1/2`. This one is not recoverable
  downstream: SQL cannot generate legal moves.
- **No game finish time**, which is what makes the clock boundary fuzzy on 2017-03-31.
- **No player country or account age.**

Everything the curriculum teaches is built from the four tables above.
