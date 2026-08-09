#!/usr/bin/env python3
"""
dataset.py — Polars handles on the delivered RAW tables.

Import this from anything in playground/. It gives you lazy frames over
data/out/ plus the handful of constants and derivations that are easy to get
wrong, so exploration code doesn't re-derive them each time.

    from dataset import scan_games, scan_moves, CLOCKS_START

    games = scan_games().filter(pl.col("speed_category") == "Blitz")
    print(games.select(pl.len()).collect())

Everything is a LazyFrame, so nothing is read until you .collect(). `moves` is
594M rows, so prefer filtering on months first -- scan_moves("2017-07") reads one
month's files instead of all 25.

NOTE: deliberately not named chess.py, which would shadow the python-chess
package that prep/ depends on.
"""

from __future__ import annotations

import glob
import os
from datetime import datetime

import polars as pl

OUT_DIR = os.environ.get("CHESS_OUT_DIR", "data/out")

# Lichess switched [%clk] on partway through 2017-03-28: the latest game without
# a clock started 04:57:01, the earliest with one started 04:57:47. Before this
# instant nothing has clocks; after it everything does except correspondence,
# which never does. See docs/01.
CLOCKS_START = datetime(2017, 3, 28, 4, 57, 47)

# On 2017-11-01 Lichess split Classical by estimated duration at 1500s and named
# the short side Standard, so these two labels describe the same games either side
# of that date. Grouping by the raw column across the year is wrong.
SPEED_RENAMES = {"Standard": "Classical"}

ALL_MONTHS = [f"2017-{m:02d}" for m in range(1, 13)]


def _paths(subdir: str, stem: str, months: str | list[str] | None) -> list[str]:
    """Resolve to an explicit file list rather than handing a glob to Polars.

    A month can map to several files (moves rolls every 30M rows), and brace
    globbing is not reliable across backends, so the expansion happens here.
    """
    if months is None:
        months = ALL_MONTHS
    elif isinstance(months, str):
        months = [months]
    paths: list[str] = []
    for month in months:
        pattern = os.path.join(OUT_DIR, subdir, stem.format(month=month))
        found = sorted(glob.glob(pattern))
        if not found:
            raise FileNotFoundError(
                f"no files matching {pattern}\n  have you run prep/finalize.py? "
                f"set CHESS_OUT_DIR if your output is elsewhere")
        paths.extend(found)
    return paths


def scan_players() -> pl.LazyFrame:
    return pl.scan_parquet(os.path.join(OUT_DIR, "players.parquet"))


def scan_openings() -> pl.LazyFrame:
    return pl.scan_parquet(os.path.join(OUT_DIR, "openings.parquet"))


def scan_games(months: str | list[str] | None = None) -> pl.LazyFrame:
    return pl.scan_parquet(_paths("games", "games_{month}.parquet", months))


def scan_moves(months: str | list[str] | None = None) -> pl.LazyFrame:
    return pl.scan_parquet(_paths("moves", "moves_{month}-*.parquet", months))


# --------------------------------------------------------------------------- #
# Derivations that belong in one place
# --------------------------------------------------------------------------- #

def with_time_control(games: pl.LazyFrame) -> pl.LazyFrame:
    """Split the raw `600+8` string into seconds. `-` (correspondence) -> null."""
    tc = pl.col("time_control")
    return games.with_columns(
        initial_seconds=pl.when(tc == "-").then(None)
        .otherwise(tc.str.split("+").list.get(0).cast(pl.Int32)),
        increment_seconds=pl.when(tc == "-").then(None)
        .otherwise(tc.str.split("+").list.get(1).cast(pl.Int32)),
    )


def with_speed_conformed(games: pl.LazyFrame) -> pl.LazyFrame:
    """One vocabulary for the whole year; keeps the raw label alongside."""
    return games.with_columns(
        speed_category_raw=pl.col("speed_category"),
        speed_category=pl.col("speed_category").replace(SPEED_RENAMES),
    )


def with_score(games: pl.LazyFrame) -> pl.LazyFrame:
    """White's score, and the winner. `*` (aborted) has neither."""
    result = pl.col("result")
    return games.with_columns(
        white_score=pl.when(result == "1-0").then(1.0)
        .when(result == "0-1").then(0.0)
        .when(result == "1/2-1/2").then(0.5)
        .otherwise(None),
        winner_player_id=pl.when(result == "1-0").then(pl.col("white_player_id"))
        .when(result == "0-1").then(pl.col("black_player_id"))
        .otherwise(None),
        is_draw=result == "1/2-1/2",
    )


def has_clocks(games: pl.LazyFrame) -> pl.LazyFrame:
    """Only the games whose moves carry clocks. Any clock analysis starts here."""
    return games.filter(
        (pl.col("played_at") >= CLOCKS_START)
        & (pl.col("speed_category") != "Correspondence")
    )


def with_time_spent(moves: pl.LazyFrame, games: pl.LazyFrame) -> pl.LazyFrame:
    """Seconds the mover actually used, from the clock delta plus the increment.

    Forgetting to add the increment back is the classic error: with 600+8 a player
    who thinks for 10s only shows a 2s drop on the clock.
    """
    inc = with_time_control(games).select("game_id", "increment_seconds")
    return (
        moves.join(inc, on="game_id", how="inner")
        .sort("game_id", "color", "ply_number")
        .with_columns(
            time_spent=(
                pl.col("clock_seconds").shift(1).over(["game_id", "color"])
                - pl.col("clock_seconds")
                + pl.col("increment_seconds")
            )
        )
    )


def with_opening_family(openings: pl.LazyFrame) -> pl.LazyFrame:
    """`French Defense: Normal Variation` -> `French Defense`."""
    return openings.with_columns(
        opening_family=pl.col("opening_name").str.split(":").list.get(0).str.strip_chars()
    )


def cohort_only(players: pl.LazyFrame) -> pl.LazyFrame:
    """The 26,893 players whose 2017 history is complete. Any per-player
    longitudinal stat must start here or partially-observed opponents pollute it."""
    return players.filter(pl.col("is_cohort"))


def collect(lf: pl.LazyFrame) -> pl.DataFrame:
    """Collect, streaming where the installed Polars supports it."""
    try:
        return lf.collect(engine="streaming")
    except (TypeError, ValueError):
        return lf.collect()
