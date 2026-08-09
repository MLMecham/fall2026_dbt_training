#!/usr/bin/env python3
"""
eda.py — look at the delivered data, one section at a time.

    uv run python playground/eda.py                     # list the sections
    uv run python playground/eda.py overview
    uv run python playground/eda.py openings clocks
    uv run python playground/eda.py --months 2017-07 clocks

Sections that only touch `games` (8.8M rows) run in seconds over the whole year.
Sections that touch `moves` (594M rows) default to one month; pass
--months with a list, or --all-months, to widen them.
"""

from __future__ import annotations

import argparse
import os
import sys

import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dataset import (ALL_MONTHS, CLOCKS_START, collect, cohort_only,  # noqa: E402
                     has_clocks, scan_games, scan_moves, scan_openings,
                     scan_players, with_opening_family, with_score,
                     with_speed_conformed, with_time_control, with_time_spent)

pl.Config.set_tbl_rows(30)
pl.Config.set_tbl_width_chars(160)


def head(title: str) -> None:
    print(f"\n{'=' * 78}\n{title}\n{'=' * 78}")


# --------------------------------------------------------------------------- #

def overview(months: list[str]) -> None:
    head("row counts and null profile")
    for name, lf in (("players", scan_players()), ("openings", scan_openings()),
                     ("games", scan_games())):
        n = collect(lf.select(pl.len())).item()
        print(f"{name:10} {n:>12,} rows")
    n_moves = collect(scan_moves().select(pl.len())).item()
    print(f"{'moves':10} {n_moves:>12,} rows")

    print("\nnull rate per games column (blank = no nulls):")
    nulls = collect(scan_games().select(pl.all().null_count()))
    total = collect(scan_games().select(pl.len())).item()
    for col, val in zip(nulls.columns, nulls.row(0)):
        if val:
            print(f"  {col:22} {val:>10,}  {100 * val / total:6.2f}%")

    print("\ngames per month:")
    print(collect(
        scan_games()
        .group_by(pl.col("played_at").dt.strftime("%Y-%m").alias("month"))
        .agg(games=pl.len(), plies=pl.col("ply_count").sum())
        .sort("month")
    ))


def players(months: list[str]) -> None:
    head("the two population tiers")
    p = scan_players()
    print(collect(
        p.group_by("is_cohort").agg(players=pl.len(),
                                    titled=pl.col("title").is_not_null().sum())
    ))

    print("\ngames actually delivered per player, cohort vs opponent:")
    g = scan_games()
    appearances = pl.concat([
        g.select(player_id=pl.col("white_player_id")),
        g.select(player_id=pl.col("black_player_id")),
    ])
    per_player = appearances.group_by("player_id").agg(games=pl.len())
    joined = per_player.join(p, on="player_id", how="inner")
    print(collect(
        joined.group_by("is_cohort").agg(
            players=pl.len(),
            median_games=pl.col("games").median(),
            p90_games=pl.col("games").quantile(0.9),
            max_games=pl.col("games").max(),
            pct_under_5_games=(pl.col("games") < 5).mean() * 100,
        )
    ))
    print("\nThe '3 games, 100% win rate' trap lives in the pct_under_5_games column.")

    print("\ntitled players by title:")
    print(collect(
        p.filter(pl.col("title").is_not_null())
        .group_by("title").agg(players=pl.len()).sort("players", descending=True)
    ))

    print("\ncohort size by first_game_month (January is window-censored):")
    print(collect(
        cohort_only(p)
        .group_by(pl.col("first_game_month").dt.strftime("%Y-%m").alias("cohort_month"))
        .agg(players=pl.len()).sort("cohort_month")
    ))


def speed(months: list[str]) -> None:
    head("the November Classical -> Standard rename, and why it matters")
    g = scan_games()
    pivot = collect(
        g.group_by(pl.col("played_at").dt.strftime("%Y-%m").alias("month"),
                   "speed_category")
        .agg(games=pl.len()).sort("month")
    ).pivot(on="speed_category", index="month", values="games").fill_null(0)
    print(pivot)
    print("\nSame data with Standard conformed back onto Classical:")
    print(collect(
        with_speed_conformed(g)
        .group_by(pl.col("played_at").dt.strftime("%Y-%m").alias("month"),
                  "speed_category")
        .agg(games=pl.len()).sort("month")
    ).pivot(on="speed_category", index="month", values="games").fill_null(0))


def openings(months: list[str]) -> None:
    head("openings: ECO is not unique, and win rates by family")
    o = with_opening_family(scan_openings())
    print(collect(o.select(
        pairs=pl.len(),
        distinct_eco=pl.col("eco_code").n_unique(),
        distinct_family=pl.col("opening_family").n_unique(),
    )))
    print("\nECO codes mapping to the most variations:")
    print(collect(
        o.group_by("eco_code").agg(variations=pl.len())
        .sort("variations", descending=True).head(8)
    ))

    print("\nwhite win rate by opening family (min 50k games):")
    g = with_score(scan_games()).filter(pl.col("white_score").is_not_null())
    print(collect(
        g.join(o, on="opening_id", how="inner")
        .group_by("opening_family")
        .agg(games=pl.len(),
             white_win_pct=(pl.col("white_score") == 1.0).mean() * 100,
             draw_pct=pl.col("is_draw").mean() * 100,
             avg_plies=pl.col("ply_count").mean())
        .filter(pl.col("games") >= 50_000)
        .sort("white_win_pct", descending=True)
    ))


def endings(months: list[str]) -> None:
    head("how games end -- Termination alone cannot tell you")
    g = scan_games()
    print(collect(
        g.group_by("termination").agg(games=pl.len())
        .with_columns(pct=pl.col("games") / pl.col("games").sum() * 100)
        .sort("games", descending=True)
    ))
    print("\nSplitting `Normal` needs the last ply's is_checkmate from moves "
          f"(months: {', '.join(months)}):")
    mated = (scan_moves(months)
             .group_by("game_id").agg(is_mate=pl.col("is_checkmate").max()))
    print(collect(
        g.join(mated, on="game_id", how="inner")
        .with_columns(
            ending=pl.when(pl.col("is_mate")).then(pl.lit("checkmate"))
            .when(pl.col("termination") == "Time forfeit").then(pl.lit("clock"))
            .when((pl.col("termination") == "Normal") & (pl.col("result") == "1/2-1/2"))
            .then(pl.lit("draw agreed/repetition"))
            .when(pl.col("termination") == "Normal").then(pl.lit("resignation"))
            .otherwise(pl.col("termination"))
        )
        .group_by("ending").agg(games=pl.len())
        .with_columns(pct=pl.col("games") / pl.col("games").sum() * 100)
        .sort("games", descending=True)
    ))


def clocks(months: list[str]) -> None:
    head("clock coverage, and time actually spent per move")
    g = scan_games()
    print("clock coverage by month, from games (expected null plies):")
    print(collect(
        g.with_columns(
            clocked=(pl.col("played_at") >= CLOCKS_START)
            & (pl.col("speed_category") != "Correspondence"))
        .group_by(pl.col("played_at").dt.strftime("%Y-%m").alias("month"))
        .agg(games=pl.len(), clocked_games=pl.col("clocked").sum(),
             clocked_pct=pl.col("clocked").mean() * 100)
        .sort("month")
    ))

    print(f"\ntime spent per move by speed and phase (months: {', '.join(months)}):")
    gm = has_clocks(scan_games(months))
    ts = with_time_spent(scan_moves(months), gm)
    print(collect(
        ts.join(gm.select("game_id", "speed_category"), on="game_id", how="inner")
        .filter(pl.col("time_spent").is_not_null()
                & pl.col("time_spent").is_between(0, 3600))
        .with_columns(
            phase=pl.when(pl.col("move_number") <= 10).then(pl.lit("1 early 1-10"))
            .when(pl.col("move_number") <= 30).then(pl.lit("2 mid 11-30"))
            .otherwise(pl.lit("3 late 31+")))
        .group_by("speed_category", "phase")
        .agg(moves=pl.len(),
             avg_seconds=pl.col("time_spent").mean(),
             median_seconds=pl.col("time_spent").median(),
             pct_under_5s=(pl.col("time_spent") < 5).mean() * 100)
        .sort("speed_category", "phase")
    ))


def material(months: list[str]) -> None:
    head(f"material swings and comebacks (months: {', '.join(months)})")
    g = with_score(scan_games(months)).filter(pl.col("white_score").is_not_null())
    per_game = (scan_moves(months)
                .group_by("game_id")
                .agg(max_white=pl.col("material_balance_after").max(),
                     max_black=pl.col("material_balance_after").min(),
                     final=pl.col("material_balance_after").last()))
    joined = g.join(per_game, on="game_id", how="inner")
    print(collect(
        joined.with_columns(
            came_back=((pl.col("white_score") == 1.0) & (pl.col("max_black") <= -5))
            | ((pl.col("white_score") == 0.0) & (pl.col("max_white") >= 5)))
        .group_by("speed_category")
        .agg(games=pl.len(),
             comeback_pct=pl.col("came_back").mean() * 100,
             avg_max_white=pl.col("max_white").mean(),
             avg_max_black=pl.col("max_black").mean())
        .sort("games", descending=True)
    ))
    print("\ncomeback_pct = won despite being 5+ points of material down at some point.")


SECTIONS = {
    "overview": (overview, "row counts, null profile, games and plies per month"),
    "players": (players, "cohort vs opponent tiers, the partial-history trap, titles"),
    "speed": (speed, "the November Classical -> Standard rename, raw and conformed"),
    "openings": (openings, "ECO non-uniqueness; white win rate by opening family"),
    "endings": (endings, "checkmate vs resignation vs clock, which needs moves"),
    "clocks": (clocks, "clock coverage by month; seconds spent per move by phase"),
    "material": (material, "biggest swings per game and the comeback rate"),
}

MOVE_HEAVY = {"endings", "clocks", "material"}


def main() -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("sections", nargs="*", help=f"one or more of: {', '.join(SECTIONS)}")
    ap.add_argument("--months", nargs="+", default=["2017-07"],
                    help="months for the move-heavy sections (default 2017-07)")
    ap.add_argument("--all-months", action="store_true",
                    help="run move-heavy sections over all 594M rows")
    args = ap.parse_args()

    if not args.sections:
        print("sections:")
        for name, (_, blurb) in SECTIONS.items():
            heavy = "   [reads moves]" if name in MOVE_HEAVY else ""
            print(f"  {name:10} {blurb}{heavy}")
        print("\ne.g.  uv run python playground/eda.py overview players")
        return 0

    unknown = [s for s in args.sections if s not in SECTIONS]
    if unknown:
        print(f"unknown section(s): {' '.join(unknown)}\n"
              f"available: {', '.join(SECTIONS)}", file=sys.stderr)
        return 2

    months = ALL_MONTHS if args.all_months else args.months
    for name in args.sections:
        SECTIONS[name][0](months)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
