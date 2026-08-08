#!/usr/bin/env python3
"""
finalize.py — assemble the two lookup tables and finish `games`.

Step 3 of 3 (see prep/README.md):

    census.py         scan all 12 months, build the player index   (~12 min)
    build_dataset.py  replay the kept games, month per process     (~3 h)
    finalize.py       assemble players + openings, finish games    (~5 min)

build_dataset.py leaves `games` in --work-dir with `eco_code` and `opening_name`
as text, because the 12 month processes cannot agree on an `opening_id` without
talking to each other. This pass does the agreeing:

  * `openings` gets one row per distinct (eco_code, opening_name) actually
    referenced by a kept game, and `games` is rewritten with `opening_id`.
  * `players` is the census index narrowed to the players who appear in a kept
    game, with `is_cohort` computed from the run's --cohort-fraction.

Both id assignments are APPEND-ONLY. Re-running after adding a month preserves
every id already handed out, so an opening pair that turns up later is appended
rather than inserted -- inserting would shift the ids of everything after it and
silently invalidate `games.opening_id` rows already loaded into Snowflake.

Ends with checks that are cheap because they read Parquet statistics rather than
data: total move rows against SUM(ply_count), and the clock-coverage invariant
(clock_seconds IS NULL exactly for pre-April and correspondence games).

    uv run python prep/finalize.py
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import sys
from collections import Counter
from datetime import date

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import BULK_SALT, stable_unit  # noqa: E402

RUN_CONFIG = "run_config.json"
CLOCKS_START = date(2017, 4, 1)
# The last day whose clock coverage is ambiguous: games that started here and
# finished after midnight UTC landed in the April dump and carry [%clk].
GREY_DAY = date(2017, 3, 31)

GAMES_SCHEMA = pa.schema(
    [
        ("game_id", pa.string()),
        ("white_player_id", pa.int64()),
        ("black_player_id", pa.int64()),
        ("result", pa.string()),
        ("white_elo", pa.int32()),
        ("black_elo", pa.int32()),
        ("white_rating_diff", pa.int32()),
        ("black_rating_diff", pa.int32()),
        ("played_at", pa.timestamp("s")),
        ("opening_id", pa.int64()),
        ("time_control", pa.string()),
        ("speed_category", pa.string()),
        ("termination", pa.string()),
        ("tournament_id", pa.string()),
        ("ply_count", pa.int32()),
    ]
)

PLAYERS_SCHEMA = pa.schema(
    [
        ("player_id", pa.int64()),
        ("username", pa.string()),
        ("is_cohort", pa.bool_()),
        ("first_game_month", pa.date32()),
        ("title", pa.string()),
    ]
)

OPENINGS_SCHEMA = pa.schema(
    [
        ("opening_id", pa.int64()),
        ("eco_code", pa.string()),
        ("opening_name", pa.string()),
    ]
)


def sort_key(pair: tuple) -> tuple:
    return (pair[0] or "", pair[1] or "")


# --------------------------------------------------------------------------- #
# openings, append-only
# --------------------------------------------------------------------------- #

def build_openings(work_files: list[str], out_dir: str) -> dict[tuple, int]:
    seen: set[tuple] = set()
    for path in work_files:
        t = pq.read_table(path, columns=["eco_code", "opening_name"])
        seen.update(zip(t.column("eco_code").to_pylist(),
                        t.column("opening_name").to_pylist()))
    seen.discard((None, None))          # unclassified games get opening_id NULL

    assigned: dict[tuple, int] = {}
    next_id = 1
    path = os.path.join(out_dir, "openings.parquet")
    if os.path.exists(path):
        old = pq.read_table(path)
        for oid, eco, name in zip(old.column("opening_id").to_pylist(),
                                  old.column("eco_code").to_pylist(),
                                  old.column("opening_name").to_pylist()):
            assigned[(eco, name)] = oid
        if assigned:
            next_id = max(assigned.values()) + 1

    fresh = sorted((p for p in seen if p not in assigned), key=sort_key)
    for pair in fresh:
        assigned[pair] = next_id
        next_id += 1

    # Every pair that has ever been assigned an id stays in the file, including
    # ones this run did not see. Dropping them would leave games written by an
    # earlier run pointing at an opening_id that no longer exists.
    rows = sorted((oid, p) for p, oid in assigned.items())
    pq.write_table(
        pa.Table.from_arrays(
            [pa.array([oid for oid, _ in rows], pa.int64()),
             pa.array([p[0] for _, p in rows], pa.string()),
             pa.array([p[1] for _, p in rows], pa.string())],
            schema=OPENINGS_SCHEMA),
        path, compression="zstd")
    print(f"openings.parquet: {len(rows):,} pairs ({len(fresh):,} newly numbered); "
          f"{len({e for e, _ in seen}):,} distinct ECO codes")
    return assigned


# --------------------------------------------------------------------------- #
# games: swap the opening text for its id
# --------------------------------------------------------------------------- #

def write_games(work_files: list[str], out_dir: str,
                openings: dict[tuple, int]) -> tuple[set[int], int, int]:
    games_dir = os.path.join(out_dir, "games")
    os.makedirs(games_dir, exist_ok=True)
    referenced: set[int] = set()
    total = 0
    plies = 0
    enums: dict[str, Counter] = {"result": Counter(), "termination": Counter(),
                                 "speed_category": Counter()}
    nulls: Counter = Counter()
    for path in work_files:
        t = pq.read_table(path)
        eco = t.column("eco_code").to_pylist()
        name = t.column("opening_name").to_pylist()
        opening_id = [openings.get((e, n)) for e, n in zip(eco, name)]

        arrays = []
        for field in GAMES_SCHEMA:
            if field.name == "opening_id":
                arrays.append(pa.array(opening_id, pa.int64()))
            else:
                arrays.append(t.column(field.name).cast(field.type))
        out = pa.Table.from_arrays(arrays, schema=GAMES_SCHEMA)

        month = os.path.basename(path).replace("games_", "").replace(".parquet", "")
        pq.write_table(out, os.path.join(games_dir, f"games_{month}.parquet"),
                       compression="zstd")

        referenced.update(out.column("white_player_id").to_pylist())
        referenced.update(out.column("black_player_id").to_pylist())
        total += out.num_rows
        plies += pc.sum(out.column("ply_count")).as_py() or 0
        for col, counter in enums.items():
            counter.update(out.column(col).to_pylist())
        for field in GAMES_SCHEMA:
            nulls[field.name] += out.column(field.name).null_count

    print(f"games/: {total:,} rows in {len(work_files)} file(s); "
          f"SUM(ply_count) = {plies:,}")
    for col, counter in enums.items():
        shown = ", ".join(f"{v!r} {100*k/total:.2f}%"
                          for v, k in counter.most_common(8))
        print(f"  {col}: {shown}")
    interesting = {k: v for k, v in nulls.items() if v}
    print("  nulls: " + ", ".join(f"{k} {v:,} ({100*v/total:.2f}%)"
                                  for k, v in sorted(interesting.items())))
    return referenced, total, plies


# --------------------------------------------------------------------------- #
# players: the census index, narrowed to who actually appears
# --------------------------------------------------------------------------- #

def write_players(census_dir: str, out_dir: str, referenced: set[int],
                  fraction: float) -> None:
    t = pq.read_table(os.path.join(census_dir, "player_index.parquet"))
    keep = [i for i, pid in enumerate(t.column("player_id").to_pylist())
            if pid in referenced]
    idx = pa.array(keep, pa.int64())
    usernames = t.column("username").take(idx).to_pylist()
    is_cohort = [stable_unit(u, BULK_SALT) < fraction for u in usernames]

    out = pa.Table.from_arrays(
        [t.column("player_id").take(idx).cast(pa.int64()),
         pa.array(usernames, pa.string()),
         pa.array(is_cohort, pa.bool_()),
         t.column("first_game_month").take(idx).cast(pa.date32()),
         t.column("title").take(idx).cast(pa.string())],
        schema=PLAYERS_SCHEMA)
    pq.write_table(out, os.path.join(out_dir, "players.parquet"), compression="zstd")

    n_cohort = sum(is_cohort)
    titled = out.num_rows - out.column("title").null_count
    months = Counter(d.strftime("%Y-%m")
                     for d in out.column("first_game_month").to_pylist())
    print(f"players.parquet: {out.num_rows:,} rows; is_cohort TRUE {n_cohort:,} "
          f"({100*n_cohort/max(out.num_rows,1):.2f}%), FALSE "
          f"{out.num_rows - n_cohort:,}; titled {titled:,}")
    print("  first_game_month: " + ", ".join(
        f"{m} {months[m]:,}" for m in sorted(months)))
    if len(referenced) != out.num_rows:
        print(f"  WARNING: games reference {len(referenced):,} player_ids but only "
              f"{out.num_rows:,} are in the census index", file=sys.stderr)


# --------------------------------------------------------------------------- #
# Checks that read Parquet statistics rather than data
# --------------------------------------------------------------------------- #

def check_cohort_complete(census_dir: str, out_dir: str, months: list[str]) -> int:
    """Prove the one promise `is_cohort = TRUE` makes: we kept ALL their games.

    Everything downstream leans on this -- rating continuity, SCD2, retention. And
    it is provable rather than inferable, because the census counted every game
    every username played, including the ones we discarded. A cohort player's
    delivered game count must equal that number exactly.

    Cohort membership is a hash of the username with no month in it, so a normal
    run cannot fail this. A run over a SUBSET of months can: a cohort player who
    started in March is still flagged TRUE while their March games were never
    parsed. Returns the number of players whose history is short.
    """
    expected: dict[str, int] = {}
    for month in months:
        path = os.path.join(census_dir, f"users_{month}.parquet")
        if not os.path.exists(path):
            print(f"  {os.path.basename(path)} missing; cannot verify completeness",
                  file=sys.stderr)
            return 0
        t = pq.read_table(path, columns=["username", "n_games"])
        for user, n in zip(t.column("username").to_pylist(),
                           t.column("n_games").to_pylist()):
            expected[user] = expected.get(user, 0) + n

    delivered: Counter = Counter()
    for path in sorted(glob.glob(os.path.join(out_dir, "games", "*.parquet"))):
        t = pq.read_table(path, columns=["white_player_id", "black_player_id"])
        delivered.update(t.column("white_player_id").to_pylist())
        delivered.update(t.column("black_player_id").to_pylist())

    players = pq.read_table(os.path.join(out_dir, "players.parquet"))
    short = 0
    missing_games = 0
    cohort_n = 0
    for pid, user, cohort in zip(players.column("player_id").to_pylist(),
                                 players.column("username").to_pylist(),
                                 players.column("is_cohort").to_pylist()):
        if not cohort:
            continue
        cohort_n += 1
        want = expected.get(user, 0)
        got = delivered.get(pid, 0)
        if got < want:
            short += 1
            missing_games += want - got
    print(f"\ncohort completeness ({cohort_n:,} players flagged is_cohort = TRUE):")
    if short:
        print(f"  {short:,} players are missing {missing_games:,} games between them"
              f"  INCOMPLETE - is_cohort = TRUE is not true for these players")
    else:
        print("  every cohort player's delivered game count equals their census "
              "count  OK")
    return short


def check_first_game_month(out_dir: str, truncated: bool = False) -> None:
    """The invariant the whole census pass exists to produce.

    For a cohort player we keep every game, so their earliest delivered game IS
    their first game of the year and `first_game_month` must agree with it. For an
    opponent we kept only their games against cohort members, so their true first
    game is usually earlier than anything we delivered -- that gap is the
    partially-observed-dimension trap, and it is worth quantifying for the docs.

    Direction is what separates a bug from an artifact. A delivered game EARLIER
    than first_game_month is always wrong: the census claims to have seen every
    game, so nothing can predate it. A cohort player whose delivered games all
    start later is only possible if the parse did not see the whole month, which
    is exactly what --max-games does.
    """
    players = pq.read_table(os.path.join(out_dir, "players.parquet"))
    is_cohort = dict(zip(players.column("player_id").to_pylist(),
                         players.column("is_cohort").to_pylist()))
    first_month = dict(zip(players.column("player_id").to_pylist(),
                           players.column("first_game_month").to_pylist()))

    earliest: dict[int, date] = {}
    for path in sorted(glob.glob(os.path.join(out_dir, "games", "*.parquet"))):
        t = pq.read_table(path, columns=["white_player_id", "black_player_id",
                                         "played_at"])
        played = [d.date() for d in t.column("played_at").to_pylist()]
        for col in ("white_player_id", "black_player_id"):
            for pid, day in zip(t.column(col).to_pylist(), played):
                have = earliest.get(pid)
                if have is None or day < have:
                    earliest[pid] = day

    cohort_n = cohort_late = opp_n = opp_late = before = 0
    for pid, day in earliest.items():
        expected = first_month.get(pid)
        if expected is None:
            continue
        seen = day.replace(day=1)
        if seen < expected:
            before += 1
        if is_cohort.get(pid):
            cohort_n += 1
            cohort_late += seen > expected
        else:
            opp_n += 1
            opp_late += seen > expected

    print("\nfirst_game_month vs earliest delivered game:")
    print(f"  delivered BEFORE first_game_month: {before:,}  "
          f"{'OK' if before == 0 else 'BUG - the census missed games'}")
    verdict = ("expected, --max-games truncated the months" if truncated
               else "OK" if cohort_late == 0 else
               "BUG - a cohort history is incomplete")
    print(f"  is_cohort TRUE : {cohort_n:,} players, {cohort_late:,} start later "
          f"than the census says  ({verdict})")
    print(f"  is_cohort FALSE: {opp_n:,} players, {opp_late:,} "
          f"({100*opp_late/max(opp_n,1):.1f}%) have a first_game_month earlier than "
          f"any game we delivered - the partially-observed trap")


def check_moves(out_dir: str, expected_plies: int) -> None:
    files = sorted(glob.glob(os.path.join(out_dir, "moves", "*.parquet")))
    if not files:
        print("no moves files found; skipping move checks", file=sys.stderr)
        return
    rows = clock_nulls = 0
    for path in files:
        md = pq.ParquetFile(path).metadata
        rows += md.num_rows
        col = md.schema.names.index("clock_seconds")
        for rg in range(md.num_row_groups):
            stats = md.row_group(rg).column(col).statistics
            if stats is not None:
                clock_nulls += stats.null_count
    print(f"\nmoves/: {rows:,} rows in {len(files)} file(s)")
    print(f"  SUM(games.ply_count) = {expected_plies:,}  "
          f"{'OK' if rows == expected_plies else 'MISMATCH'}")

    # Clocks are absent from correspondence games always, and from every game in a
    # pre-April DUMP -- which is not the same as a pre-April played_at. Lichess
    # splits dumps by when a game finished, so games that started 2017-03-31 and
    # finished after midnight UTC sit in the April dump and do carry clocks. The
    # finish time is not a column we have, so that one day is a grey zone and the
    # null count is bounded rather than exact.
    lo = hi = grey = 0
    for path in sorted(glob.glob(os.path.join(out_dir, "games", "*.parquet"))):
        t = pq.read_table(path, columns=["played_at", "speed_category", "ply_count"])
        day = pc.cast(t.column("played_at"), pa.date32())
        corr = pc.fill_null(pc.equal(t.column("speed_category"), "Correspondence"),
                            False)
        plies = t.column("ply_count")
        certain = pc.or_(corr, pc.less(day, pa.scalar(GREY_DAY, pa.date32())))
        lo += pc.sum(pc.if_else(certain, plies, 0)).as_py() or 0
        maybe = pc.and_(pc.equal(day, pa.scalar(GREY_DAY, pa.date32())),
                        pc.invert(corr))
        grey += pc.sum(pc.if_else(maybe, plies, 0)).as_py() or 0
    hi = lo + grey
    ok = lo <= clock_nulls <= hi
    print(f"  clock_seconds NULL = {clock_nulls:,} "
          f"({100*clock_nulls/max(rows,1):.2f}%); expected {lo:,}..{hi:,}  "
          f"{'OK' if ok else 'MISMATCH'}")
    print(f"    ({grey:,} plies are on {GREY_DAY}, where coverage depends on which "
          f"dump the game finished in)")


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #

def main() -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--work-dir", default="data/work")
    ap.add_argument("--out-dir", default=None,
                    help="defaults to whatever build_dataset.py recorded")
    ap.add_argument("--census-dir", default=None)
    ap.add_argument("--cohort-fraction", type=float, default=None,
                    help="defaults to whatever build_dataset.py recorded")
    args = ap.parse_args()

    config_path = os.path.join(args.work_dir, RUN_CONFIG)
    config: dict = {}
    if os.path.exists(config_path):
        with open(config_path, encoding="utf-8") as fh:
            config = json.load(fh)
    elif args.cohort_fraction is None:
        print(f"missing {config_path}; run prep/build_dataset.py first, or pass "
              f"--cohort-fraction and --census-dir", file=sys.stderr)
        return 2

    out_dir = args.out_dir or config.get("out_dir", "data/out")
    census_dir = args.census_dir or config.get("census_dir", "data/census")
    fraction = args.cohort_fraction or config.get("cohort_fraction")
    if fraction is None:
        print("no --cohort-fraction available; is_cohort cannot be set",
              file=sys.stderr)
        return 2

    work_files = sorted(glob.glob(os.path.join(args.work_dir, "games_*.parquet")))
    if not work_files:
        print(f"no games_*.parquet in {args.work_dir}; run prep/build_dataset.py "
              f"first", file=sys.stderr)
        return 2

    os.makedirs(out_dir, exist_ok=True)
    print(f"finalizing {len(work_files)} month(s) at --cohort-fraction {fraction}\n")
    openings = build_openings(work_files, out_dir)
    referenced, _, plies = write_games(work_files, out_dir, openings)
    write_players(census_dir, out_dir, referenced, fraction)
    truncated = bool(config.get("max_games"))
    short = check_cohort_complete(census_dir, out_dir,
                                  config.get("months") or [])
    check_first_game_month(out_dir, truncated=truncated)
    check_moves(out_dir, plies)

    total = 0
    print()
    for pattern in ("players.parquet", "openings.parquet", "games/*.parquet",
                    "moves/*.parquet"):
        paths = glob.glob(os.path.join(out_dir, pattern))
        size = sum(os.path.getsize(p) for p in paths)
        total += size
        print(f"{pattern:18} {len(paths):>3} file(s) {size/1e6:>10,.1f} MB")
    print(f"{'TOTAL':18} {'':>3}         {total/1e6:>10,.1f} MB  -> {out_dir}")

    if short and not truncated:
        print(f"\nFAILED: {short:,} players are flagged is_cohort = TRUE without a "
              f"complete history. Every downstream per-player model trusts that "
              f"flag. Re-run build_dataset.py over the full window before loading "
              f"this into Snowflake.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
