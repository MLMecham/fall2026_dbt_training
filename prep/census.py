#!/usr/bin/env python3
"""
census.py — scan every game of the year without replaying any of it.

Step 1 of 3:

    census.py         scan all 12 months, build the player index   (~12 min)
    build_dataset.py  replay the kept games, month per process     (~3 h)
    finalize.py       assemble players + openings, finish games    (~5 min)

Two output columns need a whole-year view, which is why a pass over games we will
never keep has to happen before the parallel parse can write final ids:

  * `players.first_game_month` must be accurate for EVERY player, including the
    ~94% who are in the data only because they faced a cohort member. Their first
    game is usually one we discard, so it is observable only here. That is what
    makes the column genuine sampling metadata rather than something students
    could derive for themselves.
  * `player_id` must be globally consistent, and the 12 month processes in step 2
    run independently. Assigning ids here lets each of them write final ids with
    no merge pass afterwards.

Player titles are collected here too (latest non-null wins) — same reason, it is a
max over the whole year. Openings are NOT collected here: step 2 writes the ECO
code and name into `games` and step 3 assigns the ids, which keeps `openings` free
of pairs that no kept game references.

Ids are assigned APPEND-ONLY. An existing player_index.parquet keeps every id it
has already handed out and only unseen usernames get new ones, so re-running the
census — after a re-download, or to add months later — cannot renumber players
already loaded into Snowflake.

`is_cohort` is deliberately absent from the index: membership is a pure hash of
the username, so the index is independent of --cohort-fraction and needs no
rebuild when the fraction changes.

    uv run python prep/census.py                    # all 12 months, 12 processes
    uv run python prep/census.py --jobs 6
    uv run python prep/census.py --report-only      # re-report from existing output

Output lands in data/census/, which build_dataset.py reads by default.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import time
from datetime import date
from multiprocessing import Pool

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import (BULK_SALT, ORD_BASE, default_months, in_window,  # noqa: E402
                    iter_blocks, month_path, stable_unit)

WHITE_RE = re.compile(r'\[White "([^"]*)"\]')
BLACK_RE = re.compile(r'\[Black "([^"]*)"\]')
DATE_RE = re.compile(r'\[UTCDate "(\d+)\.(\d+)\.(\d+)"\]')
WTITLE_RE = re.compile(r'\[WhiteTitle "([^"]*)"\]')
BTITLE_RE = re.compile(r'\[BlackTitle "([^"]*)"\]')

# One dict entry per username costs ~150 B and there are ~900k of them, so the
# game count and the earliest date share a single packed int.
SCALE = 1_000_000

PLAYER_INDEX = "player_index.parquet"

# 337 B of Parquet per kept game before April (no clocks) and 428 B after;
# Jan-Mar is 21.75% of the year's games. Used only by the sizing report.
BYTES_PER_KEPT_GAME = 0.2175 * 337 + 0.7825 * 428
PLIES_PER_KEPT_GAME = 68.3


# --------------------------------------------------------------------------- #
# Per-month scan (one process each)
# --------------------------------------------------------------------------- #

def census_month(args: tuple[str, str, str]) -> dict:
    month, input_dir, output_dir = args
    path = month_path(input_dir, month)
    started = time.perf_counter()

    acc: dict[str, int] = {}                   # user -> count * SCALE + earliest
    titles: dict[str, tuple[int, str]] = {}    # user -> (latest ordinal, title)
    games = kept = dropped = headerless = 0

    for block in iter_blocks(path):
        wm, bm = WHITE_RE.search(block), BLACK_RE.search(block)
        if not wm or not bm:
            headerless += 1
            continue
        games += 1

        dm = DATE_RE.search(block)
        if dm:
            y, mo, d = (int(x) for x in dm.groups())
            try:
                o = date(y, mo, d).toordinal()
            except ValueError:
                o = 0
        else:
            o = 0
        if not in_window(o):
            dropped += 1
            continue
        kept += 1
        o -= ORD_BASE

        white, black = wm.group(1), bm.group(1)
        for user in (white, black):
            prev = acc.get(user)
            if prev is None:
                acc[user] = SCALE + o
            else:
                count, first = divmod(prev, SCALE)
                acc[user] = (count + 1) * SCALE + (o if o < first else first)

        # Titles sit on ~0.5% of games. The substring test keeps two more regexes
        # off the other 99.5% of 148M blocks.
        if 'Title "' in block:
            for rx, user in ((WTITLE_RE, white), (BTITLE_RE, black)):
                tm = rx.search(block)
                if tm:
                    have = titles.get(user)
                    if have is None or o >= have[0]:
                        titles[user] = (o, tm.group(1))

    users = list(acc)
    counts = [0] * len(users)
    firsts = [0] * len(users)
    for i, user in enumerate(users):
        counts[i], firsts[i] = divmod(acc[user], SCALE)

    os.makedirs(output_dir, exist_ok=True)
    pq.write_table(
        pa.table({"username": pa.array(users, pa.string()),
                  "n_games": pa.array(counts, pa.int32()),
                  "first_ord": pa.array(firsts, pa.int32())}),
        os.path.join(output_dir, f"users_{month}.parquet"), compression="zstd")
    titled = list(titles)
    pq.write_table(
        pa.table({"username": pa.array(titled, pa.string()),
                  "title": pa.array([titles[u][1] for u in titled], pa.string()),
                  "last_ord": pa.array([titles[u][0] for u in titled], pa.int32())}),
        os.path.join(output_dir, f"titles_{month}.parquet"), compression="zstd")

    return {"month": month, "games": games, "in_window": kept, "dropped": dropped,
            "headerless": headerless, "users": len(users), "titled": len(titles),
            "seconds": time.perf_counter() - started}


# --------------------------------------------------------------------------- #
# Merge -> the player index every month process reads
# --------------------------------------------------------------------------- #

def collect_first_seen(months: list[str], census_dir: str) -> dict[str, int]:
    first: dict[str, int] = {}
    for month in months:
        t = pq.read_table(os.path.join(census_dir, f"users_{month}.parquet"),
                          columns=["username", "first_ord"])
        for user, o in zip(t.column("username").to_pylist(),
                           t.column("first_ord").to_pylist()):
            have = first.get(user)
            if have is None or o < have:
                first[user] = o
    return first


def collect_titles(months: list[str], census_dir: str) -> dict[str, str]:
    latest: dict[str, tuple[int, str]] = {}
    for month in months:
        path = os.path.join(census_dir, f"titles_{month}.parquet")
        if not os.path.exists(path):
            continue
        t = pq.read_table(path)
        for user, ttl, o in zip(t.column("username").to_pylist(),
                                t.column("title").to_pylist(),
                                t.column("last_ord").to_pylist()):
            have = latest.get(user)
            if have is None or o >= have[0]:
                latest[user] = (o, ttl)
    return {u: v[1] for u, v in latest.items()}


def build_player_index(months: list[str], census_dir: str) -> dict:
    """One row per username in the window, with a stable global id.

    New usernames are appended after every id already in the file. Within an
    append the order is (first game, username), so a fresh build numbers players
    roughly in arrival order the way an application's own key would, while a
    re-run or an added month cannot renumber anyone.
    """
    first = collect_first_seen(months, census_dir)
    titles = collect_titles(months, census_dir)
    month_of = {u: date.fromordinal(o + ORD_BASE).replace(day=1)
                for u, o in first.items()}

    # Carry an existing index forward whole. A username this run didn't scan
    # keeps its id, month and title; a username it did scan keeps its id and
    # takes the EARLIER of the two months, so scanning an added month can only
    # move first_game_month backwards -- never renumber, never forget.
    assigned: dict[str, int] = {}
    next_id = 1
    path = os.path.join(census_dir, PLAYER_INDEX)
    if os.path.exists(path):
        old = pq.read_table(path)
        for pid, user, m, ttl in zip(old.column("player_id").to_pylist(),
                                     old.column("username").to_pylist(),
                                     old.column("first_game_month").to_pylist(),
                                     old.column("title").to_pylist()):
            assigned[user] = pid
            if user not in month_of or m < month_of[user]:
                month_of[user] = m
            if ttl is not None and user not in titles:
                titles[user] = ttl
        if assigned:
            next_id = max(assigned.values()) + 1

    fresh = sorted((u for u in first if u not in assigned),
                   key=lambda u: (first[u], u))
    for user in fresh:
        assigned[user] = next_id
        next_id += 1

    rows = sorted((pid, u) for u, pid in assigned.items())
    names = [u for _, u in rows]
    pq.write_table(
        pa.table({"player_id": pa.array([pid for pid, _ in rows], pa.int64()),
                  "username": pa.array(names, pa.string()),
                  "first_game_month": pa.array([month_of[u] for u in names],
                                               pa.date32()),
                  "title": pa.array([titles.get(u) for u in names], pa.string())}),
        path, compression="zstd")
    return {"players": len(names), "new": len(fresh),
            "titled": sum(1 for u in names if u in titles)}


# --------------------------------------------------------------------------- #
# Sizing report — what each --cohort-fraction would cost
# --------------------------------------------------------------------------- #

def report_fractions(census_dir: str, months: list[str], fractions: list[float]) -> None:
    t = pq.read_table(os.path.join(census_dir, PLAYER_INDEX),
                      columns=["username", "first_game_month"])
    users = t.column("username").to_pylist()
    firsts = [d.strftime("%Y-%m") for d in t.column("first_game_month").to_pylist()]
    unit = [stable_unit(u, BULK_SALT) for u in users]

    slots: dict[str, int] = {}
    total_slots = 0
    for month in months:
        m = pq.read_table(os.path.join(census_dir, f"users_{month}.parquet"),
                          columns=["username", "n_games"])
        for user, n in zip(m.column("username").to_pylist(),
                           m.column("n_games").to_pylist()):
            slots[user] = slots.get(user, 0) + n
            total_slots += n
    print(f"\n{total_slots // 2:,} games in the window; {len(users):,} players")

    print("\n fraction   cohort   cohort    est kept   est move      est   "
          "new cohort players/mo")
    print("           players    slots       games       rows  parquet   "
          "    min ...     max (Feb-Dec)")
    for f in fractions:
        members = [i for i, u in enumerate(unit) if u < f]
        cohort_slots = sum(slots[users[i]] for i in members)
        share = cohort_slots / total_slots if total_slots else 0.0
        # A cohort-vs-cohort game appears in both players' slot counts. That is
        # the only double count, and it happens at the cohort's own slot rate.
        kept = cohort_slots / (1 + share)
        per_month: dict[str, int] = {}
        for i in members:
            per_month[firsts[i]] = per_month.get(firsts[i], 0) + 1
        later = [v for k, v in per_month.items() if k != "2017-01"] or [0]
        print(f" {f:<8.3f} {len(members):>8,} {100*share:>7.3f}% {kept/1e6:>10.2f}M"
              f" {kept*PLIES_PER_KEPT_GAME/1e6:>10.0f}M"
              f" {kept*BYTES_PER_KEPT_GAME/1e9:>6.2f} GB"
              f" {min(later):>8,} ... {max(later):>7,}")


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #

def main() -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input-dir", default="data/raw")
    ap.add_argument("--output-dir", default="data/census")
    ap.add_argument("--months", nargs="+", default=default_months())
    ap.add_argument("--jobs", type=int, default=12,
                    help="months scanned concurrently; ~250 MB of RAM each")
    ap.add_argument("--report-only", action="store_true",
                    help="skip scanning; rebuild the index and report from existing output")
    ap.add_argument("--fractions", nargs="+", type=float,
                    default=[0.005, 0.01, 0.02, 0.03, 0.05, 0.09],
                    help="--cohort-fraction values to size in the report")
    args = ap.parse_args()

    os.makedirs(args.output_dir, exist_ok=True)
    started = time.perf_counter()

    if not args.report_only:
        missing = [m for m in args.months
                   if not os.path.exists(month_path(args.input_dir, m))]
        if missing:
            print(f"missing months: {' '.join(missing)}\n  fetch them first:  uv run "
                  f"python prep/download_months.py --months {' '.join(missing)}",
                  file=sys.stderr)
            return 2

        work = [(m, args.input_dir, args.output_dir) for m in args.months]
        games = kept = dropped = 0
        with Pool(min(args.jobs, len(work))) as pool:
            for r in pool.imap_unordered(census_month, work):
                games += r["games"]
                kept += r["in_window"]
                dropped += r["dropped"]
                print(f"{r['month']}  games {r['games']:>12,}  in-window "
                      f"{r['in_window']:>12,}  dropped {r['dropped']:>6,}  users "
                      f"{r['users']:>9,}  titled {r['titled']:>5,}  "
                      f"{r['seconds']/60:>5.1f} min", flush=True)
        print(f"\nscanned {games:,} games: {kept:,} in the 2017 window, "
              f"{dropped:,} dropped as out-of-window")

    stats = build_player_index(args.months, args.output_dir)
    print(f"{PLAYER_INDEX}: {stats['players']:,} usernames "
          f"({stats['new']:,} newly numbered, {stats['titled']:,} titled)")

    report_fractions(args.output_dir, args.months, args.fractions)
    print(f"\n{(time.perf_counter() - started)/60:.1f} min -> {args.output_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
