#!/usr/bin/env python3
"""
build_dataset.py — replay the kept games into the `games` and `moves` tables.

Step 2 of 3 (see prep/README.md):

    census.py         scan all 12 months, build the player index   (~12 min)
    build_dataset.py  replay the kept games, month per process     (~3 h)
    finalize.py       assemble players + openings, finish games    (~5 min)

Each month is an independent process. That is possible because census.py has
already resolved everything that needs a whole-year view — `player_id`,
`first_game_month`, titles — so a month process only ever has to reason about the
single game in front of it.

Why the run is shaped this way, measured on this data:

  * Slicing and header-filtering 148M games costs 14 us each (69,400 games/s).
    Replaying one kept game costs 5.19 ms — 370x more. So essentially the whole
    runtime is board replay, and replay is per-game independent, which is why
    parallelism is the only lever that matters. A streaming chess.pgn Visitor
    instead of the game-tree walk was benchmarked at 1.05x; there is no
    algorithmic win to be had inside python-chess.
  * Keep a game if EITHER player is in the cohort -> cohort players get COMPLETE
    histories (rating continuity / SCD2), which necessarily pulls in partially
    observed opponents, flagged is_cohort = FALSE by finalize.py.
  * Cohort membership is a stable hash of the username, so it is identical in
    every month with no coordination. The census hands us the full username
    universe, so the whole cohort is resolved into a set up front and the keep
    decision is two set lookups rather than two hashes per game.

    uv run python prep/build_dataset.py                       # all 12, 12 procs
    uv run python prep/build_dataset.py --months 2017-07 --jobs 1
    uv run python prep/build_dataset.py --cohort-min 0.03 --cohort-fraction 0.09

That last form is a top-up run. Membership is a hash threshold, so raising the
fraction only ever ADDS players; --cohort-min keeps the games an earlier run
already wrote from being written twice.

`games` lands in --work-dir carrying `eco_code` and `opening_name` as text;
finalize.py turns those into `opening_id`. `moves` is written straight to its
final home because nothing in it needs remapping.
"""

from __future__ import annotations

import argparse
import io
import json
import os
import re
import sys
import time
from datetime import datetime
from multiprocessing import Pool

import chess
import chess.pgn
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import (BULK_SALT, default_months, in_window, iter_blocks,  # noqa: E402
                    month_path, stable_unit)

# --------------------------------------------------------------------------- #
# Constants
# --------------------------------------------------------------------------- #

PIECE_VALUES = {
    chess.PAWN: 1,
    chess.KNIGHT: 3,
    chess.BISHOP: 3,
    chess.ROOK: 5,
    chess.QUEEN: 9,
    chess.KING: 0,
}

CLK_RE = re.compile(r"\[%clk\s+(\d+):(\d+):(\d+)(?:\.\d+)?\]")

# Event has two shapes; the speed is always the word right after "Rated":
#   Rated Blitz game
#   Rated Blitz tournament https://lichess.org/tournament/cp716zap
# Matching only the `game` form silently NULLs speed_category for every arena
# tournament game -- ~18% of 2017.
EVENT_RE = re.compile(r"Rated\s+([A-Za-z]+)\s+(?:game|tournament)")
TOURNEY_RE = re.compile(r"lichess\.org/tournament/([A-Za-z0-9]+)")
WHITE_RE = re.compile(r'\[White "([^"]*)"\]')
BLACK_RE = re.compile(r'\[Black "([^"]*)"\]')

RUN_CONFIG = "run_config.json"

# ~5.78 B/row compressed, so 30M rows is ~175 MB -- inside Snowflake's 100-250 MB
# sweet spot for COPY INTO parallelism. One 3.3 GB moves.parquet would load
# through a single thread.
MOVES_ROWS_PER_FILE = 30_000_000
BATCH_ROWS = 500_000


GAMES_WORK_SCHEMA = pa.schema(
    [
        ("game_id", pa.string()),
        ("white_player_id", pa.int64()),
        ("black_player_id", pa.int64()),
        ("result", pa.string()),
        ("white_elo", pa.int32()),
        ("black_elo", pa.int32()),
        ("white_rating_diff", pa.int32()),
        ("black_rating_diff", pa.int32()),
        # Microseconds, not seconds -- see the note in finalize.py's GAMES_SCHEMA.
        ("played_at", pa.timestamp("us")),
        ("eco_code", pa.string()),          # finalize.py -> opening_id
        ("opening_name", pa.string()),      # finalize.py -> opening_id
        ("time_control", pa.string()),
        ("speed_category", pa.string()),
        ("termination", pa.string()),
        ("tournament_id", pa.string()),
        ("ply_count", pa.int32()),
    ]
)

MOVES_SCHEMA = pa.schema(
    [
        ("game_id", pa.string()),
        ("ply_number", pa.int32()),
        ("move_number", pa.int32()),
        ("color", pa.string()),
        ("san", pa.string()),
        ("piece_moved", pa.string()),
        ("from_square", pa.string()),
        ("to_square", pa.string()),
        ("is_capture", pa.bool_()),
        ("piece_captured", pa.string()),
        ("is_check", pa.bool_()),
        ("is_checkmate", pa.bool_()),
        ("is_castle", pa.bool_()),
        ("castle_side", pa.string()),
        ("is_en_passant", pa.bool_()),
        ("promotion_piece", pa.string()),
        ("clock_seconds", pa.int32()),
        ("material_balance_after", pa.int32()),
    ]
)


# --------------------------------------------------------------------------- #
# PGN header parsing helpers
# --------------------------------------------------------------------------- #

def clean(value: str | None) -> str | None:
    """Lichess writes "?" for values it doesn't have; that means NULL, not "?".

    ECO and Opening are "?" on the ~0.3% of games too short to classify. Passing
    the literal through would put a junk ('?', '?') row in the openings table and
    leave games.opening_id with no NULLs at all.
    """
    return None if value in (None, "", "?", "-") else value


def parse_int(value: str | None) -> int | None:
    if value is None or value in ("", "?", "-"):
        return None
    try:
        return int(value.replace("+", ""))
    except ValueError:
        return None


def parse_played_at(headers) -> datetime | None:
    d, t = headers.get("UTCDate"), headers.get("UTCTime")
    if not d or not t:
        return None
    try:
        return datetime.strptime(f"{d} {t}", "%Y.%m.%d %H:%M:%S")
    except ValueError:
        return None


def parse_clock_seconds(comment: str) -> int | None:
    m = CLK_RE.search(comment or "")
    if not m:
        return None
    h, mm, ss = (int(x) for x in m.groups())
    return h * 3600 + mm * 60 + ss


def game_slug(headers) -> str | None:
    """The Site header is uniformly https://lichess.org/<slug>; the slug is the
    natural key, and 'https://lichess.org/' || game_id rebuilds the URL. Note the
    slug is case-sensitive mixed case (3cp0OFE6), so it must not be upper-cased."""
    site = headers.get("Site", "")
    return site.rstrip("/").rsplit("/", 1)[-1] if site else None


# --------------------------------------------------------------------------- #
# Move replay -> per-ply rows + ply_count
# --------------------------------------------------------------------------- #

def replay_game(game, game_id: str) -> tuple[list[tuple], int]:
    """Walk the mainline, emitting one tuple per ply in MOVES_SCHEMA order.

    Rows are tuples rather than dicts: at 593M of them the per-row dict overhead
    is real, and the writer wants columns anyway. Material is white-POV.
    """
    board = game.board()
    balance = 0
    rows: list[tuple] = []
    ply = 0
    node = game

    while node.variations:
        next_node = node.variations[0]
        move = next_node.move
        if move is None:
            break

        mover_white = board.turn == chess.WHITE
        sign = 1 if mover_white else -1

        piece = board.piece_at(move.from_square)
        piece_moved = piece.symbol().upper() if piece else None

        is_ep = board.is_en_passant(move)
        is_capture = board.is_capture(move)
        piece_captured = None
        if is_ep:
            piece_captured = "P"
            balance += sign * PIECE_VALUES[chess.PAWN]
        elif is_capture:
            captured = board.piece_at(move.to_square)
            if captured is not None:
                piece_captured = captured.symbol().upper()
                balance += sign * PIECE_VALUES[captured.piece_type]

        if move.promotion:
            balance += sign * (PIECE_VALUES[move.promotion] - PIECE_VALUES[chess.PAWN])

        is_castle = board.is_castling(move)
        castle_side = None
        if is_castle:
            castle_side = "kingside" if board.is_kingside_castling(move) else "queenside"

        san = board.san(move)                       # before push
        move_number = board.fullmove_number
        color = "white" if mover_white else "black"

        board.push(move)                            # advance

        ply += 1
        rows.append((
            game_id,
            ply,
            move_number,
            color,
            san,
            piece_moved,
            chess.square_name(move.from_square),
            chess.square_name(move.to_square),
            bool(is_capture),
            piece_captured,
            board.is_check(),
            board.is_checkmate(),
            bool(is_castle),
            castle_side,
            bool(is_ep),
            chess.piece_symbol(move.promotion).upper() if move.promotion else None,
            parse_clock_seconds(next_node.comment),
            balance,
        ))

        node = next_node

    return rows, ply


# --------------------------------------------------------------------------- #
# Parquet writer: batches columns, rolls files at a Snowflake-friendly size
# --------------------------------------------------------------------------- #

class RollingWriter:
    def __init__(self, directory: str, stem: str, schema: pa.Schema,
                 batch_rows: int = BATCH_ROWS, max_rows: int = 0):
        os.makedirs(directory, exist_ok=True)
        self.directory = directory
        self.stem = stem
        self.schema = schema
        self.batch_rows = batch_rows
        self.max_rows = max_rows          # 0 = one file, never roll
        self.buf: list[tuple] = []
        self.writer: pq.ParquetWriter | None = None
        self.seq = 0
        self.rows_in_file = 0
        self.total = 0
        self.files: list[str] = []

    def _open(self) -> None:
        name = (f"{self.stem}.parquet" if self.max_rows == 0
                else f"{self.stem}-{self.seq:03d}.parquet")
        path = os.path.join(self.directory, name)
        self.writer = pq.ParquetWriter(path, self.schema, compression="zstd")
        self.files.append(path)
        self.rows_in_file = 0

    def add(self, row: tuple) -> None:
        self.buf.append(row)
        if len(self.buf) >= self.batch_rows:
            self.flush()

    def extend(self, rows: list[tuple]) -> None:
        self.buf.extend(rows)
        if len(self.buf) >= self.batch_rows:
            self.flush()

    def flush(self) -> None:
        if not self.buf:
            return
        if self.writer is None:
            self._open()
        cols = list(zip(*self.buf))
        self.writer.write_table(pa.Table.from_arrays(
            [pa.array(cols[i], type=f.type) for i, f in enumerate(self.schema)],
            schema=self.schema))
        self.rows_in_file += len(self.buf)
        self.total += len(self.buf)
        self.buf.clear()
        if self.max_rows and self.rows_in_file >= self.max_rows:
            self.writer.close()
            self.writer = None
            self.seq += 1

    def close(self) -> None:
        self.flush()
        if self.writer is not None:
            self.writer.close()
            self.writer = None


# --------------------------------------------------------------------------- #
# One month, one process
# --------------------------------------------------------------------------- #

def load_cohort(census_dir: str, fraction: float, minimum: float) -> tuple[dict, set, set]:
    """player_id per username, plus the cohort as sets.

    Resolving membership into sets here means the hot loop does two set lookups
    per game instead of two blake2b hashes -- 296M hashes saved over the year.
    """
    path = os.path.join(census_dir, "player_index.parquet")
    if not os.path.exists(path):
        raise SystemExit(f"missing {path}\n  run prep/census.py first")
    t = pq.read_table(path, columns=["player_id", "username"])
    ids = dict(zip(t.column("username").to_pylist(), t.column("player_id").to_pylist()))
    cohort, already = set(), set()
    for user in ids:
        u = stable_unit(user, BULK_SALT)
        if u < fraction:
            if u < minimum:
                already.add(user)      # an earlier run already wrote these games
            else:
                cohort.add(user)
    return ids, cohort, already


def parse_month(job: dict) -> dict:
    month = job["month"]
    path = month_path(job["input_dir"], month)
    started = time.perf_counter()

    player_id, cohort, already = load_cohort(
        job["census_dir"], job["cohort_fraction"], job["cohort_min"])

    # A month holds ~720k kept games but ~49M move rows, so the games buffer is
    # kept small: 12 processes each sitting on a 500k-row buffer of both would be
    # several GB of Python objects for no gain.
    games_writer = RollingWriter(job["work_dir"], f"games_{month}",
                                 GAMES_WORK_SCHEMA, batch_rows=100_000)
    moves_writer = RollingWriter(os.path.join(job["out_dir"], "moves"),
                                 f"moves_{month}", MOVES_SCHEMA,
                                 max_rows=job["moves_rows_per_file"])

    scanned = kept = unparsed = out_of_window = 0
    for block in iter_blocks(path):
        scanned += 1
        if job["max_games"] and scanned > job["max_games"]:
            break
        if job["progress_every"] and scanned % job["progress_every"] == 0:
            print(f"  [{month}] scanned {scanned:,}  kept {kept:,}", flush=True)

        # Cheap header peek: just the two usernames, no movetext parsing.
        wm, bm = WHITE_RE.search(block), BLACK_RE.search(block)
        if not wm or not bm:
            continue
        white, black = wm.group(1), bm.group(1)

        if not (white in cohort or black in cohort):
            continue                          # discard: movetext never parsed
        if white in already or black in already:
            continue                          # a previous run wrote this game

        # Kept: now pay for the full parse + board replay.
        game = chess.pgn.read_game(io.StringIO(block))
        if game is None:
            unparsed += 1
            continue
        h = game.headers
        game_id = game_slug(h)
        played_at = parse_played_at(h)
        if not game_id or played_at is None:
            unparsed += 1
            continue
        # The window filter has to match census.py exactly, or first_game_month
        # stops equalling MIN(played_at) for cohort players.
        if not in_window(played_at.date().toordinal()):
            out_of_window += 1
            continue

        move_rows, ply_count = replay_game(game, game_id)
        event = h.get("Event", "")
        speed = EVENT_RE.search(event)
        tourney = TOURNEY_RE.search(event)

        games_writer.add((
            game_id,
            player_id[white],
            player_id[black],
            h.get("Result"),
            parse_int(h.get("WhiteElo")),
            parse_int(h.get("BlackElo")),
            parse_int(h.get("WhiteRatingDiff")),
            parse_int(h.get("BlackRatingDiff")),
            played_at,
            clean(h.get("ECO")),
            clean(h.get("Opening")),
            h.get("TimeControl"),
            speed.group(1) if speed else None,
            h.get("Termination"),
            tourney.group(1) if tourney else None,
            ply_count,
        ))
        moves_writer.extend(move_rows)
        kept += 1

    games_writer.close()
    moves_writer.close()
    return {"month": month, "scanned": scanned, "kept": kept, "unparsed": unparsed,
            "out_of_window": out_of_window, "moves": moves_writer.total,
            "move_files": len(moves_writer.files),
            "seconds": time.perf_counter() - started}


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #

def main() -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input-dir", default="data/raw")
    ap.add_argument("--census-dir", default="data/census")
    ap.add_argument("--work-dir", default="data/work",
                    help="games parts land here until finalize.py assigns opening_id")
    ap.add_argument("--out-dir", default="data/out",
                    help="final tables; moves parts are written straight here")
    ap.add_argument("--months", nargs="+", default=default_months())
    ap.add_argument("--cohort-fraction", type=float, default=0.03,
                    help="fraction of players whose complete history we keep")
    ap.add_argument("--cohort-min", type=float, default=0.0,
                    help="skip players below this threshold; use for a top-up run "
                         "after an earlier --cohort-fraction has already been built")
    ap.add_argument("--jobs", type=int, default=12,
                    help="months parsed concurrently; ~400 MB of RAM each")
    ap.add_argument("--moves-rows-per-file", type=int, default=MOVES_ROWS_PER_FILE)
    ap.add_argument("--max-games", type=int, default=0,
                    help="stop after N games per month (0 = all); for dev runs")
    ap.add_argument("--progress-every", type=int, default=1_000_000)
    args = ap.parse_args()

    if not 0.0 <= args.cohort_min < args.cohort_fraction <= 1.0:
        print("need 0 <= --cohort-min < --cohort-fraction <= 1", file=sys.stderr)
        return 2
    missing = [m for m in args.months
               if not os.path.exists(month_path(args.input_dir, m))]
    if missing:
        print(f"missing months: {' '.join(missing)}\n  fetch them first:  uv run "
              f"python prep/download_months.py --months {' '.join(missing)}",
              file=sys.stderr)
        return 2

    os.makedirs(args.work_dir, exist_ok=True)
    os.makedirs(args.out_dir, exist_ok=True)
    # finalize.py reads this so it cannot disagree with the parse about the
    # fraction, which would put the wrong is_cohort flags on players.
    with open(os.path.join(args.work_dir, RUN_CONFIG), "w", encoding="utf-8") as fh:
        json.dump({"months": args.months, "cohort_fraction": args.cohort_fraction,
                   "cohort_min": args.cohort_min, "census_dir": args.census_dir,
                   "out_dir": args.out_dir, "max_games": args.max_games}, fh, indent=2)

    jobs = [{"month": m, "input_dir": args.input_dir, "census_dir": args.census_dir,
             "work_dir": args.work_dir, "out_dir": args.out_dir,
             "cohort_fraction": args.cohort_fraction, "cohort_min": args.cohort_min,
             "moves_rows_per_file": args.moves_rows_per_file,
             "max_games": args.max_games, "progress_every": args.progress_every}
            for m in args.months]

    started = time.perf_counter()
    scanned = kept = moves = dropped = 0
    if args.jobs > 1 and len(jobs) > 1:
        with Pool(min(args.jobs, len(jobs))) as pool:
            results = pool.imap_unordered(parse_month, jobs)
            for r in results:
                scanned += r["scanned"]; kept += r["kept"]; moves += r["moves"]
                dropped += r["out_of_window"]
                print(f"[{r['month']}] done. scanned {r['scanned']:>12,}  kept "
                      f"{r['kept']:>9,}  moves {r['moves']:>12,} in "
                      f"{r['move_files']} file(s)  {r['seconds']/60:>5.1f} min",
                      flush=True)
    else:
        for job in jobs:
            r = parse_month(job)
            scanned += r["scanned"]; kept += r["kept"]; moves += r["moves"]
            dropped += r["out_of_window"]
            print(f"[{r['month']}] done. scanned {r['scanned']:>12,}  kept "
                  f"{r['kept']:>9,}  moves {r['moves']:>12,}  "
                  f"{r['seconds']/60:>5.1f} min", flush=True)

    print(f"\nscanned {scanned:,}; kept {kept:,} games ({100*kept/max(scanned,1):.2f}%); "
          f"{moves:,} move rows ({moves/max(kept,1):.1f} plies/game); "
          f"{dropped:,} kept games dropped as out-of-window.\n"
          f"{(time.perf_counter() - started)/60:.1f} min\n"
          f"games parts -> {args.work_dir}\nmoves parts -> "
          f"{os.path.join(args.out_dir, 'moves')}\n\nnow run:  uv run python "
          f"prep/finalize.py")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
