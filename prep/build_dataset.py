#!/usr/bin/env python3
"""
build_dataset.py — instructor-side prep for the dbt chess training project.

Streams Lichess monthly PGN dumps (2017), samples a player cohort + a monthly
new-player panel, replays every kept game with python-chess (captures, checks,
castling, promotions, clocks, running material), and writes the four RAW tables
defined in docs/01_what_we_start_with.md:

    players.parquet   openings.parquet   games.parquet   moves.parquet

Design (see docs/01 + the chat that produced it):
  * ONE forward chronological pass over the months, so each player's
    `first_game_month` is observed accurately (even for opponents we mostly drop).
  * Keep a game if EITHER player is in the cohort -> cohort players get COMPLETE
    histories (rating continuity / SCD2), which necessarily pulls in partially-
    observed opponents (flagged is_cohort = FALSE).
  * Cohort membership is deterministic (stable hash of username), so no pre-scan
    and no second pass are needed. A small monthly new-player panel is added the
    first time a player appears (Feb-Dec; January is the window's censored edge).

This is a ONE-TIME offline job. Run month one first, measure the output, then
tune --cohort-fraction to hit your size target before committing to all 12.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import os
import re
import sys
import urllib.request
from datetime import date, datetime

import chess
import chess.pgn
import pyarrow as pa
import pyarrow.parquet as pq
import zstandard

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
EVENT_RE = re.compile(r"Rated\s+([A-Za-z]+)\s+game")
WHITE_RE = re.compile(r'\[White "([^"]*)"\]')
BLACK_RE = re.compile(r'\[Black "([^"]*)"\]')

LICHESS_URL = (
    "https://database.lichess.org/standard/"
    "lichess_db_standard_rated_{month}.pgn.zst"
)

# Lichess dumps are compressed with a large window; the decompressor must allow
# it or it raises "Frame requires too much memory".
ZSTD_MAX_WINDOW = 2 ** 31

# Salts keep the two membership hashes independent and stable across runs/months.
BULK_SALT = "bulk-cohort-v1"
PANEL_SALT = "new-player-panel-v1"


# --------------------------------------------------------------------------- #
# Stable hashing -> deterministic membership in [0, 1)
# --------------------------------------------------------------------------- #

def stable_unit(username: str, salt: str) -> float:
    """Deterministic value in [0, 1) for a username. NOT Python's salted hash()."""
    digest = hashlib.blake2b((salt + "|" + username).encode("utf-8"), digest_size=8)
    return int.from_bytes(digest.digest(), "big") / float(2 ** 64)


# --------------------------------------------------------------------------- #
# PGN header parsing helpers
# --------------------------------------------------------------------------- #

def parse_int(value: str | None) -> int | None:
    if value is None or value in ("", "?", "-"):
        return None
    try:
        return int(value.replace("+", ""))
    except ValueError:
        return None


def parse_played_at(headers) -> datetime | None:
    d = headers.get("UTCDate")
    t = headers.get("UTCTime")
    if not d or not t:
        return None
    try:
        return datetime.strptime(f"{d} {t}", "%Y.%m.%d %H:%M:%S")
    except ValueError:
        return None


def parse_speed(headers) -> str | None:
    m = EVENT_RE.search(headers.get("Event", ""))
    return m.group(1) if m else None


def parse_clock_seconds(comment: str) -> int | None:
    m = CLK_RE.search(comment or "")
    if not m:
        return None
    h, mm, ss = (int(x) for x in m.groups())
    return h * 3600 + mm * 60 + ss


def game_slug(headers) -> str | None:
    site = headers.get("Site", "")
    return site.rstrip("/").rsplit("/", 1)[-1] if site else None


# --------------------------------------------------------------------------- #
# Move replay -> per-ply rows + ply_count
# --------------------------------------------------------------------------- #

def replay_game(game, game_id: str) -> tuple[list[dict], int]:
    """Walk the mainline, emitting one row per ply. Material is white-POV."""
    board = game.board()
    balance = 0
    rows: list[dict] = []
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

        rows.append(
            {
                "game_id": game_id,
                "ply_number": ply + 1,
                "move_number": move_number,
                "color": color,
                "san": san,
                "piece_moved": piece_moved,
                "from_square": chess.square_name(move.from_square),
                "to_square": chess.square_name(move.to_square),
                "is_capture": bool(is_capture),
                "piece_captured": piece_captured,
                "is_check": board.is_check(),
                "is_checkmate": board.is_checkmate(),
                "is_castle": bool(is_castle),
                "castle_side": castle_side,
                "is_en_passant": bool(is_ep),
                "promotion_piece": (
                    chess.piece_symbol(move.promotion).upper() if move.promotion else None
                ),
                "clock_seconds": parse_clock_seconds(next_node.comment),
                "material_balance_after": balance,
            }
        )

        node = next_node
        ply += 1

    return rows, ply


# --------------------------------------------------------------------------- #
# Batched Parquet writer (keeps memory flat while streaming millions of rows)
# --------------------------------------------------------------------------- #

class BatchedWriter:
    def __init__(self, path: str, schema: pa.Schema, batch_size: int = 200_000):
        self.schema = schema
        self.batch_size = batch_size
        self.writer = pq.ParquetWriter(path, schema, compression="zstd")
        self.buf: list[dict] = []

    def add(self, row: dict) -> None:
        self.buf.append(row)
        if len(self.buf) >= self.batch_size:
            self.flush()

    def flush(self) -> None:
        if not self.buf:
            return
        cols = {name: [r.get(name) for r in self.buf] for name in self.schema.names}
        self.writer.write_table(pa.table(cols, schema=self.schema))
        self.buf.clear()

    def close(self) -> None:
        self.flush()
        self.writer.close()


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
# Source acquisition + streaming
# --------------------------------------------------------------------------- #

def month_path(input_dir: str, month: str) -> str:
    """Prefer the compressed dump; fall back to a plain .pgn (handy for testing)."""
    base = os.path.join(input_dir, f"lichess_db_standard_rated_{month}")
    zst, plain = base + ".pgn.zst", base + ".pgn"
    if os.path.exists(zst):
        return zst
    if os.path.exists(plain):
        return plain
    return zst


def download_month(input_dir: str, month: str) -> str:
    path = month_path(input_dir, month)
    if os.path.exists(path):
        return path
    os.makedirs(input_dir, exist_ok=True)
    url = LICHESS_URL.format(month=month)
    print(f"  downloading {url}", flush=True)
    tmp = path + ".part"
    with urllib.request.urlopen(url) as resp, open(tmp, "wb") as out:
        while chunk := resp.read(1 << 20):
            out.write(chunk)
    os.replace(tmp, path)
    return path


def _open_text(path: str):
    """Text stream over either a .pgn.zst (streamed) or a plain .pgn file."""
    if path.endswith(".zst"):
        dctx = zstandard.ZstdDecompressor(max_window_size=ZSTD_MAX_WINDOW)
        reader = dctx.stream_reader(open(path, "rb"))
        return io.TextIOWrapper(reader, encoding="utf-8", errors="replace")
    return open(path, "r", encoding="utf-8", errors="replace")


def iter_blocks(path: str):
    """Yield the raw text of each game (headers + movetext), streaming.

    A new game always begins with an `[Event ` line and movetext never does, so
    that boundary is all we need to slice games apart without parsing them.
    """
    text = _open_text(path)
    buf: list[str] = []
    try:
        for line in text:
            if line.startswith("[Event ") and buf:
                yield "".join(buf)
                buf = [line]
            else:
                buf.append(line)
        if buf:
            yield "".join(buf)
    finally:
        text.close()


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #

def default_months() -> list[str]:
    return [f"2017-{m:02d}" for m in range(1, 13)]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--input-dir", default="data/raw_pgn",
                    help="where the .pgn.zst files live / are downloaded to")
    ap.add_argument("--output-dir", default="data/out",
                    help="where the four .parquet tables are written")
    ap.add_argument("--months", nargs="+", default=default_months(),
                    help="months to process IN ORDER, e.g. 2017-01 2017-02")
    ap.add_argument("--cohort-fraction", type=float, default=0.005,
                    help="fraction of players in the bulk cohort (tune to hit size)")
    ap.add_argument("--panel-fraction", type=float, default=0.0,
                    help="fraction of each month's NEW players added to the panel; "
                         "set >0 (small) to guarantee fresh cohort players per month")
    ap.add_argument("--download", action="store_true",
                    help="download each month from database.lichess.org if missing")
    ap.add_argument("--max-games", type=int, default=0,
                    help="stop after N games per month (0 = all); for quick dev runs")
    ap.add_argument("--progress-every", type=int, default=200_000,
                    help="print a progress line every N scanned games")
    args = ap.parse_args()

    os.makedirs(args.output_dir, exist_ok=True)

    # Global state carried across all months (chronological order matters).
    seen: dict[str, date] = {}          # username -> first_game_month (accurate)
    panel: set[str] = set()             # new-player panel members
    players: dict[str, int] = {}        # username -> player_id (assigned on first write)
    player_meta: dict[int, tuple] = {}  # player_id -> (username, is_cohort, first_month)
    openings: dict[tuple, int] = {}     # (eco, name) -> opening_id

    games_writer = BatchedWriter(os.path.join(args.output_dir, "games.parquet"),
                                 GAMES_SCHEMA)
    moves_writer = BatchedWriter(os.path.join(args.output_dir, "moves.parquet"),
                                 MOVES_SCHEMA)

    def in_bulk(user: str) -> bool:
        return stable_unit(user, BULK_SALT) < args.cohort_fraction

    def is_cohort(user: str) -> bool:
        return in_bulk(user) or user in panel

    def player_id_for(user: str, first_month: date) -> int:
        pid = players.get(user)
        if pid is None:
            pid = len(players) + 1
            players[user] = pid
            player_meta[pid] = (user, is_cohort(user), first_month)
        return pid

    def opening_id_for(eco: str | None, name: str | None):
        if not eco and not name:
            return None
        key = (eco, name)
        oid = openings.get(key)
        if oid is None:
            oid = len(openings) + 1
            openings[key] = oid
        return oid

    total_scanned = total_kept = 0

    for month in args.months:
        try:
            month_first = datetime.strptime(month, "%Y-%m").date().replace(day=1)
        except ValueError:
            print(f"bad --months value: {month!r} (want YYYY-MM)", file=sys.stderr)
            return 2

        path = download_month(args.input_dir, month) if args.download \
            else month_path(args.input_dir, month)
        if not os.path.exists(path):
            print(f"missing {path} (use --download or place the file)", file=sys.stderr)
            return 2

        print(f"[{month}] scanning {path}", flush=True)
        scanned_this_month = 0

        for block in iter_blocks(path):
            total_scanned += 1
            scanned_this_month += 1
            if args.progress_every and total_scanned % args.progress_every == 0:
                print(f"  scanned {total_scanned:,}  kept {total_kept:,}", flush=True)
            if args.max_games and scanned_this_month > args.max_games:
                break

            # Cheap header peek: only the two usernames, no movetext parsing.
            wm, bm = WHITE_RE.search(block), BLACK_RE.search(block)
            if not wm or not bm:
                continue
            white, black = wm.group(1), bm.group(1)

            # Record first appearance + panel selection BEFORE the keep decision.
            for user in (white, black):
                if user not in seen:
                    seen[user] = month_first
                    if (args.panel_fraction > 0 and month_first.month != 1
                            and stable_unit(user, PANEL_SALT) < args.panel_fraction):
                        panel.add(user)

            if not (is_cohort(white) or is_cohort(black)):
                continue                              # discard: movetext never parsed

            # Kept (~1% of games): now pay for the full parse + board replay.
            game = chess.pgn.read_game(io.StringIO(block))
            if game is None:
                continue
            h = game.headers
            game_id = game_slug(h)
            if not game_id:
                continue

            move_rows, ply_count = replay_game(game, game_id)

            eco = h.get("ECO") or None
            opening_name = h.get("Opening") or None

            games_writer.add(
                {
                    "game_id": game_id,
                    "white_player_id": player_id_for(white, seen[white]),
                    "black_player_id": player_id_for(black, seen[black]),
                    "result": h.get("Result"),
                    "white_elo": parse_int(h.get("WhiteElo")),
                    "black_elo": parse_int(h.get("BlackElo")),
                    "white_rating_diff": parse_int(h.get("WhiteRatingDiff")),
                    "black_rating_diff": parse_int(h.get("BlackRatingDiff")),
                    "played_at": parse_played_at(h),
                    "opening_id": opening_id_for(eco, opening_name),
                    "time_control": h.get("TimeControl"),
                    "speed_category": parse_speed(h),
                    "termination": h.get("Termination"),
                    "ply_count": ply_count,
                }
            )
            for row in move_rows:
                moves_writer.add(row)
            total_kept += 1

        print(f"[{month}] done. scanned {scanned_this_month:,} this month; "
              f"cumulative kept {total_kept:,}", flush=True)

    games_writer.close()
    moves_writer.close()

    # players + openings are dedup dictionaries -> write once at the end.
    pids = sorted(player_meta)
    pq.write_table(
        pa.table(
            {
                "player_id": pids,
                "username": [player_meta[p][0] for p in pids],
                "is_cohort": [player_meta[p][1] for p in pids],
                "first_game_month": [player_meta[p][2] for p in pids],
            },
            schema=pa.schema(
                [
                    ("player_id", pa.int64()),
                    ("username", pa.string()),
                    ("is_cohort", pa.bool_()),
                    ("first_game_month", pa.date32()),
                ]
            ),
        ),
        os.path.join(args.output_dir, "players.parquet"),
        compression="zstd",
    )

    items = sorted(openings.items(), key=lambda kv: kv[1])
    pq.write_table(
        pa.table(
            {
                "opening_id": [oid for _, oid in items],
                "eco_code": [k[0] for k, _ in items],
                "opening_name": [k[1] for k, _ in items],
            },
            schema=pa.schema(
                [
                    ("opening_id", pa.int64()),
                    ("eco_code", pa.string()),
                    ("opening_name", pa.string()),
                ]
            ),
        ),
        os.path.join(args.output_dir, "openings.parquet"),
        compression="zstd",
    )

    cohort_n = sum(1 for p in player_meta.values() if p[1])
    print(
        f"\nDONE. scanned {total_scanned:,} games; kept {total_kept:,}.\n"
        f"players {len(players):,} (cohort {cohort_n:,}, "
        f"opponents {len(players) - cohort_n:,}); openings {len(openings):,}.\n"
        f"output -> {args.output_dir}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
