#!/usr/bin/env python3
"""
common.py — the pieces census.py, build_dataset.py and finalize.py must agree on.

Anything here is shared because a disagreement between the three passes would
produce output that looks fine and is wrong. The window bounds are the clearest
example: `players.first_game_month` is only equal to `MIN(played_at)` for cohort
players if the census and the parse drop exactly the same games.
"""

from __future__ import annotations

import hashlib
import io
import os
from datetime import date

import zstandard

# Lichess dumps use a large compression window; the decompressor must allow it or
# it raises "Frame requires too much memory".
ZSTD_MAX_WINDOW = 2 ** 31

# --------------------------------------------------------------------------- #
# The observation window
# --------------------------------------------------------------------------- #
# Every monthly dump opens with games that STARTED on the last day of the
# previous month and finished after midnight UTC. The January file therefore
# carries 10,907 games dated 2016-12-31, and the December file is missing the
# tail of 2017-12-31 (those games landed in the 2018-01 dump). The window is 2017
# exactly; both passes drop the same out-of-window games.
WINDOW_START = date(2017, 1, 1)
WINDOW_END = date(2017, 12, 31)
WINDOW_FIRST_ORD = WINDOW_START.toordinal()
WINDOW_LAST_ORD = WINDOW_END.toordinal()

# Date ordinals are stored relative to this so they fit alongside a count in one
# packed int; 2017 lands in 329..694.
ORD_BASE = 736_000

# Salt keeps cohort membership stable across runs, months and machines. Changing
# it reshuffles the entire cohort, so don't.
BULK_SALT = "bulk-cohort-v1"


def stable_unit(username: str, salt: str = BULK_SALT) -> float:
    """Deterministic value in [0, 1) for a username. NOT Python's salted hash()."""
    digest = hashlib.blake2b((salt + "|" + username).encode("utf-8"), digest_size=8)
    return int.from_bytes(digest.digest(), "big") / float(2 ** 64)


def in_window(ordinal: int) -> bool:
    return WINDOW_FIRST_ORD <= ordinal <= WINDOW_LAST_ORD


# --------------------------------------------------------------------------- #
# Reading the dumps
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


def open_text(path: str):
    """Text stream over either a .pgn.zst (streamed) or a plain .pgn file."""
    if path.endswith(".zst"):
        dctx = zstandard.ZstdDecompressor(max_window_size=ZSTD_MAX_WINDOW)
        reader = dctx.stream_reader(open(path, "rb"))
        return io.TextIOWrapper(reader, encoding="utf-8", errors="replace")
    return open(path, "r", encoding="utf-8", errors="replace")


def iter_blocks(path: str):
    """Yield the raw text of each game (headers + movetext), streaming.

    A new game always begins with an `[Event ` line and movetext never does, so
    that boundary is all we need to slice games apart without parsing them. At
    69,400 games/s this is the cheap half of the pipeline; building a chess board
    for a kept game costs ~370x more.
    """
    text = open_text(path)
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


def default_months() -> list[str]:
    return [f"2017-{m:02d}" for m in range(1, 13)]
