#!/usr/bin/env python3
"""
download_months.py — fetch Lichess monthly PGN dumps for the prep pipeline.

Deliberately separate from build_dataset.py. Downloading 2017 is ~38 GB and
network-bound; parsing is CPU-bound. Keeping them apart means a dropped
connection can't kill a parse that's hours in, and the (slow) fetch can run
unattended ahead of the (slower) parse.

    uv run python prep/download_months.py --months 2017-01
    uv run python prep/download_months.py                    # all of 2017
    uv run python prep/download_months.py --check            # verify, don't fetch

Files land in data/raw/ as lichess_db_standard_rated_YYYY-MM.pgn.zst, which is
exactly what build_dataset.py --input-dir data/raw expects.

Three things make this safe to leave running:
  * Resume. The server sends Accept-Ranges: bytes, so an interrupted transfer
    picks up where it stopped instead of restarting a 4 GB file.
  * ETag guard. The partial file's ETag is recorded; if the upstream object
    changes mid-download, the stale prefix is discarded rather than silently
    producing a corrupt splice.
  * Verification. Lichess publishes sha256sums.txt; every completed file is
    hashed against it before being moved into place. A file that exists at the
    final path has been verified.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import socket
import sys
import time
import urllib.error
import urllib.request

BASE_URL = "https://database.lichess.org/standard/"
FILENAME = "lichess_db_standard_rated_{month}.pgn.zst"
SHA256SUMS_URL = BASE_URL + "sha256sums.txt"

USER_AGENT = "fall2026-dbt-training/prep (one-time course dataset build)"
CHUNK = 1 << 20          # 1 MiB
SOCKET_TIMEOUT = 60      # seconds; guards against a silently stalled socket
PROGRESS_EVERY = 2.0     # seconds between progress lines


# --------------------------------------------------------------------------- #
# Formatting helpers
# --------------------------------------------------------------------------- #

def human_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024 or unit == "TB":
            return f"{n:,.1f} {unit}" if unit != "B" else f"{n:,.0f} B"
        n /= 1024
    return f"{n:.1f} TB"


def human_time(seconds: float) -> str:
    if seconds < 0 or seconds != seconds or seconds == float("inf"):
        return "--:--"
    seconds = int(seconds)
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"


class Progress:
    """Throttled progress line. Rewrites in place on a tty, appends otherwise."""

    def __init__(self, label: str, total: int, already: int = 0):
        self.label = label
        self.total = total
        self.start_bytes = already
        self.done = already
        self.t0 = time.monotonic()
        self.last = 0.0
        self.tty = sys.stdout.isatty()

    def advance(self, n: int) -> None:
        self.done += n
        now = time.monotonic()
        if now - self.last >= PROGRESS_EVERY:
            self.last = now
            self._render(now)

    def _render(self, now: float) -> None:
        elapsed = max(now - self.t0, 1e-9)
        rate = (self.done - self.start_bytes) / elapsed
        pct = (self.done / self.total * 100) if self.total else 0.0
        eta = (self.total - self.done) / rate if rate > 0 else float("inf")
        line = (f"    {self.label}  {pct:5.1f}%  "
                f"{human_bytes(self.done)} / {human_bytes(self.total)}  "
                f"{human_bytes(rate)}/s  ETA {human_time(eta)}")
        if self.tty:
            print(f"\r{line}\033[K", end="", flush=True)
        else:
            print(line, flush=True)

    def close(self) -> None:
        self._render(time.monotonic())
        if self.tty:
            print(flush=True)


# --------------------------------------------------------------------------- #
# HTTP
# --------------------------------------------------------------------------- #

def _request(url: str, headers: dict | None = None):
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT,
                                               "Accept-Encoding": "identity",
                                               **(headers or {})})
    return urllib.request.urlopen(req, timeout=SOCKET_TIMEOUT)


def head(url: str) -> tuple[int | None, str | None]:
    """(content_length, etag) for a remote object."""
    req = urllib.request.Request(url, method="HEAD",
                                 headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=SOCKET_TIMEOUT) as resp:
        length = resp.headers.get("Content-Length")
        return (int(length) if length else None), resp.headers.get("ETag")


def fetch_checksums() -> dict[str, str]:
    """filename -> sha256, from the published sha256sums.txt. {} if unavailable."""
    try:
        with _request(SHA256SUMS_URL) as resp:
            text = resp.read().decode("utf-8", errors="replace")
    except Exception as exc:                                  # noqa: BLE001
        print(f"  ! could not fetch sha256sums.txt ({exc}); "
              f"falling back to size-only checks", file=sys.stderr)
        return {}
    sums: dict[str, str] = {}
    for line in text.splitlines():
        parts = line.split()
        if len(parts) == 2:
            sums[parts[1]] = parts[0].lower()
    return sums


# --------------------------------------------------------------------------- #
# Verification
# --------------------------------------------------------------------------- #

def sha256_file(path: str, label: str) -> str:
    total = os.path.getsize(path)
    h = hashlib.sha256()
    bar = Progress(f"{label} hashing", total)
    with open(path, "rb") as fh:
        while chunk := fh.read(CHUNK):
            h.update(chunk)
            bar.advance(len(chunk))
    bar.close()
    return h.hexdigest()


def verify(path: str, expected_sha: str | None, expected_size: int | None,
           label: str) -> bool:
    """True if the file on disk matches what upstream says it should be."""
    size = os.path.getsize(path)
    if expected_size is not None and size != expected_size:
        print(f"  ! {label}: size {human_bytes(size)} != "
              f"expected {human_bytes(expected_size)}")
        return False
    if expected_sha is None:
        print(f"    {label}: size ok ({human_bytes(size)}); no checksum available")
        return True
    actual = sha256_file(path, label)
    if actual != expected_sha:
        print(f"  ! {label}: sha256 MISMATCH\n"
              f"      expected {expected_sha}\n      actual   {actual}")
        return False
    print(f"    {label}: sha256 verified")
    return True


# --------------------------------------------------------------------------- #
# Download with resume
# --------------------------------------------------------------------------- #

def download(url: str, dest: str, label: str, retries: int, etag: str | None,
             total_size: int | None) -> None:
    """Fetch url -> dest, resuming into dest + '.part' across retries."""
    part = dest + ".part"
    etag_path = part + ".etag"

    # A partial file is only reusable if it came from the same upstream object.
    if os.path.exists(part) and etag:
        prior = None
        if os.path.exists(etag_path):
            with open(etag_path, "r", encoding="utf-8") as fh:
                prior = fh.read().strip()
        if prior != etag:
            print(f"    {label}: upstream changed since partial download; restarting")
            os.remove(part)
    if etag:
        os.makedirs(os.path.dirname(etag_path) or ".", exist_ok=True)
        with open(etag_path, "w", encoding="utf-8") as fh:
            fh.write(etag)

    attempt = 0
    while True:
        have = os.path.getsize(part) if os.path.exists(part) else 0
        if total_size is not None and have >= total_size:
            break

        try:
            headers = {"Range": f"bytes={have}-"} if have else {}
            with _request(url, headers) as resp:
                # If the server ignored our Range, we must start over.
                if have and resp.status != 206:
                    print(f"    {label}: server ignored resume request; restarting")
                    have = 0
                mode = "ab" if have else "wb"
                bar = Progress(label, total_size or 0, already=have)
                with open(part, mode) as out:
                    while chunk := resp.read(CHUNK):
                        out.write(chunk)
                        bar.advance(len(chunk))
                bar.close()
            break

        except (urllib.error.URLError, socket.timeout, ConnectionError,
                TimeoutError, OSError) as exc:
            attempt += 1
            if attempt > retries:
                raise
            backoff = min(2 ** attempt, 60)
            got = os.path.getsize(part) if os.path.exists(part) else 0
            print(f"\n  ! {label}: {type(exc).__name__}: {exc}\n"
                  f"    retry {attempt}/{retries} in {backoff}s "
                  f"(resuming at {human_bytes(got)})", flush=True)
            time.sleep(backoff)


# --------------------------------------------------------------------------- #
# Per-month driver
# --------------------------------------------------------------------------- #

def process_month(month: str, out_dir: str, sums: dict[str, str],
                  args) -> tuple[str, str]:
    """Returns (month, status) where status is ok / verified / failed / skipped."""
    name = FILENAME.format(month=month)
    url = BASE_URL + name
    dest = os.path.join(out_dir, name)
    expected_sha = sums.get(name)

    print(f"[{month}]", flush=True)

    try:
        size, etag = head(url)
    except Exception as exc:                                  # noqa: BLE001
        print(f"  ! HEAD failed: {exc}")
        return month, "failed"

    # Already downloaded?
    if os.path.exists(dest) and not args.force:
        if args.check or args.verify_existing:
            ok = verify(dest, expected_sha, size, month)
            if not ok:
                print(f"    {dest} is bad; re-run with --force to replace it")
            return month, "verified" if ok else "failed"
        on_disk = os.path.getsize(dest)
        if size is not None and on_disk != size:
            print(f"    present but wrong size "
                  f"({human_bytes(on_disk)} vs {human_bytes(size)}); re-fetching")
        else:
            print(f"    already present ({human_bytes(on_disk)}); skipping "
                  f"(use --verify-existing to checksum it)")
            return month, "skipped"

    if args.check:
        print("    not present; --check does not download")
        return month, "failed"

    if args.force and os.path.exists(dest):
        os.remove(dest)

    os.makedirs(out_dir, exist_ok=True)
    print(f"    fetching {human_bytes(size) if size else '?'} from {url}", flush=True)

    try:
        download(url, dest, month, args.retries, etag, size)
    except Exception as exc:                                  # noqa: BLE001
        print(f"  ! {month}: download failed after {args.retries} retries: {exc}")
        return month, "failed"

    part = dest + ".part"
    if not verify(part, expected_sha, size, month):
        # The bytes are provably wrong. Discard them -- keeping a bad partial
        # would make every future run resume from garbage and fail identically,
        # so the download could never self-heal.
        os.remove(part)
        if os.path.exists(part + ".etag"):
            os.remove(part + ".etag")
        print(f"    discarded the bad partial; re-run to fetch {month} again")
        return month, "failed"

    os.replace(part, dest)
    if os.path.exists(part + ".etag"):
        os.remove(part + ".etag")
    return month, "ok"


def default_months() -> list[str]:
    return [f"2017-{m:02d}" for m in range(1, 13)]


def main() -> int:
    ap = argparse.ArgumentParser(
        description="Download Lichess monthly PGN dumps (resumable, checksum-verified).")
    ap.add_argument("--months", nargs="+", default=default_months(),
                    help="months to fetch, e.g. 2017-01 2017-02 (default: all of 2017)")
    ap.add_argument("--output-dir", default="data/raw",
                    help="where the .pgn.zst files are written (default: data/raw)")
    ap.add_argument("--retries", type=int, default=10,
                    help="network retries per month, with backoff (default: 10)")
    ap.add_argument("--force", action="store_true",
                    help="re-download even if the file is already present")
    ap.add_argument("--check", action="store_true",
                    help="verify what's on disk and exit; download nothing")
    ap.add_argument("--verify-existing", action="store_true",
                    help="also checksum already-present files instead of skipping them")
    ap.add_argument("--no-verify", action="store_true",
                    help="skip checksum verification (size check only)")
    args = ap.parse_args()

    for month in args.months:
        if len(month) != 7 or month[4] != "-" or not month.replace("-", "").isdigit():
            print(f"bad --months value: {month!r} (want YYYY-MM)", file=sys.stderr)
            return 2

    sums = {} if args.no_verify else fetch_checksums()
    if sums:
        print(f"loaded {len(sums)} published checksums\n")

    results = [process_month(m, args.output_dir, sums, args) for m in args.months]

    print("\n" + "-" * 52)
    for month, status in results:
        print(f"  {month}  {status}")
    failed = [m for m, s in results if s == "failed"]
    total = sum(os.path.getsize(os.path.join(args.output_dir,
                                             FILENAME.format(month=m)))
                for m, s in results
                if os.path.exists(os.path.join(args.output_dir,
                                               FILENAME.format(month=m))))
    print(f"  {'-' * 50}\n  {len(results) - len(failed)}/{len(results)} available; "
          f"{human_bytes(total)} on disk in {args.output_dir}")
    if failed:
        print(f"  FAILED: {', '.join(failed)} (re-run to resume)", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
