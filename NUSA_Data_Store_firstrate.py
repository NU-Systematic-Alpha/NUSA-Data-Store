"""Download the FirstRate Data bundle into one ZIP grouped by instrument, and check it.

The FirstRate Data API serves full-history ZIP archives that hold one CSV text file per
ticker. download_bundle fetches every archive of the Complete Bundle + Options, checks it
against the CDN's ETag and its own CRCs, and stores it unchanged under
``<instrument>/...`` in a single bundle ZIP. Archives are staged in a bounded folder and
moved into the bundle as soon as they pass, so the disk holds at most the bundle plus the
staging limit. An interrupted run resumes where it stopped.

verify_bundle compares the bundle with the ticker lists on the bundle's product page.
"""

import hashlib
import html
import json
import math
import os
import re
import string
import struct
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, ThreadPoolExecutor, wait
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

API_URL = "https://firstratedata.com/api"
INSTRUMENTS = ("stock", "etf", "futures", "crypto", "index", "fx", "options")
TIMEFRAMES = ("1min", "5min", "30min", "1hour", "1day")
EQUITY_ADJUSTMENTS = ("adj_splitdiv", "adj_split", "UNADJUSTED")
FUTURES_ADJUSTMENTS = ("contin_UNadj", "contin_adj_ratio", "contin_adj_absolute")
OPTIONS_FIRST_YEAR = 2010
DEFAULT_EQUITY_ADJUSTMENTS = ("adj_splitdiv",)
MANIFEST_NAME = "MANIFEST.json"
_USER_AGENT = "Mozilla/5.0"
_MIB = 1024 * 1024
# Part sizes tried when an ETag is a multipart S3 ETag ("<md5>-<parts>").
_PART_SIZES = (100_000_000, 8 * _MIB, 16 * _MIB, 5 * _MIB, 32 * _MIB, 64 * _MIB, 100 * _MIB,
               128 * _MIB, 256 * _MIB, 50_000_000, 500_000_000)
_LOCAL_HEADER = struct.Struct("<4s5H3L2H")


ZIP_DEFLATE64 = 9


class _Deflate64Decompressor:
    """zipfile decompressor for Deflate64 (method 9), which some vendor archives use."""

    def __init__(self):
        import inflate64

        self._inflater = inflate64.Inflater()

    @property
    def eof(self):
        return self._inflater.eof

    def decompress(self, data):
        return self._inflater.inflate(data)


def _enable_deflate64():
    """Teach zipfile to read Deflate64 members; it supports Deflate, bzip2 and LZMA only."""
    if getattr(zipfile, "_nusa_deflate64", False):
        return
    check, get = zipfile._check_compression, zipfile._get_decompressor

    def check_compression(compression):
        if compression != ZIP_DEFLATE64:
            check(compression)

    def get_decompressor(compress_type):
        return _Deflate64Decompressor() if compress_type == ZIP_DEFLATE64 else get(compress_type)

    zipfile._check_compression, zipfile._get_decompressor = check_compression, get_decompressor
    zipfile._nusa_deflate64 = True


_enable_deflate64()


class ArchiveUnavailable(RuntimeError):
    """The API does not offer the requested archive."""


class Archive:
    """One downloadable file and where it lives inside the bundle ZIP."""

    __slots__ = ("path", "endpoint", "params", "optional")

    def __init__(self, path, endpoint, params, optional=False):
        self.path, self.endpoint, self.params, self.optional = path, endpoint, tuple(params.items()), optional

    @property
    def instrument(self):
        return self.path.split("/", 1)[0]

    @property
    def inline(self):
        """True for CSV listings that the API returns directly instead of as a ZIP download."""
        return self.endpoint in ("ticker_listing", "update_log")

    def url(self, key, api=API_URL):
        return f"{api}/{self.endpoint}?{urllib.parse.urlencode(dict(self.params, userid=key))}"

    def __repr__(self):
        return f"Archive({self.path!r})"


def bundle_catalog(instruments=INSTRUMENTS, *, equity_adjustments=DEFAULT_EQUITY_ADJUSTMENTS, through=None):
    """Return the archives that make up the bundle, smallest instruments first.

    equity_adjustments selects the stock and ETF series (adj_splitdiv, adj_split, UNADJUSTED).
    through is the last date to cover (default: today); it limits the options quarters.
    """
    instruments = tuple(instruments)
    unknown = sorted(set(instruments) - set(INSTRUMENTS))
    if unknown:
        raise ValueError(f"Unknown instrument {', '.join(unknown)}. Choose from {', '.join(INSTRUMENTS)}.")
    unknown = sorted(set(equity_adjustments) - set(EQUITY_ADJUSTMENTS))
    if unknown or not equity_adjustments:
        raise ValueError(f"Choose stock and ETF adjustments from {', '.join(EQUITY_ADJUSTMENTS)}.")
    through = through or date.today()
    items = []

    def add(path, endpoint, optional=False, **params):
        items.append(Archive(path, endpoint, params, optional))

    def listing(kind):
        add(f"{kind}/meta/{kind}_ticker_listing.csv", "ticker_listing", True, type=kind)

    for kind in ("crypto", "index", "fx"):
        if kind in instruments:
            for tf in reversed(TIMEFRAMES):
                add(f"{kind}/full/{tf}/{kind}_full_{tf}.zip", "data_file", type=kind, period="full", timeframe=tf)
            listing(kind)
    if "futures" in instruments:
        add("futures/meta/futures_contin_audit.zip", "meta_file", type="futures", metafile_type="contin_audit")
        listing("futures")
        for tf in reversed(TIMEFRAMES):
            for adj in FUTURES_ADJUSTMENTS:
                add(f"futures/continuous/{tf}/{adj}/futures_full_{tf}_{adj}.zip", "data_file",
                    type="futures", period="full", timeframe=tf, adjustment=adj)
            for which in ("archive", "update"):
                add(f"futures/contracts/{tf}/futures_contracts_{which}_{tf}.zip", "futures_contract",
                    contract_files=which, timeframe=tf)
    for kind in ("etf", "stock"):
        if kind not in instruments:
            continue
        for meta in ("splits", "dividends"):
            add(f"{kind}/meta/{kind}_{meta}.zip", "meta_file", type=kind, metafile_type=meta)
        listing(kind)
        if kind == "stock":
            for log in ("delisted", "added", "changed"):
                add(f"stock/meta/stock_update_log_{log}.csv", "update_log", True, type="stock", log_type=log)
        for tf in reversed(TIMEFRAMES):
            for adj in equity_adjustments:
                if adj == "UNADJUSTED" and tf not in ("1min", "1day"):
                    continue
                for letter in string.ascii_uppercase:
                    add(f"{kind}/full/{tf}/{adj}/{kind}_{letter}_full_{tf}_{adj}.zip", "data_file",
                        type=kind, period="full", ticker_range=letter, timeframe=tf, adjustment=adj)
        if kind == "stock":
            for tf in reversed(TIMEFRAMES):
                for adj in equity_adjustments:
                    if adj == "UNADJUSTED" and tf != "1min":
                        continue
                    for number in range(1, 6):
                        add(f"stock/delisted/{tf}/{adj}/stock_delisted_archive{number}_{tf}_{adj}.zip",
                            "delisted_data_file", archive_number=number, timeframe=tf, adjustment=adj)
                    add(f"stock/delisted/{tf}/{adj}/stock_delisted_year_{tf}_{adj}.zip",
                        "delisted_data_file", update="year", timeframe=tf, adjustment=adj)
    if "options" in instruments:
        listing("options")
        for year in range(OPTIONS_FIRST_YEAR, through.year + 1):
            last_quarter = 4 if year < through.year else (through.month - 1) // 3 + 1
            for quarter in range(1, last_quarter + 1):
                add(f"options/{year}/options_{year}_q{quarter}.zip", "data_file",
                    type="options", year=year, quarter=f"q{quarter}")
    return items


# --- HTTP ---------------------------------------------------------------------------------

class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_no_redirect = urllib.request.build_opener(_NoRedirect)


def _request(url, method="GET", headers=None):
    return urllib.request.Request(url, method=method, headers={"User-Agent": _USER_AGENT, **(headers or {})})


def _resolve(archive, key, api=API_URL):
    """Return ("file", location) for a ZIP download or ("inline", body) for a CSV listing."""
    try:
        with _no_redirect.open(_request(archive.url(key, api)), timeout=120) as response:
            body = response.read()
    except urllib.error.HTTPError as exc:
        location = exc.headers.get("Location")
        if exc.code in (301, 302, 303, 307, 308) and location:
            return "file", location
        raise
    if archive.inline:
        text = body.decode("utf-8", "replace").strip()
        if not text or "," not in text.splitlines()[0]:
            raise ArchiveUnavailable(f"{archive.path}: the API returned {text[:200]!r}")
        return "inline", body
    raise ArchiveUnavailable(f"{archive.path}: the API returned {body[:200].decode('utf-8', 'replace')!r}")


def _head(location):
    with urllib.request.urlopen(_request(location, "HEAD"), timeout=120) as response:
        size = int(response.headers["Content-Length"])
        return {"size": size, "etag": (response.headers.get("ETag") or "").strip('"'),
                "last_modified": response.headers.get("Last-Modified")}


class _EtagCheck:
    """Hash a download as it streams and compare it with an S3-style ETag."""

    def __init__(self, etag, size):
        match = re.fullmatch(r"([0-9a-fA-F]{32})(?:-(\d+))?", etag or "")
        self.expected = match.group(1).lower() if match else None
        self.parts = int(match.group(2)) if match and match.group(2) else None
        self.whole = hashlib.md5()
        sizes = [s for s in _PART_SIZES if self.parts and math.ceil(size / s) == self.parts]
        self.tracks = {s: [[], hashlib.md5(), 0] for s in sizes}

    def update(self, data):
        if self.expected is None:
            return
        if self.parts is None:
            self.whole.update(data)
            return
        for size, track in self.tracks.items():
            view = memoryview(data)
            while view:
                room = size - track[2]
                chunk = view[:room]
                track[1].update(chunk)
                track[2] += len(chunk)
                view = view[len(chunk):]
                if track[2] == size:
                    track[0].append(track[1].digest())
                    track[1], track[2] = hashlib.md5(), 0

    def result(self):
        """Return True or False, or None when the ETag is not a checkable MD5."""
        if self.expected is None:
            return None
        if self.parts is None:
            return self.whole.hexdigest() == self.expected
        for digests, current, filled in self.tracks.values():
            final = digests + ([current.digest()] if filled else [])
            if len(final) == self.parts and hashlib.md5(b"".join(final)).hexdigest() == self.expected:
                return True
        return False if self.tracks else None


def _download(location, head, destination, progress):
    """Download location to destination, resuming a matching partial file. Return the ETag check result."""
    part = destination.with_name(destination.name + ".part")
    state = destination.with_name(destination.name + ".part.json")
    expected_state = {"etag": head["etag"], "size": head["size"], "last_modified": head["last_modified"]}
    offset = 0
    if part.exists() and state.exists():
        try:
            if json.loads(state.read_text()) == expected_state and part.stat().st_size <= head["size"]:
                offset = part.stat().st_size
        except ValueError:
            offset = 0
    if not offset:
        state.write_text(json.dumps(expected_state))
        part.write_bytes(b"")
    check = _EtagCheck(head["etag"], head["size"])
    if offset:
        with part.open("rb") as existing:
            remaining = offset
            while remaining:
                block = existing.read(min(8 * _MIB, remaining))
                if not block:
                    break
                check.update(block)
                remaining -= len(block)
    headers = {"Range": f"bytes={offset}-", "If-Range": f'"{head["etag"]}"'} if offset else {}
    if offset < head["size"]:
        with urllib.request.urlopen(_request(location, headers=headers), timeout=120) as response:
            if offset and response.status != 206:
                offset, check = 0, _EtagCheck(head["etag"], head["size"])
            with part.open("r+b") as out:
                out.seek(offset)
                out.truncate()
                while True:
                    block = response.read(_MIB)
                    if not block:
                        break
                    out.write(block)
                    check.update(block)
                    progress(len(block))
    if part.stat().st_size != head["size"]:
        raise OSError(f"{destination.name}: downloaded {part.stat().st_size:,} of {head['size']:,} bytes")
    result = check.result()
    if result is False:
        part.unlink()
        state.unlink()
        raise OSError(f"{destination.name}: content does not match the server's ETag")
    os.replace(part, destination)
    state.unlink()
    if head["last_modified"]:
        stamp = parsedate_to_datetime(head["last_modified"]).timestamp()
        os.utime(destination, (stamp, stamp))
    return result


def _inspect_zip(path):
    """Test every member's CRC and return the member list (runs in a worker process)."""
    with zipfile.ZipFile(path) as archive:
        bad = archive.testzip()
        if bad is not None:
            raise zipfile.BadZipFile(f"{Path(path).name}: CRC check failed for {bad}")
        return [[i.filename, i.file_size, i.compress_size, i.CRC] for i in archive.infolist() if not i.is_dir()]


# --- Bundle ZIP -------------------------------------------------------------------------

def _fsync(path):
    with open(path, "rb+") as handle:
        os.fsync(handle.fileno())


def bundle_records(bundle_path):
    """Return a record (path, data offset, size, member list) for every archive in a bundle ZIP.

    Uses the manifest written beside the bundle when there is one, so it is safe while a
    download is still appending. Otherwise the records are read from the ZIP itself.
    """
    path = Path(bundle_path).expanduser().resolve()
    if path.with_name(path.name + ".manifest.jsonl").exists():
        return read_manifest(path)
    records = []
    with zipfile.ZipFile(path) as archive, path.open("rb") as handle:
        for info in archive.infolist():
            if info.filename == MANIFEST_NAME or info.is_dir():
                continue
            handle.seek(info.header_offset)
            header = _LOCAL_HEADER.unpack(handle.read(_LOCAL_HEADER.size))
            entry = {"path": info.filename, "header_offset": info.header_offset,
                     "data_offset": info.header_offset + _LOCAL_HEADER.size + header[9] + header[10],
                     "stored_size": info.compress_size, "compress_type": info.compress_type}
            if info.filename.endswith(".zip") and info.compress_type == zipfile.ZIP_STORED:
                entry["size"] = info.compress_size
                with open_bundle_archive(path, entry) as inner:
                    entry["members"] = [[i.filename, i.file_size, i.compress_size, i.CRC]
                                        for i in inner.infolist() if not i.is_dir()]
            records.append(entry)
    return records


def read_manifest(bundle_path):
    """Return the records of archives committed to a bundle ZIP, read-only.

    Safe to call while a download appends to the bundle: a record is written only after its
    archive is committed. A line cut short by an interrupted write is ignored.
    """
    path = Path(bundle_path).expanduser().resolve()
    manifest = path.with_name(path.name + ".manifest.jsonl")
    if not manifest.exists():
        return []
    records = []
    with manifest.open(encoding="utf-8") as handle:
        for line in handle:
            if line.endswith("\n") and line.strip():
                records.append(json.loads(line))
    return records


class BundleZip:
    """An append-only ZIP whose central directory is backed up before every append.

    If an append is interrupted, the next open restores the previous central directory,
    so members that were complete before the append stay readable.
    """

    def __init__(self, path):
        self.path = Path(path).expanduser().resolve()
        self.tail = self.path.with_name(self.path.name + ".tail")
        self.tail_state = self.path.with_name(self.path.name + ".tail.json")
        self.manifest = self.path.with_name(self.path.name + ".manifest.jsonl")
        self._recover()

    def _recover(self):
        if self.tail_state.exists():
            state = json.loads(self.tail_state.read_text())
            data = self.tail.read_bytes()
            if len(data) != state["length"]:
                raise RuntimeError(f"{self.tail} is incomplete; restore {self.path} by hand.")
            with self.path.open("r+b") as handle:
                handle.seek(state["offset"])
                handle.truncate()
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            self.tail_state.unlink()
        if self.tail.exists():
            self.tail.unlink()
        if self.path.exists():
            try:
                zipfile.ZipFile(self.path).close()
            except zipfile.BadZipFile:
                if self.records():
                    raise RuntimeError(f"{self.path} is damaged; it cannot be recovered automatically.")
                self.path.unlink()  # The very first append was interrupted.
        names = self.names()
        records = self.records()
        if any(r["path"] not in names for r in records):
            # Only possible if the ZIP was replaced by hand; keep the records that still match.
            records = [r for r in records if r["path"] in names]
            self.manifest.write_text("".join(json.dumps(r) + "\n" for r in records))
        recorded = {r["path"] for r in records}
        for name in names:
            # A member without a record means the process stopped between the append and the
            # manifest write. Rebuild the record from the stored archive itself.
            if name in recorded or name == MANIFEST_NAME:
                continue
            entry = {"path": name, "recovered": True, "etag_verified": None}
            if name.endswith(".zip"):
                header, data_offset, size, _ = self.locate([name])[name]
                entry.update(header_offset=header, data_offset=data_offset, size=size)
                with open_bundle_archive(self.path, entry) as inner:
                    if inner.testzip() is not None:
                        raise RuntimeError(f"{name} in {self.path} is damaged.")
                    entry["members"] = [[i.filename, i.file_size, i.compress_size, i.CRC]
                                        for i in inner.infolist() if not i.is_dir()]
                entry["crc_verified"] = True
            self.record(entry)

    def names(self):
        if not self.path.exists():
            return []
        with zipfile.ZipFile(self.path) as archive:
            return archive.namelist()

    def records(self):
        return read_manifest(self.path)

    def append(self, entries):
        """Append (arcname, source) pairs, where source is a file path (stored) or bytes (deflated)."""
        if self.path.exists():
            with zipfile.ZipFile(self.path) as archive:
                offset = archive.start_dir
            with self.path.open("rb") as handle:
                handle.seek(offset)
                data = handle.read()
            self.tail.write_bytes(data)
            _fsync(self.tail)
            self.tail_state.write_text(json.dumps({"offset": offset, "length": len(data)}))
            _fsync(self.tail_state)
        with zipfile.ZipFile(self.path, "a", allowZip64=True) as archive:
            for arcname, source in entries:
                if isinstance(source, (bytes, bytearray)):
                    info = zipfile.ZipInfo(arcname, datetime.now().timetuple()[:6])
                    info.compress_type = zipfile.ZIP_DEFLATED
                    info.external_attr = 0o644 << 16
                    archive.writestr(info, bytes(source))
                else:
                    archive.write(source, arcname, compress_type=zipfile.ZIP_STORED)
        _fsync(self.path)
        if self.tail_state.exists():
            self.tail_state.unlink()
        if self.tail.exists():
            self.tail.unlink()
        return self.locate([arcname for arcname, _ in entries])

    def locate(self, names):
        """Return {name: (header_offset, data_offset, size, CRC)} for stored members."""
        found = {}
        with zipfile.ZipFile(self.path) as archive, self.path.open("rb") as handle:
            for name in names:
                info = archive.getinfo(name)
                handle.seek(info.header_offset)
                header = _LOCAL_HEADER.unpack(handle.read(_LOCAL_HEADER.size))
                data_offset = info.header_offset + _LOCAL_HEADER.size + header[9] + header[10]
                found[name] = (info.header_offset, data_offset, info.compress_size, info.CRC)
        return found

    def record(self, entry):
        if self.manifest.exists() and self.manifest.stat().st_size:
            with self.manifest.open("rb+") as handle:
                handle.seek(-1, os.SEEK_END)
                if handle.read(1) != b"\n":
                    # Drop a line cut short by an interrupted write before appending.
                    handle.seek(0)
                    data = handle.read()
                    handle.seek(0)
                    handle.truncate()
                    handle.write(data[:data.rfind(b"\n") + 1])
        with self.manifest.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(entry) + "\n")
            handle.flush()
            os.fsync(handle.fileno())


class _Slice:
    """A read-only, seekable window onto part of a file (an archive stored inside the bundle)."""

    def __init__(self, path, offset, size):
        self._file = open(path, "rb")
        self._offset, self._size, self._pos = offset, size, 0

    def seekable(self):
        return True

    def readable(self):
        return True

    def tell(self):
        return self._pos

    def seek(self, pos, whence=0):
        base = (0, self._pos, self._size)[whence]
        self._pos = min(max(0, base + pos), self._size)
        return self._pos

    def read(self, n=-1):
        n = self._size - self._pos if n is None or n < 0 else min(n, self._size - self._pos)
        self._file.seek(self._offset + self._pos)
        data = self._file.read(n)
        self._pos += len(data)
        return data

    def close(self):
        self._file.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class _BundleArchive(zipfile.ZipFile):
    """A vendor archive read from inside the bundle; closing it also closes the bundle file."""

    def __init__(self, window):
        self._window = window
        super().__init__(window)

    def close(self):
        try:
            super().close()
        finally:
            self._window.close()


def open_bundle_archive(bundle_path, record):
    """Open a vendor archive stored in the bundle as a zipfile.ZipFile, without extracting it."""
    window = _Slice(bundle_path, record["data_offset"], record["size"])
    try:
        return _BundleArchive(window)
    except Exception:
        window.close()
        raise


# --- Download pipeline ---------------------------------------------------------------------

def _keep_awake(on):
    """Stop Windows from sleeping while a long download runs (no effect elsewhere)."""
    if sys.platform == "win32":
        import ctypes
        flags = 0x80000000 | (0x00000001 if on else 0)  # ES_CONTINUOUS | ES_SYSTEM_REQUIRED
        ctypes.windll.kernel32.SetThreadExecutionState(flags)


def _firstrate_settings(env_file):
    """Return (user ID, API base URL) from FIRSTRATE_DATA_KEY and FRDATA_ROOT."""
    from dotenv import dotenv_values

    path = Path(env_file).expanduser() if env_file is not None else Path(".env")
    if env_file is not None and not path.is_file():
        raise FileNotFoundError(f"Environment file not found: {path}")
    config = {**dotenv_values(path, interpolate=False), **os.environ}
    key = config.get("FIRSTRATE_DATA_KEY")
    if not key:
        raise ValueError("Set FIRSTRATE_DATA_KEY in your .env file or shell environment.")
    api = (config.get("FRDATA_ROOT") or "").strip()
    return key, api.rstrip("/") if api.lower().startswith(("http://", "https://")) else API_URL


def download_bundle(bundle_path, *, instruments=INSTRUMENTS, equity_adjustments=DEFAULT_EQUITY_ADJUSTMENTS,
                    archives=None, staging=None, staging_limit_bytes=40_000_000_000, downloads=4,
                    checkers=None, finalize=True, env_file=None, log=print):
    """Download the bundle into one ZIP and return the manifest records.

    Archives already in the ZIP are skipped, so rerun the same call to resume. archives
    optionally lists catalog paths (or Archive objects) to download, in that order. staging is
    a folder for downloads in progress (default: a "staging" folder beside the ZIP);
    staging_limit_bytes caps how much it holds at once. downloads sets parallel downloads and
    checkers the processes that test archive CRCs (default: CPU count, at most 8). With
    finalize, MANIFEST.json is added to the ZIP once every requested archive is stored.
    """
    key, api = _firstrate_settings(env_file)
    catalog = bundle_catalog(instruments, equity_adjustments=equity_adjustments)
    if archives is not None:
        by_path = {a.path: a for a in catalog}
        wanted = [a if isinstance(a, str) else a.path for a in archives]
        unknown = [p for p in wanted if p not in by_path]
        if unknown:
            raise ValueError(f"Not part of the bundle catalog: {', '.join(unknown[:5])}")
        catalog = [by_path[p] for p in dict.fromkeys(wanted)]
    bundle = BundleZip(bundle_path)
    staging = Path(staging).expanduser().resolve() if staging else bundle.path.parent / "staging"
    staging.mkdir(parents=True, exist_ok=True)
    present = set(bundle.names())
    todo = [archive for archive in catalog if archive.path not in present]
    log(f"{len(catalog) - len(todo)} of {len(catalog)} archives already in {bundle.path.name}; "
        f"{len(todo)} to download.")
    checkers = checkers or min(8, os.cpu_count() or 1)
    lock = threading.Lock()
    stats = {"bytes": 0, "planned": 0, "started": time.time(), "last": 0.0}
    sizes, failures, unavailable = {}, [], []

    def progress(count):
        with lock:
            stats["bytes"] += count
            now = time.time()
            if now - stats["last"] >= 60:
                stats["last"] = now
                rate = stats["bytes"] / max(1.0, now - stats["started"])
                left = max(0, stats["planned"] - stats["bytes"])
                log(f"  {stats['bytes'] / 1e9:,.1f} of ~{stats['planned'] / 1e9:,.1f} GB, "
                    f"{rate / 1e6:.1f} MB/s, about {left / max(rate, 1) / 3600:.1f} h left")

    def plan(archive):
        if archive.inline:
            return archive, 0, None
        try:
            kind, location = _resolve(archive, key, api)
            return archive, _head(location)["size"], None
        except ArchiveUnavailable as exc:
            return archive, 0, exc
        except (OSError, urllib.error.URLError, ValueError, KeyError) as exc:
            return archive, 0, exc

    with ThreadPoolExecutor(16) as pool:
        for archive, size, error in pool.map(plan, todo):
            sizes[archive.path] = size
            if error is not None and not archive.optional:
                log(f"  could not size {archive.path} yet: {error}")
    stats["planned"] = sum(sizes.values())
    log(f"About {stats['planned'] / 1e9:,.1f} GB to download.")

    def fetch(archive):
        destination = staging / archive.path.replace("/", "__")
        for attempt in range(1, 6):
            try:
                kind, target = _resolve(archive, key, api)
                if kind == "inline":
                    return archive, None, {"source": "inline", "size": len(target)}, target
                head = _head(target)
                etag_ok = _download(target, head, destination, progress)
                meta = {"source": target.rsplit("/", 1)[-1], "size": head["size"], "etag": head["etag"],
                        "etag_verified": etag_ok, "last_modified": head["last_modified"]}
                return archive, destination, meta, None
            except ArchiveUnavailable:
                raise
            except (OSError, urllib.error.URLError, ValueError, KeyError) as exc:
                if archive.optional and isinstance(exc, urllib.error.HTTPError) and attempt >= 2:
                    raise ArchiveUnavailable(f"{archive.path}: the API returned HTTP {exc.code}") from exc
                if attempt == 5:
                    raise
                log(f"  retrying {archive.path} after {exc!r}")
                time.sleep(min(120, 5 * 2 ** attempt))

    _keep_awake(True)
    try:
        with ThreadPoolExecutor(downloads) as fetchers, ProcessPoolExecutor(checkers) as testers:
            queue = list(todo)
            in_flight = {}   # future -> (stage, archive)
            staged = 0
            while queue or in_flight:
                active_downloads = sum(1 for stage, _ in in_flight.values() if stage == "fetch")
                while queue and active_downloads < downloads:
                    size = sizes.get(queue[0].path, 0)
                    if staged and staged + size > staging_limit_bytes:
                        break
                    archive = queue.pop(0)
                    staged += size
                    in_flight[fetchers.submit(fetch, archive)] = ("fetch", archive)
                    active_downloads += 1
                done, _ = wait(list(in_flight), return_when=FIRST_COMPLETED)
                for future in done:
                    stage, archive = in_flight.pop(future)
                    try:
                        if stage == "fetch":
                            archive, path, meta, body = future.result()
                            if body is not None:
                                header, data_offset, stored, _crc = bundle.append([(archive.path, body)])[archive.path]
                                bundle.record({"path": archive.path, "endpoint": archive.endpoint,
                                               "params": dict(archive.params), **meta, "header_offset": header,
                                               "data_offset": data_offset, "stored_size": stored,
                                               "compress_type": zipfile.ZIP_DEFLATED,
                                               "downloaded_at": datetime.now(timezone.utc).isoformat()})
                                log(f"stored {archive.path}")
                            else:
                                tester = testers.submit(_inspect_zip, str(path))
                                tester.nusa_payload = (path, meta)
                                in_flight[tester] = ("check", archive)
                            continue
                        path, meta = future.nusa_payload
                        members = future.result()
                        located = bundle.append([(archive.path, path)])[archive.path]
                        bundle.record({"path": archive.path, "endpoint": archive.endpoint,
                                       "params": dict(archive.params), **meta, "crc_verified": True,
                                       "header_offset": located[0], "data_offset": located[1],
                                       "downloaded_at": datetime.now(timezone.utc).isoformat(),
                                       "members": members})
                        path.unlink()
                        staged -= sizes.get(archive.path, 0)
                        log(f"stored {archive.path} ({meta['size'] / 1e9:.2f} GB, {len(members):,} files)")
                    except ArchiveUnavailable as exc:
                        staged -= sizes.get(archive.path, 0)
                        if archive.optional:
                            log(f"  skipped {archive.path}: not offered by the API")
                        else:
                            unavailable.append(str(exc))
                            log(f"UNAVAILABLE {exc}")
                    except Exception as exc:  # Keep going; report every failure at the end.
                        staged -= sizes.get(archive.path, 0)
                        failures.append(f"{archive.path}: {exc!r}")
                        log(f"FAILED {archive.path}: {exc!r}")
    finally:
        _keep_awake(False)
    records = bundle.records()
    if failures or unavailable:
        raise RuntimeError("Some archives were not stored:\n  " + "\n  ".join(unavailable + failures)
                           + "\nRerun the download to retry them.")
    if finalize:
        finalize_bundle(bundle.path, catalog)
    log(f"Stored {len(records):,} archives, {bundle.path.stat().st_size / 1e9:,.1f} GB in {bundle.path}")
    return records


def finalize_bundle(bundle_path, catalog, notes=None):
    """Add MANIFEST.json, listing the expected archives and every stored one, to a finished bundle.

    catalog is the list of archive paths (or Archive objects) the bundle should hold; notes is
    optional free text, such as which timeframes were derived instead of downloaded.
    """
    bundle = BundleZip(bundle_path)
    names = set(bundle.names())
    if MANIFEST_NAME in names:
        raise FileExistsError(f"{bundle.path.name} already has {MANIFEST_NAME}.")
    # An optional archive the API does not offer (such as the options ticker listing) is not expected.
    expected = [a if isinstance(a, str) else a.path for a in catalog
                if isinstance(a, str) or not a.optional or a.path in names]
    missing = [p for p in expected if p not in names]
    if missing:
        raise RuntimeError(f"{len(missing)} expected archives are not in the bundle yet, such as {missing[0]}.")
    summary = {"created": datetime.now(timezone.utc).isoformat(), "source": "FirstRate Data API",
               "layout": "<instrument>/<dataset>/<timeframe>/<adjustment>/<vendor archive>, stored unchanged",
               "notes": notes,
               "archives": [dict({k: v for k, v in r.items() if k != "members"}, files=len(r.get("members", [])))
                            for r in bundle.records()],
               "catalog": expected}
    bundle.append([(MANIFEST_NAME, json.dumps(summary, indent=1).encode())])


# --- Verification against the product page --------------------------------------------------

_SECTION_KINDS = (("US Indices", "index"), ("ETF", "etf"), ("FX", "fx"), ("Stocks", "stock"),
                  ("Futures", "futures"), ("Crypto", "crypto"), ("Historical Options", "options"))


def parse_bundle_page(page):
    """Return {instrument: {"title", "count", "updated", "entries": [...]}} from a saved product page."""
    text = Path(page).read_text(encoding="utf-8", errors="replace")
    sections = {}
    for match in re.finditer(r'<div class="bundle-list"[^>]*>(.*?)</div>', text, re.S):
        before = text[max(0, match.start() - 6000):match.start()]
        titles = re.findall(r'aria-label="Search (.*?) tickers"', before)
        if not titles:
            continue
        title = html.unescape(titles[-1])
        kind = next((k for prefix, k in _SECTION_KINDS if title.startswith(prefix)), title)
        counts = re.findall(r"([\d,]+)\s+tickers\s*<span", before)
        updated = re.findall(r"updated to (\d{4}-\d{2}-\d{2})", before)
        entries = []
        for raw in re.split(r"<br\s*/?>", match.group(1)):
            entry = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", "", raw))).strip()
            if not entry:
                continue
            item = {"ticker": entry.split(" ", 1)[0], "text": entry}
            start = re.search(r"Start Date:\s*(\d{4}-\d{2}-\d{2})", entry)
            if start:
                item["start"] = start.group(1)
            contracts = re.search(r"First Contract:\s*(\S+)\s*->\s*Last Contract:\s*(\S+)", entry)
            if contracts:
                item["first_contract"], item["last_contract"] = contracts.groups()
            item["kind"] = ("contracts" if "Individual Contracts" in entry else
                            "continuous" if "Continuous Futures" in entry else None)
            entries.append(item)
        sections[kind] = {"title": title, "count": int(counts[-1].replace(",", "")) if counts else None,
                          "updated": updated[-1] if updated else None, "entries": entries}
    return sections


def _member_ticker(name):
    """Return the ticker from a vendor file name such as AAPL_full_1min_adjsplitdiv.txt."""
    stem = name.rsplit("/", 1)[-1]
    for pattern in (r"(.+?)_full_", r"(.+?)_\d{4}_q[1-4]_option_chain", r"(.+?)_[FGHJKMNQUVXZ]\d\d_"):
        match = re.match(pattern, stem)
        if match:
            return match.group(1)
    return None


def _contract_name(name):
    match = re.match(r"(.+?)_([FGHJKMNQUVXZ])(\d\d)_", name.rsplit("/", 1)[-1])
    return f"{match.group(1)}{match.group(2)}{match.group(3)}" if match else None


def _first_dates(parquet_root):
    """Return {(instrument, adjustment): {symbol: earliest first date in any timeframe}} from a build record."""
    state = Path(parquet_root) / "_build_state.jsonl"
    found = {}
    if not state.exists():
        return found
    with state.open(encoding="utf-8") as handle:
        for line in handle:
            if not line.endswith("\n"):
                continue
            entry = json.loads(line)
            for dataset, results in entry.get("outputs", {}).items():
                parts = dict(p.split("=", 1) for p in dataset.split("/"))
                symbols = found.setdefault((parts["instrument"], parts.get("adjustment")), {})
                for result in results:
                    if result.get("first"):
                        first = result["first"][:10]
                        symbols[result["symbol"]] = min(first, symbols.get(result["symbol"], first))
    return found


def verify_bundle(bundle_path, bundle_page, *, options_page=None, parquet_root=None, deep=False, log=print):
    """Check the bundle ZIP against its manifest and the product page; return a report dict.

    The report lists missing archives, archives that failed their checks, and for each
    instrument and timeframe the product-page tickers that no archive contains. Options are
    checked quarter by quarter against the options count the page states, because the vendor
    does not publish the options ticker list as data. With parquet_root (a build made by
    NUSA-Data-Store), each listed ticker's first daily bar is also compared with the start
    date on the page. With deep=True, every stored archive's CRC is recomputed.
    """
    path = Path(bundle_path).expanduser().resolve()
    records = {r["path"]: r for r in bundle_records(path)}
    names = set(records)
    pages = parse_bundle_page(bundle_page)
    if options_page:
        pages.update({k: v for k, v in parse_bundle_page(options_page).items() if k == "options"})
    page_text = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", Path(bundle_page).read_text(
        encoding="utf-8", errors="replace"))))
    stated_options = re.search(r"([\d,]+) US options", page_text)
    report = {"bundle": str(path), "archives": len(records), "missing_archives": [],
              "unchecked_archives": [], "instruments": {}, "warnings": []}
    busy = path.with_name(path.name + ".tail.json").exists()
    manifest = None
    if not busy:
        with zipfile.ZipFile(path) as archive:
            if MANIFEST_NAME in archive.namelist():
                manifest = json.loads(archive.read(MANIFEST_NAME))
    if manifest:
        expected = manifest["catalog"]
    else:
        expected = [a.path for a in bundle_catalog() if not a.optional]
        report["warnings"].append(f"{MANIFEST_NAME} not found; checking against the full catalog "
                                  "(the download may be unfinished).")
    report["missing_archives"] = [p for p in expected if p not in names]
    report["unchecked_archives"] = [p for p, r in records.items()
                                    if p.endswith(".zip") and not r.get("crc_verified")]
    report["etag_unverified"] = [p for p, r in records.items() if p.endswith(".zip") and r.get("etag_verified") is not True]
    if deep:
        if busy:
            raise RuntimeError(f"{path} is being appended to; run the deep check after the download.")
        with zipfile.ZipFile(path) as archive:
            report["deep_crc_failure"] = archive.testzip()

    files = {}  # (instrument, dataset, timeframe, adjustment) -> set of tickers or contracts
    for path, record in records.items():
        parts = path.split("/")
        if len(parts) < 3 or "members" not in record:
            continue
        instrument, dataset = parts[0], parts[1]
        if dataset == "meta":
            continue
        timeframe = parts[2] if dataset != "options" and instrument != "options" else "1day"
        adjustment = parts[3] if dataset in ("full", "delisted", "continuous") and len(parts) > 4 else ""
        group = files.setdefault((instrument, dataset, timeframe, adjustment), set())
        for name, *_ in record["members"]:
            value = _contract_name(name) if dataset == "contracts" else _member_ticker(name)
            if value:
                group.add(value)

    for instrument, section in pages.items():
        if instrument not in INSTRUMENTS:
            continue
        entries = section["entries"]
        result = {"title": section["title"], "listed": section["count"], "updated": section["updated"],
                  "entries": len(entries), "unique_tickers": len({e["ticker"] for e in entries}), "checks": []}

        def check(label, wanted, groups, note=None):
            found = set().union(*groups) if groups else set()
            missing = sorted(set(wanted) - found)
            item = {"check": label, "expected": len(set(wanted)), "found": len(set(wanted) & found), "missing": missing}
            if note and missing:
                item["note"] = note(missing)
            result["checks"].append(item)

        if instrument == "futures":
            continuous = {e["ticker"] for e in entries if e["kind"] == "continuous"}
            contracts = [e for e in entries if e["kind"] == "contracts"]
            for tf in TIMEFRAMES:
                for adj in FUTURES_ADJUSTMENTS:
                    check(f"continuous {tf} {adj}", continuous, [files.get(("futures", "continuous", tf, adj), set())])
                have = files.get(("futures", "contracts", tf, ""), set())
                ends = {e[k] for e in contracts for k in ("first_contract", "last_contract")}
                later = date.today().year + 1

                def contract_note(missing):
                    future = sum(1 for c in missing if 2000 + int(c[-2:]) >= later)
                    return f"{future} expire in {later} or later and have not traded yet"
                check(f"contracts {tf} first and last contract", ends, [have], contract_note)
        elif instrument == "options":
            groups = [v for (i, *_), v in files.items() if i == "options"]
            check("any quarter", {e["ticker"] for e in entries}, groups)
        elif instrument == "stock":
            active = {e["ticker"] for e in entries if not e["ticker"].endswith("-DELISTED")}
            delisted = {e["ticker"] for e in entries if e["ticker"].endswith("-DELISTED")}
            result["note"] = ("A ticker the page lists under a name the archives file differently counts as present: "
                              "delisted since (TICKER-DELISTED), filed with the ETFs, or still trading under its "
                              "plain name.")
            for tf in TIMEFRAMES:
                adjustments = sorted({a for (i, d, t, a) in files if i == "stock" and t == tf})
                for adj in adjustments:
                    listed = files.get(("stock", "full", tf, adj), set())
                    gone = files.get(("stock", "delisted", tf, adj), set())
                    funds = files.get(("etf", "full", tf, adj), set())
                    check(f"{tf} {adj} listed", active, [listed, {t[:-9] for t in gone}, funds])
                    check(f"{tf} {adj} delisted", delisted, [gone, {t + "-DELISTED" for t in listed | funds}])
        else:
            wanted = {e["ticker"] for e in entries}
            for tf in TIMEFRAMES:
                adjustments = sorted({a for (i, d, t, a) in files if i == instrument and t == tf}) or [""]
                for adj in adjustments:
                    check(f"{tf} {adj}".strip(), wanted, [files.get((instrument, "full", tf, adj), set())])
        report["instruments"][instrument] = result

    if "options" not in pages:
        # The vendor publishes no options ticker list; check every quarter and the stated count.
        quarters = sorted(p for p in expected if p.startswith("options/"))
        per_quarter = {p: len({_member_ticker(m[0]) for m in records[p]["members"]}) for p in quarters if p in records}
        latest = max(per_quarter) if per_quarter else None
        stated = int(stated_options.group(1).replace(",", "")) if stated_options else None
        everything = set().union(*[v for (i, *_), v in files.items() if i == "options"]) if per_quarter else set()
        result = {"title": "Options (no ticker list published; checked by quarter)", "listed": stated,
                  "updated": None, "entries": stated, "unique_tickers": len(everything), "checks": [],
                  "quarters": per_quarter}
        result["checks"].append({"check": "quarterly archives stored",
                                 "expected": len(quarters), "found": len(per_quarter),
                                 "missing": [p for p in quarters if p not in per_quarter]})
        if latest and stated:
            result["checks"].append({"check": f"tickers in {latest.rsplit('/', 1)[-1][:-4]} vs stated",
                                     "expected": stated, "found": min(stated, per_quarter[latest]),
                                     "missing": [] if per_quarter[latest] >= stated else
                                     [f"{stated - per_quarter[latest]} fewer than stated"]})
        report["instruments"]["options"] = result

    if parquet_root:
        firsts = _first_dates(parquet_root)
        defaults = {"stock": "adj_splitdiv", "etf": "adj_splitdiv", "futures": "contin_UNadj"}
        for instrument, section in pages.items():
            if instrument not in report["instruments"] or instrument == "options":
                continue
            built = dict(firsts.get((instrument, defaults.get(instrument)), {}))
            if instrument == "stock":
                # Resolve the same names as the ticker checks: delisted since, or filed with the ETFs.
                funds = firsts.get(("etf", "adj_splitdiv"), {})
                for name, first in list(built.items()) + list(funds.items()):
                    alias = name[:-9] if name.endswith("-DELISTED") else name + "-DELISTED"
                    built.setdefault(alias, first)
                for name, first in funds.items():
                    built.setdefault(name, first)
            starts = {}
            for entry in section["entries"]:
                if entry.get("start") and entry.get("kind") != "contracts":
                    starts[entry["ticker"]] = min(entry["start"], starts.get(entry["ticker"], entry["start"]))
            late = sorted(f"{t} ({built[t]} vs {s})" for t, s in starts.items() if t in built and
                          (date.fromisoformat(built[t]) - date.fromisoformat(s)).days > 7)
            absent = sorted(t for t in starts if t not in built)
            report["instruments"][instrument]["checks"].append(
                {"check": "history starts by page start date", "expected": len(starts),
                 "found": len(starts) - len(late) - len(absent), "missing": late + [f"{t} (not built)" for t in absent]})
    log(format_report(report))
    return report


def format_report(report):
    lines = [f"Bundle: {report['bundle']}", f"Archives stored: {report['archives']:,}"]
    for key, label in (("missing_archives", "Missing archives"), ("unchecked_archives", "Archives without a CRC check"),
                       ("etag_unverified", "Archives without an ETag match")):
        values = report.get(key) or []
        lines.append(f"{label}: {len(values)}" + "".join(f"\n  {v}" for v in values[:50]))
    if "deep_crc_failure" in report:
        lines.append(f"Full CRC pass over the bundle: {'OK' if report['deep_crc_failure'] is None else 'FAILED at ' + report['deep_crc_failure']}")
    for warning in report.get("warnings", []):
        lines.append(f"Warning: {warning}")
    for instrument, result in report["instruments"].items():
        lines.append(f"\n{instrument}: {result['title']} - page lists {result['listed']} "
                     f"({result['unique_tickers']} unique), updated {result['updated']}")
        if result.get("note"):
            lines.append(f"  ({result['note']})")
        for item in result["checks"]:
            status = "all present" if not item["missing"] else f"{len(item['missing'])} missing: " + \
                ", ".join(item["missing"][:12]) + (" ..." if len(item["missing"]) > 12 else "")
            if item.get("note"):
                status += f" ({item['note']})"
            lines.append(f"  {item['check']:<34} {item['found']:>6}/{item['expected']:<6} {status}")
    return "\n".join(lines)


# --- Command line ---------------------------------------------------------------------------

def download_main(argv=None):
    """Download the FirstRate Data bundle into a single ZIP."""
    import argparse

    ap = argparse.ArgumentParser(description="Download every FirstRate Data bundle archive into one ZIP grouped by instrument.")
    ap.add_argument("bundle_zip", help="Bundle ZIP to create or resume, such as C:\\market-data\\FirstRate-Bundle.zip")
    ap.add_argument("--instrument", action="append", choices=INSTRUMENTS,
                    help="Instrument to download; repeat for several (default: all)")
    ap.add_argument("--equity-adjustment", action="append", choices=EQUITY_ADJUSTMENTS,
                    help="Stock and ETF series to download; repeat for several (default: adj_splitdiv)")
    ap.add_argument("--staging", help="Folder for downloads in progress (default: beside the ZIP)")
    ap.add_argument("--staging-limit-gb", type=float, default=40.0, help="Most staged data at once (default: 40)")
    ap.add_argument("--downloads", type=int, default=4, help="Parallel downloads (default: 4)")
    ap.add_argument("--env-file", help="Environment file with FIRSTRATE_DATA_KEY (default: .env)")
    args = ap.parse_args(argv)

    def log(message):
        print(f"{datetime.now():%Y-%m-%d %H:%M:%S} {message}", flush=True)

    try:
        download_bundle(args.bundle_zip, instruments=tuple(args.instrument or INSTRUMENTS),
                        equity_adjustments=tuple(args.equity_adjustment or DEFAULT_EQUITY_ADJUSTMENTS),
                        staging=args.staging, staging_limit_bytes=int(args.staging_limit_gb * 1e9),
                        downloads=args.downloads, env_file=args.env_file, log=log)
    except (FileNotFoundError, ValueError, RuntimeError) as exc:
        sys.exit(str(exc))


def verify_main(argv=None):
    """Check a bundle ZIP against the saved product page."""
    import argparse

    ap = argparse.ArgumentParser(description="Check a FirstRate Data bundle ZIP against the bundle's product page.")
    ap.add_argument("bundle_zip")
    ap.add_argument("bundle_page", help="Saved HTML of the bundle's product page")
    ap.add_argument("--options-page", help="Saved HTML of the options bundle page, for the options ticker list")
    ap.add_argument("--parquet-root", help="Parquet build folder, to compare each ticker's first bar with the page")
    ap.add_argument("--report", help="Write the full report as JSON to this file")
    ap.add_argument("--deep", action="store_true", help="Recompute the CRC of every stored archive")
    args = ap.parse_args(argv)
    report = verify_bundle(args.bundle_zip, args.bundle_page, options_page=args.options_page,
                           parquet_root=args.parquet_root, deep=args.deep)
    if args.report:
        Path(args.report).write_text(json.dumps(report, indent=1))
    if report["missing_archives"] or report["unchecked_archives"] or report.get("deep_crc_failure"):
        sys.exit(1)


if __name__ == "__main__":
    download_main()
