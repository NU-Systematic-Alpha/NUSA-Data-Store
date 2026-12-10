"""Build the NUSA-Data-Store Parquet store from a FirstRate Data bundle ZIP and upload it to Vultr.

Each vendor CSV becomes Parquet under
    instrument=<instrument>/timeframe=<timeframe>/adjustment=<adjustment>/symbol=<SYMBOL>/
with one data.parquet per symbol, or year=<YYYY>/data_0.parquet files for 1min and 5min bars
and option chains. Every dataset folder also gets _symbols.parquet (and _contracts.parquet for
futures contracts) describing its tickers, and each instrument gets reference tables.

Prices, strikes, implied volatilities and Greeks are stored as DECIMAL at the smallest scale
that reproduces every value exactly, and counts as integers; values that do not fit stay
DOUBLE. Together with zstd and the Parquet V2 encodings this makes files about half the size
of DOUBLE columns, which matters most when uploading and reading over a slow network.
"""

import argparse
import json
import os
import re
import shutil
import sys
import tempfile
import threading
import time
import traceback
import zlib
from collections import OrderedDict
from concurrent.futures import ProcessPoolExecutor, as_completed
from concurrent.futures.process import BrokenProcessPool
from contextlib import closing
from datetime import date, datetime, timezone
from pathlib import Path

import boto3
import duckdb
from boto3.exceptions import S3UploadFailedError
from boto3.s3.transfer import TransferConfig, create_transfer_manager
from botocore.exceptions import BotoCoreError, ClientError

import NUSA_Data_Store as store
import NUSA_Data_Store_firstrate as frd

PARQUET_OPTIONS = "FORMAT parquet, COMPRESSION zstd, COMPRESSION_LEVEL 9, PARQUET_VERSION V2"
DERIVABLE = ("5min", "30min", "1hour")
_BUCKETS = {"5min": "5 minutes", "30min": "30 minutes", "1hour": "1 hour"}
STATE_NAME = "_build_state.jsonl"
_MAX_SCALE = 10
_MAX_BAD_ROWS = 10  # Rows per symbol missing a timestamp or price that are dropped rather than failing.
_SOURCE_NAME = re.compile(r"(\d+)__([^\\/]*)\.csv$")


# --- Plan -----------------------------------------------------------------------------------

class Group:
    """Vendor archives that are converted together, and the dataset they produce."""

    def __init__(self, key, instrument, timeframe, adjustment, kind):
        self.key, self.instrument, self.timeframe, self.adjustment, self.kind = \
            key, instrument, timeframe, adjustment, kind
        self.archives, self.optional, self.derive, self.write_base = [], set(), (), True

    def ready(self, present):
        return (all(path in present for path in self.archives if path not in self.optional)
                and any(path in present for path in self.archives))

    def __repr__(self):
        return f"Group({self.key!r})"


def plan_groups(instruments=store.INSTRUMENTS, timeframes=store.TIMEFRAMES, derive=()):
    """Return the conversion groups for the bundle, in download order.

    derive lists instruments whose 5min, 30min and 1hour bars are computed from their 1min bars
    instead of read from vendor archives.
    """
    timeframes, derive = tuple(timeframes), tuple(derive)
    unknown = sorted(set(timeframes) - set(store.TIMEFRAMES))
    if unknown:
        raise ValueError(f"Unknown timeframe {', '.join(unknown)}. Choose from {', '.join(store.TIMEFRAMES)}.")
    bad = sorted(set(derive) - {"stock", "etf", "crypto", "index", "fx"})
    if bad:
        raise ValueError(f"Bars can be derived for stock, etf, crypto, index and fx, not {', '.join(bad)}.")
    wanted_derived = tuple(t for t in DERIVABLE if t in timeframes)
    groups = OrderedDict()

    def group(key, *args):
        return groups.setdefault(key, Group(key, *args))

    for archive in frd.bundle_catalog(instruments):
        parts = archive.path.split("/")
        instrument = parts[0]
        if parts[1] == "meta":
            entry = group(f"{instrument}/reference", instrument, None, None, "reference")
            entry.archives.append(archive.path)
            if archive.optional:
                entry.optional.add(archive.path)
            continue
        if instrument == "options":
            group(f"options/{parts[1]}", "options", None, None, "options").archives.append(archive.path)
            continue
        timeframe = parts[2]
        derives_here = instrument in derive and timeframe == "1min" and wanted_derived
        if instrument in derive and timeframe in DERIVABLE:
            continue
        if timeframe not in timeframes and not derives_here:
            continue
        if parts[1] == "contracts":
            entry = group(f"futures/contracts/{timeframe}", "futures", timeframe, "contracts", "contracts")
        elif parts[1] == "delisted":
            entry = group(f"stock/delisted/{timeframe}/{parts[3]}", "stock", timeframe, parts[3], "merge")
        else:
            adjustment = parts[3] if instrument in ("stock", "etf", "futures") else None
            entry = group(archive.path, instrument, timeframe, adjustment, "bars")
        entry.archives.append(archive.path)
        if derives_here:
            entry.derive = wanted_derived
            entry.write_base = "1min" in timeframes
    return list(groups.values())


def _symbol_of(name, kind):
    ticker = frd._member_ticker(name)
    if ticker is None:
        return None, None
    if kind == "contracts":
        return ticker.upper(), frd._contract_name(name).upper()
    return ticker.upper(), ""


def _tasks(group, present, bundle, out_root, tmp_root):
    """Split a group into per-symbol tasks for the worker processes."""
    units = OrderedDict()
    skipped = []
    for rank, path in enumerate(group.archives):
        record = present.get(path)
        if record is None:
            continue
        slim = {"path": path, "data_offset": record["data_offset"], "size": record["size"]}
        if group.kind == "options":
            rank = int(re.search(r"_q([1-4])\.zip$", path).group(1))
        for name, file_size, _compressed, _crc in record["members"]:
            symbol, contract = _symbol_of(name, group.kind)
            if symbol is None:
                skipped.append(name)
                continue
            unit = units.setdefault(symbol, {"symbol": symbol, "sources": [], "bytes": 0})
            unit["sources"].append([slim, name, rank, contract])
            unit["bytes"] += file_size
    tasks = []
    for unit in units.values():
        tasks.append({"bundle": str(bundle), "out": str(out_root), "tmp": str(tmp_root), "kind": group.kind,
                      "instrument": group.instrument, "timeframe": group.timeframe, "adjustment": group.adjustment,
                      "symbol": unit["symbol"], "sources": unit["sources"], "bytes": unit["bytes"],
                      "derive": list(group.derive), "write_base": group.write_base})
    tasks.sort(key=lambda task: -task["bytes"])  # Start the largest units first to balance the pool.
    return tasks, skipped


# --- Worker processes -------------------------------------------------------------------------

_WORKER = {}


def _worker_init(threads, memory_limit, temp_directory):
    config = {"threads": threads, "preserve_insertion_order": True, "temp_directory": temp_directory}
    if memory_limit:
        config["memory_limit"] = memory_limit
    _WORKER["con"] = _quiet(duckdb.connect(config=config))
    _WORKER["archives"] = OrderedDict()


def _quiet(con):
    con.execute("SET enable_progress_bar = false")
    return con


def _open_archive(bundle, record):
    cache = _WORKER["archives"]
    key = record["path"]
    if key in cache:
        cache.move_to_end(key)
        return cache[key]
    archive = frd.open_bundle_archive(bundle, record)
    cache[key] = archive
    while len(cache) > 8:
        cache.popitem(last=False)[1].close()
    return archive


def _bar_spec(instrument, timeframe, contracts):
    """Return (read_csv columns, SELECT list) for a vendor bar file."""
    if instrument == "fx":
        columns = "{'d': 'VARCHAR', " + ("'t': 'VARCHAR', " if timeframe != "1day" else "")
        stamp = ("strptime(d || ' ' || t, '%Y%m%d %H:%M:%S')" if timeframe != "1day" else "strptime(d, '%Y%m%d')")
    else:
        columns, stamp = "{'t': 'TIMESTAMP', ", "t"
    columns += "'open': 'DOUBLE', 'high': 'DOUBLE', 'low': 'DOUBLE', 'close': 'DOUBLE'"
    values = ["open", "high", "low", "close"]
    if instrument != "index":
        columns += ", 'volume': 'DOUBLE'"
        values.append("volume")
    if instrument == "futures" and timeframe == "1day":
        columns += ", 'open_interest': 'DOUBLE'"
        values.append("open_interest")
    columns += "}"
    select = ["? AS symbol"]
    if contracts:
        select.append("regexp_extract(filename, ?, 2) AS contract")
    select.append(f'{stamp} AS "timestamp"')
    select += values
    return columns, ", ".join(select), values


_OPTION_SPEC = ("{'trade_date': 'DATE', 'strike': 'DOUBLE', 'expiry_date': 'DATE', 'call_put': 'VARCHAR', "
                + ", ".join(f"'{c}': 'DOUBLE'" for c in store.OPTION_VALUES[1:]) + "}")


def _scales(con, table, columns):
    """Return {column: scale} for the smallest exact DECIMAL(18, scale), or None to keep DOUBLE."""
    probes = []
    for column in columns:
        c = store.ident(column)
        cases = " ".join(f"WHEN {c} = round({c}, {scale}) THEN {scale}" for scale in range(_MAX_SCALE + 1))
        probes += [f"max(CASE WHEN {c} IS NULL THEN 0 {cases} ELSE 99 END)", f"max(abs({c}))"]
    row = con.execute(f"SELECT {', '.join(probes)} FROM {table}").fetchone()
    found = {}
    for i, column in enumerate(columns):
        scale, biggest = row[2 * i], row[2 * i + 1]
        fits = scale is not None and scale <= _MAX_SCALE and (biggest is None or biggest < 10 ** (18 - scale))
        found[column] = scale if fits else None
    # Confirm that every value survives the round trip through DECIMAL at the chosen scale.
    chosen = [c for c in columns if found[c] is not None]
    if chosen:
        checks = [f"bool_and({store.ident(c)} IS NULL OR coalesce(TRY_CAST(TRY_CAST({store.ident(c)} AS "
                  f"DECIMAL(18,{found[c]})) AS DOUBLE) = {store.ident(c)}, false))" for c in chosen]
        for column, exact in zip(chosen, con.execute(f"SELECT {', '.join(checks)} FROM {table}").fetchone()):
            if not exact:
                found[column] = None
    return found


def _cast(column, scale, counts):
    c = store.ident(column)
    if scale is None:
        return c
    if column in counts and scale == 0:
        return f"CAST({c} AS BIGINT) AS {c}"
    return f"CAST({c} AS DECIMAL(18,{scale})) AS {c}"


def _write(con, table, select, order, stamp, out_dir, year_files, staging, whole_symbol):
    """Write a table as data.parquet, or year=YYYY/data_0.parquet files; return the files written.

    Year files are written to staging and then moved into place. With whole_symbol the table is
    the symbol's full history and replaces everything; otherwise (one option year per group)
    only the years in the table are replaced and the other years are left alone.
    """
    out_dir.parent.mkdir(parents=True, exist_ok=True)
    if not year_files:
        shutil.rmtree(out_dir, ignore_errors=True)
        out_dir.mkdir(parents=True)
        target = out_dir / "data.parquet"
        con.execute(f"COPY (SELECT {select} FROM {table} ORDER BY {order}) TO ? ({PARQUET_OPTIONS})", [str(target)])
        return [target]
    shutil.rmtree(staging, ignore_errors=True)
    con.execute(f"COPY (SELECT {select}, year({stamp}) AS year FROM {table} ORDER BY {order}) TO ? "
                f"({PARQUET_OPTIONS}, PARTITION_BY (year), FILENAME_PATTERN 'data_{{i}}')", [str(staging)])
    if whole_symbol:
        shutil.rmtree(out_dir, ignore_errors=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    written = []
    for part in sorted(staging.iterdir()):
        final = out_dir / part.name
        shutil.rmtree(final, ignore_errors=True)
        os.replace(part, final)
        written += sorted(final.glob("*.parquet"))
    shutil.rmtree(staging, ignore_errors=True)
    return written


def _summary(con, table, stamp, out_root, files, contracts):
    rows, first, last = con.execute(f"SELECT count(*), min({stamp}), max({stamp}) FROM {table}").fetchone()
    result = {"rows": rows, "first": first.isoformat() if first else None, "last": last.isoformat() if last else None,
              "files": [[path.relative_to(out_root).as_posix(), path.stat().st_size] for path in files]}
    if contracts:
        result["contracts"] = [[c, f.isoformat(), l.isoformat(), n] for c, f, l, n in con.execute(
            f"SELECT contract, min({stamp}), max({stamp}), count(*) FROM {table} GROUP BY ALL ORDER BY ALL").fetchall()]
    return result


def _run_unit(task):
    """Convert one symbol's vendor files to Parquet (runs in a worker process)."""
    con = _WORKER["con"]
    work = Path(task["tmp"]) / f"w{os.getpid()}"
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    try:
        files = []
        for record, member, rank, contract in task["sources"]:
            target = work / f"{rank}__{contract or 'x'}.csv"
            if target.exists():
                raise ValueError(f"{task['symbol']}: two sources for {target.name}")
            with _open_archive(task["bundle"], record).open(member) as source, target.open("wb") as out:
                # Some vendor files mix CRLF and LF line endings, which the CSV reader rejects.
                while True:
                    block = source.read(1 << 22)
                    if not block:
                        break
                    out.write(block.replace(b"\r", b""))
            files.append(target.as_posix())
        return _convert(con, task, files)
    except Exception as exc:
        raise RuntimeError(f"{task['instrument']} {task['timeframe'] or ''} {task['symbol']}: {exc}") from exc
    finally:
        for name in ("raw", "t", "d"):
            con.execute(f"DROP TABLE IF EXISTS {name}")
        shutil.rmtree(work, ignore_errors=True)


# Two vendor rows written onto one line: a number immediately followed by the next row's date.
_GLUED_ROWS = re.compile(rb"(\d)((?:19|20)\d\d-\d\d-\d\d[ ,])")


def _load(con, sql, params, files):
    """Run the CREATE TABLE that reads the vendor CSVs; return the number of lines repaired.

    If the files do not parse, split any line where a missing newline joined two rows (a
    date glued to the number before it), then try again. Any other problem is raised.
    """
    try:
        con.execute(sql, params)
        return 0
    except duckdb.Error as first_error:
        repaired = 0
        for name in files:
            path = Path(name)
            data = path.read_bytes()
            fixed, count = _GLUED_ROWS.subn(rb"\1\n\2", data)
            if count:
                path.write_bytes(fixed)
                repaired += count
        if not repaired:
            raise
        try:
            con.execute(sql, params)
        except duckdb.Error:
            raise first_error
        return repaired


def _convert(con, task, files):
    instrument, timeframe, adjustment = task["instrument"], task["timeframe"], task["adjustment"]
    symbol, out_root = task["symbol"], Path(task["out"])
    staging = Path(task["tmp"]) / f"w{os.getpid()}" / "out"
    contracts = task["kind"] == "contracts"
    # Some daily futures files leave out the trailing open interest on some rows.
    padding = ", null_padding=true" if instrument == "futures" and timeframe == "1day" else ""
    read = "read_csv(?, header=false, auto_detect=false, delim=',', filename=true" + padding + ", columns={})"
    if instrument == "options":
        stamp, key = "trade_date", "symbol"
        values = list(store.OPTION_VALUES)
        repaired = _load(con,
                         "CREATE OR REPLACE TEMP TABLE raw AS SELECT ? AS symbol, trade_date, expiry_date, "
                         f"upper(call_put) AS call_put, {', '.join(values)}, "
                         f"CAST(regexp_extract(filename, ?, 1) AS INTEGER) AS _rank FROM {read.format(_OPTION_SPEC)}",
                         [symbol, _SOURCE_NAME.pattern, files], files)
        counts = {"open_interest", "volume"}
        order = "expiry_date, strike, call_put, trade_date"  # Contract runs compress best.
        leading = ["symbol", "trade_date", "expiry_date", "call_put"]
    else:
        columns, select, values = _bar_spec(instrument, timeframe, contracts)
        params = [symbol] + ([_SOURCE_NAME.pattern] if contracts else []) + [_SOURCE_NAME.pattern, files]
        repaired = _load(con, f"CREATE OR REPLACE TEMP TABLE raw AS SELECT {select}, "
                              f"CAST(regexp_extract(filename, ?, 1) AS INTEGER) AS _rank FROM {read.format(columns)}",
                         params, files)
        stamp, key = '"timestamp"', "contract" if contracts else "symbol"
        counts = {"volume", "open_interest"}
        order = 'contract, "timestamp"' if contracts else '"timestamp"'
        leading = ["symbol"] + (["contract"] if contracts else []) + ["timestamp"]
    required = leading[1:] + (["strike"] if instrument == "options" else [c for c in values if c != "open_interest"])
    incomplete = " OR ".join(f"{store.ident(c)} IS NULL" for c in required)
    dropped = con.execute(f"SELECT count(*) FROM raw WHERE {incomplete}").fetchone()[0]
    if dropped > _MAX_BAD_ROWS:
        missing = con.execute("SELECT " + ", ".join(f"count(*) FILTER (WHERE {store.ident(c)} IS NULL)" for c in required)
                              + " FROM raw").fetchone()
        found = ", ".join(f"{n:,} empty {c}" for c, n in zip(required, missing) if n)
        raise ValueError(f"vendor file has rows with {found}")
    if dropped:
        # A stray malformed line, such as a trailing row without a timestamp, cannot be placed; drop it.
        con.execute(f"DELETE FROM raw WHERE {incomplete}")
    if len({source[2] for source in task["sources"]}) > 1:
        # A later source (update file, later quarter or archive) supersedes earlier ones from its first row on.
        con.execute(f"CREATE OR REPLACE TEMP TABLE t AS SELECT r.* EXCLUDE (_rank) FROM raw r WHERE NOT EXISTS ("
                    f"SELECT 1 FROM (SELECT {key}, _rank, min({stamp}) AS _first FROM raw GROUP BY ALL) s "
                    f"WHERE s.{key} = r.{key} AND s._rank > r._rank AND r.{stamp} >= s._first)")
    else:
        con.execute("CREATE OR REPLACE TEMP TABLE t AS SELECT * EXCLUDE (_rank) FROM raw")
    con.execute("DROP TABLE raw")
    result = {"symbol": symbol, "outputs": {}, "dropped": dropped, "repaired": repaired}
    if not con.execute("SELECT count(*) FROM t").fetchone()[0]:
        return result
    scales = _scales(con, "t", values)
    select = ", ".join([store.ident(c) for c in leading] + [_cast(c, scales[c], counts) for c in values])
    year_files = instrument == "options" or timeframe in store.YEAR_FILES
    base = store.dataset_path(instrument, timeframe, adjustment)
    if task["write_base"]:
        out_dir = out_root / base / store.symbol_dir(symbol)
        written = _write(con, "t", select, order, stamp, out_dir, year_files, staging, instrument != "options")
        result["outputs"][base] = _summary(con, "t", stamp, out_root, written, contracts)
    for derived in task["derive"]:
        volume = "volume"
        if "volume" in values and scales.get("volume") is not None:
            volume = f"CAST(sum(CAST(volume AS DECIMAL(18,{scales['volume']}))) AS DOUBLE)"
        elif "volume" in values:
            volume = "sum(volume)"
        con.execute(f"CREATE OR REPLACE TEMP TABLE d AS SELECT symbol, "
                    f"time_bucket(INTERVAL '{_BUCKETS[derived]}', \"timestamp\") AS \"timestamp\", "
                    "arg_min(open, \"timestamp\") AS open, max(high) AS high, min(low) AS low, "
                    "arg_max(close, \"timestamp\") AS close"
                    + (f", {volume} AS volume" if "volume" in values else "")
                    + " FROM t GROUP BY ALL")
        path = store.dataset_path(instrument, derived, adjustment)
        out_dir = out_root / path / store.symbol_dir(symbol)
        written = _write(con, "d", select, '"timestamp"', '"timestamp"', out_dir, derived in store.YEAR_FILES,
                         staging, True)
        result["outputs"][path] = _summary(con, "d", '"timestamp"', out_root, written, False)
        con.execute("DROP TABLE d")
    con.execute("DROP TABLE t")
    return result


# --- Reference tables -------------------------------------------------------------------------

def _read_inline(bundle, record):
    """Return the bytes of a CSV listing stored directly in the bundle."""
    if "data_offset" in record:
        with open(bundle, "rb") as handle:
            handle.seek(record["data_offset"])
            data = handle.read(record["stored_size"])
        return zlib.decompress(data, -15) if record.get("compress_type", 8) == 8 else data
    import zipfile

    for _attempt in range(60):
        if not Path(str(bundle) + ".tail.json").exists():
            try:
                with zipfile.ZipFile(bundle) as archive:
                    return archive.read(record["path"])
            except (zipfile.BadZipFile, KeyError, OSError):
                pass  # An append started while the directory was being read.
        time.sleep(5)  # A download is appending to the bundle.
    raise RuntimeError(f"{bundle} stayed busy; rerun once the download finishes.")


def _normalized(name):
    name = re.sub(r"[^a-z0-9]+", "_", name.strip().lower()).strip("_")
    return {"ticker": "symbol", "old_ticker": "old_symbol", "new_ticker": "new_symbol"}.get(name, name)


def _build_reference(con, group, present, bundle, out_root, tmp_root):
    """Write the instrument's reference tables and return the files written."""
    instrument = group.instrument
    folder = out_root / f"instrument={instrument}" / "reference"
    folder.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="reference-", dir=tmp_root))
    written = []

    def out(name):
        path = folder / f"{name}.parquet"
        written.append(path)
        return str(path)

    try:
        for path in group.archives:
            record = present.get(path)
            if record is None:
                continue
            name = path.rsplit("/", 1)[-1]
            if name.endswith(".csv"):
                csv_path = work / name
                csv_path.write_bytes(_read_inline(bundle, record))
                table = {"ticker_listing": "tickers", "update_log_changed": "ticker_changes",
                         "update_log_delisted": "delisted", "update_log_added": "added"}
                label = next(v for k, v in table.items() if k in name)
                # Some listings leave trailing fields out on some rows; pad them rather than misread the file.
                listing = "read_csv(?, header=true, delim=',', null_padding=true)"
                described = con.execute(f"SELECT * FROM {listing} LIMIT 0", [str(csv_path)]).description
                select = ", ".join(f"{store.ident(col)} AS {store.ident(_normalized(col))}" for col, *_ in described)
                con.execute(f"COPY (SELECT {select} FROM {listing}) TO ? ({PARQUET_OPTIONS})",
                            [str(csv_path), out(label)])
                continue
            members = work / name.removesuffix(".zip")
            members.mkdir()
            with frd.open_bundle_archive(bundle, record) as archive:
                for info in archive.infolist():
                    if not info.is_dir() and not Path(info.filename).name.startswith("_"):
                        archive.extract(info, members)
            pattern = (members / "*.txt").as_posix()
            if name.endswith("_splits.zip"):
                con.execute("COPY (SELECT regexp_extract(filename, '([^\\\\/]+)\\.txt$', 1) AS symbol, date, ratio "
                            "FROM read_csv(?, header=false, auto_detect=false, filename=true, "
                            "columns={'date': 'DATE', 'ratio': 'DOUBLE'}) ORDER BY symbol, date) TO ? "
                            f"({PARQUET_OPTIONS})", [pattern, out("splits")])
            elif name.endswith("_dividends.zip"):
                con.execute("COPY (SELECT regexp_extract(filename, '([^\\\\/]+)_divs\\.txt$', 1) AS symbol, ex_date, amount "
                            "FROM read_csv(?, header=false, auto_detect=false, filename=true, "
                            "columns={'ex_date': 'DATE', 'amount': 'DOUBLE'}) ORDER BY symbol, ex_date) TO ? "
                            f"({PARQUET_OPTIONS})", [pattern, out("dividends")])
            elif name.endswith("_contin_audit.zip"):
                con.execute("COPY (SELECT regexp_extract(filename, '([^\\\\/]+)_continuous_contract_dates\\.txt$', 1) AS symbol, "
                            "date, symbol || code AS contract FROM read_csv(?, header=false, auto_detect=false, filename=true, "
                            "columns={'date': 'DATE', 'code': 'VARCHAR'}) ORDER BY symbol, date) TO ? "
                            f"({PARQUET_OPTIONS})", [pattern, out("contract_dates")])
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return written


# --- State, catalogs and uploads --------------------------------------------------------------

class BuildState:
    """Append-only record of converted and uploaded groups, so a build can resume."""

    def __init__(self, out_root):
        self.path = Path(out_root) / STATE_NAME
        self.built, self.uploaded = {}, set()
        if self.path.exists():
            data = self.path.read_bytes()
            if data and not data.endswith(b"\n"):  # Drop a line cut short by an interrupted write.
                self.path.write_bytes(data[:data.rfind(b"\n") + 1])
            with self.path.open(encoding="utf-8") as handle:
                for line in handle:
                    if not line.endswith("\n"):
                        continue
                    entry = json.loads(line)
                    if entry["event"] == "built":
                        self.built[entry["group"]] = entry
                        self.uploaded.discard(entry["group"])
                    elif entry["event"] == "uploaded":
                        self.uploaded.add(entry["group"])
        self.lock = threading.Lock()

    def add(self, entry):
        with self.lock, self.path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(entry) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
            if entry["event"] == "built":
                self.built[entry["group"]] = entry
                self.uploaded.discard(entry["group"])
            else:
                self.uploaded.add(entry["group"])

    def files(self, key):
        entry = self.built[key]
        return [f for output in entry.get("outputs", {}).values() for result in output for f in result["files"]] + \
            entry.get("files", [])


def _catalog_rows(state, dataset):
    """Aggregate per-symbol (and per-contract) statistics for one dataset from every built group."""
    symbols, contracts = {}, []
    for entry in state.built.values():
        for result in entry.get("outputs", {}).get(dataset, []):
            if not result["rows"]:
                continue
            symbol = result["symbol"]
            row = (symbol, result["first"], result["last"], result["rows"], len(result["files"]),
                   sum(size for _, size in result["files"]))
            if symbol in symbols:
                if dataset != "instrument=options":
                    # Bar groups each hold a symbol's whole history; two would overwrite each other.
                    raise RuntimeError(f"{symbol} is in more than one group of {dataset}.")
                # Option chains are built one year per group; combine the years.
                old = symbols[symbol]
                row = (symbol, min(old[1], row[1]), max(old[2], row[2]), old[3] + row[3], old[4] + row[4],
                       old[5] + row[5])
            symbols[symbol] = row
            contracts += [(symbol, *row) for row in result.get("contracts", [])]
    return list(symbols.values()), contracts


def _write_catalogs(state, datasets, out_root):
    """Rewrite _symbols.parquet (and _contracts.parquet) for the given datasets; return their paths."""
    import pandas

    written = []
    with _quiet(duckdb.connect()) as con:
        for dataset in sorted(datasets):
            symbols, contracts = _catalog_rows(state, dataset)
            if not symbols:
                continue
            stamp = "DATE" if dataset.startswith("instrument=options") else "TIMESTAMP"
            folder = out_root / dataset
            folder.mkdir(parents=True, exist_ok=True)
            frame = pandas.DataFrame(symbols, columns=["symbol", "first", "last", "rows", "files", "bytes"])
            con.register("symbols_frame", frame)
            path = folder / "_symbols.parquet"
            con.execute(f"COPY (SELECT symbol, CAST(first AS {stamp}) AS first, CAST(last AS {stamp}) AS last, "
                        "CAST(rows AS BIGINT) AS rows, CAST(files AS INTEGER) AS files, CAST(bytes AS BIGINT) AS bytes "
                        f"FROM symbols_frame ORDER BY symbol) TO ? ({PARQUET_OPTIONS})", [str(path)])
            con.unregister("symbols_frame")
            written.append(path)
            if contracts:
                frame = pandas.DataFrame(contracts, columns=["symbol", "contract", "first", "last", "rows"])
                con.register("contracts_frame", frame)
                path = folder / "_contracts.parquet"
                con.execute("COPY (SELECT symbol, contract, CAST(first AS TIMESTAMP) AS first, "
                            "CAST(last AS TIMESTAMP) AS last, CAST(rows AS BIGINT) AS rows FROM contracts_frame "
                            f"ORDER BY symbol, contract) TO ? ({PARQUET_OPTIONS})", [str(path)])
                con.unregister("contracts_frame")
                written.append(path)
    return written


def _all_datasets(state):
    return {dataset for entry in state.built.values() for dataset in entry.get("outputs", {})}


class Uploader:
    """Upload finished groups to Vultr on a background thread, oldest first.

    All uploads share one transfer manager, so a rate caps their combined speed. On a line
    whose directions share capacity, such as Wi-Fi, uploads slow a download running at the same
    time; rate_bytes may be a number or a function returning the cap (None for no cap) to use
    for the next group.
    """

    def __init__(self, out_root, destination, state, *, delete_uploaded, threads=32, rate_bytes=None, log=print):
        self.out_root, self.state, self.delete, self.log = Path(out_root), state, delete_uploaded, log
        self.bucket, self.prefix, options = destination
        self.client = boto3.client("s3", **options)
        self.threads, self.rate = threads, rate_bytes
        self.manager, self.current_rate = None, "unset"
        self._set_rate()
        self.jobs, self.pending_bytes, self.failed = [], 0, []
        self.condition = threading.Condition()
        self.worker = threading.Thread(target=self._run, daemon=True)
        self.closed = False
        self.worker.start()

    def key(self, relative):
        return f"{self.prefix}/{relative}" if self.prefix else relative

    def _set_rate(self):
        rate = self.rate() if callable(self.rate) else self.rate
        rate = int(rate) if rate else None
        if rate == self.current_rate:
            return
        if self.manager is not None:
            self.manager.shutdown()
            self.log(f"upload speed {'capped at ' + format(rate / 1e6, '.1f') + ' MB/s' if rate else 'uncapped'}")
        config = TransferConfig(multipart_threshold=64 * 2**20, multipart_chunksize=64 * 2**20,
                                max_concurrency=self.threads, max_bandwidth=rate)
        self.manager, self.current_rate = create_transfer_manager(self.client, config), rate

    def submit(self, group_key, files, extra=()):
        size = sum(s for _, s in files)
        with self.condition:
            self.jobs.append((group_key, files, list(extra)))
            self.pending_bytes += size
            self.condition.notify_all()

    def wait_below(self, limit):
        with self.condition:
            while self.pending_bytes > limit and not self.failed:
                self.condition.wait(30)

    def close(self):
        with self.condition:
            self.closed = True
            self.condition.notify_all()
        self.worker.join()
        self.manager.shutdown()
        self.client.close()
        if self.failed:
            raise RuntimeError("Uploads failed:\n  " + "\n  ".join(self.failed[:20]) +
                               "\nRerun NUSA-Data-Store-upload with the same Parquet directory to retry.")

    def _put_all(self, relatives):
        """Upload files through the shared manager and return the errors left after retries."""
        pending, errors = list(relatives), []
        for attempt in range(1, 5):
            futures = {rel: self.manager.upload(str(self.out_root / rel), self.bucket, self.key(rel)) for rel in pending}
            pending = []
            for rel, future in futures.items():
                try:
                    future.result()
                except (BotoCoreError, ClientError, S3UploadFailedError, OSError) as exc:
                    pending.append(rel)
                    if attempt == 4:
                        errors.append(f"{rel}: {exc}")
            if not pending:
                break
            time.sleep(5 * attempt)
        return errors

    def _run(self):
        while True:
            with self.condition:
                while not self.jobs and not self.closed:
                    self.condition.wait()
                if not self.jobs:
                    return
                group_key, files, extra = self.jobs[0]
            self._set_rate()
            started = time.time()
            errors = self._put_all([rel for rel, _ in files])
            if not errors and extra:  # Catalogs and reference tables go up after their data.
                errors = self._put_all([Path(path).relative_to(self.out_root).as_posix() for path in extra])
            size = sum(s for _, s in files)
            if errors:
                self.failed += errors
                self.log(f"UPLOAD FAILED for {group_key}: {errors[0]}")
            else:
                if group_key:
                    self.state.add({"group": group_key, "event": "uploaded",
                                    "at": datetime.now(timezone.utc).isoformat()})
                if self.delete:
                    for rel, _ in files:
                        (self.out_root / rel).unlink(missing_ok=True)
                rate = size / max(0.1, time.time() - started)
                self.log(f"uploaded {group_key or 'catalogs'}: {len(files):,} files, {size / 1e9:.2f} GB, {rate / 1e6:.1f} MB/s")
            with self.condition:
                self.jobs.pop(0)
                self.pending_bytes -= size
                self.condition.notify_all()


# --- Orchestration ----------------------------------------------------------------------------

def _resources(workers, memory_limit):
    workers = workers or max(1, (os.cpu_count() or 2) - 2)
    if isinstance(workers, bool) or not isinstance(workers, int) or workers < 1:
        raise ValueError("workers must be a positive whole number")
    if memory_limit is None:
        try:
            import ctypes

            class Status(ctypes.Structure):
                _fields_ = [("length", ctypes.c_ulong), ("load", ctypes.c_ulong), ("total", ctypes.c_ulonglong),
                            ("avail", ctypes.c_ulonglong), ("pt", ctypes.c_ulonglong), ("pa", ctypes.c_ulonglong),
                            ("vt", ctypes.c_ulonglong), ("va", ctypes.c_ulonglong), ("ve", ctypes.c_ulonglong)]
            status = Status(length=ctypes.sizeof(Status))
            ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status))
            total = status.total
        except (AttributeError, OSError):
            total = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
        memory_limit = f"{max(512, int(total * 0.7 / workers / 2**20))}MB"
    else:
        memory_limit = str(memory_limit).strip()
        try:
            duckdb.connect(config={"memory_limit": memory_limit}).close()
        except duckdb.Error as exc:
            raise ValueError(f"Invalid memory limit {memory_limit!r}. Use a size such as 2GB.") from exc
    return workers, memory_limit


def build_store(bundle_zip, parquet_root, *, instruments=store.INSTRUMENTS, timeframes=store.TIMEFRAMES,
                derive=(), workers=None, memory_limit=None, upload=False, delete_uploaded=False,
                follow=False, idle_minutes=45, upload_backlog_bytes=40_000_000_000, upload_rate_bytes=None,
                upload_threads=32, env_file=None, log=print):
    """Convert a FirstRate Data bundle ZIP into the Parquet store and return the number of groups built.

    instruments and timeframes limit what is built. derive names instruments whose 5min, 30min
    and 1hour bars are computed from 1min bars instead of vendor archives. workers sets the
    conversion processes (default: CPU count minus 2) and memory_limit each one's DuckDB memory
    (default: 70% of RAM shared between them). With upload, each finished group is uploaded to
    the Vultr root in FRDATA_PARQUET_ROOT; delete_uploaded then removes local copies to save
    disk, and upload_rate_bytes caps the upload speed while a download is still adding to the
    bundle (useful when both share one line). With follow, the build keeps waiting for
    archives a running download is still adding, until none arrive for idle_minutes. Rerun with
    the same parquet_root to resume.
    """
    bundle = Path(bundle_zip).expanduser().resolve()
    out_root = Path(parquet_root).expanduser().resolve()
    out_root.mkdir(parents=True, exist_ok=True)
    workers, memory_limit = _resources(workers, memory_limit)
    groups = plan_groups(instruments, timeframes, derive)
    state = BuildState(out_root)
    manifest = bundle.with_name(bundle.name + ".manifest.jsonl")

    def upload_rate():
        # Cap uploads only while a download is still adding to the bundle.
        if not upload_rate_bytes:
            return None
        growing = manifest.exists() and time.time() - manifest.stat().st_mtime < 600
        return upload_rate_bytes if growing else None

    uploader = Uploader(out_root, store._upload_destination(env_file, pool=upload_threads), state,
                        delete_uploaded=delete_uploaded, threads=upload_threads, rate_bytes=upload_rate,
                        log=log) if upload else None
    tmp_root = out_root / ".NUSA-Data-Store-staging"
    shutil.rmtree(tmp_root, ignore_errors=True)
    (tmp_root / "spill").mkdir(parents=True)
    built_now, last_change, seen, failed = 0, time.time(), -1, {}
    try:
        if uploader:
            for group in groups:  # Finish uploads an earlier run left undone.
                if group.key in state.built and group.key not in state.uploaded:
                    files = state.files(group.key)
                    if all((out_root / rel).exists() for rel, _ in files):
                        datasets = state.built[group.key].get("outputs", {}).keys()
                        uploader.submit(group.key, files, extra=_write_catalogs(state, datasets, out_root))
                    else:
                        log(f"{group.key}: local files are gone before upload; rebuilding it")
                        del state.built[group.key]
        def new_pool():
            return ProcessPoolExecutor(workers, initializer=_worker_init,
                                       initargs=(1, memory_limit, str(tmp_root / "spill")))

        pool = new_pool()
        try:
            while True:
                records = frd.bundle_records(bundle)
                present = {r["path"]: r for r in records}
                if len(records) != seen:
                    seen, last_change = len(records), time.time()
                todo = [g for g in groups if g.key not in state.built and g.key not in failed]
                data_left = [g for g in todo if g.kind != "reference"]
                ready = [g for g in data_left if g.ready(present)]
                if not data_left:
                    ready = [g for g in todo if g.ready(present)]
                if not ready:
                    # A group of optional inputs that never arrived, such as a listing the API does not
                    # offer, is not waited for once everything else is built.
                    blocking = [g for g in todo if not all(path in g.optional for path in g.archives)]
                    if not blocking:
                        if uploader:
                            # Every catalog once more, in case an interrupted run left one behind.
                            uploader.submit(None, [], extra=_write_catalogs(state, _all_datasets(state), out_root))
                        if failed:
                            raise RuntimeError(f"{len(failed)} groups failed; rerun to retry them:\n  " + "\n  ".join(
                                f"{key}: {errors[0]}" + (f" (and {len(errors) - 1} more)" if len(errors) > 1 else "")
                                for key, errors in failed.items()))
                        break
                    if not follow or time.time() - last_change > idle_minutes * 60:
                        waiting = ", ".join(g.key for g in blocking[:5])
                        raise RuntimeError(f"{len(blocking)} groups are waiting for archives not in the bundle, "
                                           f"such as {waiting}.")
                    time.sleep(60)
                    continue
                for group in ready:
                    if uploader:
                        uploader.wait_below(upload_backlog_bytes)
                    started = time.time()
                    if group.kind == "reference":
                        with _quiet(duckdb.connect()) as con:
                            files = _build_reference(con, group, present, bundle, out_root, tmp_root)
                        entry = {"group": group.key, "event": "built", "outputs": {},
                                 "files": [[p.relative_to(out_root).as_posix(), p.stat().st_size] for p in files]}
                        state.add(entry)
                        if uploader:
                            uploader.submit(group.key, entry["files"])
                        log(f"built {group.key}: {len(files)} tables")
                        built_now += 1
                        continue
                    tasks, skipped = _tasks(group, present, bundle, out_root, tmp_root)
                    for attempt in (1, 2):
                        outputs, errors, dropped, repaired = {}, [], {}, {}
                        try:
                            futures = [pool.submit(_run_unit, task) for task in tasks]
                            for future in as_completed(futures):
                                try:
                                    result = future.result()
                                except BrokenProcessPool:
                                    raise
                                except Exception as exc:  # Finish the group, then skip it for this run.
                                    errors.append(str(exc))
                                    continue
                                for dataset, summary in result["outputs"].items():
                                    outputs.setdefault(dataset, []).append(dict(summary, symbol=result["symbol"]))
                                if result.get("dropped"):
                                    dropped[result["symbol"]] = result["dropped"]
                                if result.get("repaired"):
                                    repaired[result["symbol"]] = result["repaired"]
                            break
                        except BrokenProcessPool:
                            # A worker process died (for example out of memory); start fresh ones.
                            log(f"worker processes stopped during {group.key}; restarting them"
                                + ("" if attempt == 1 else " and giving up on this group"))
                            pool.shutdown(wait=False, cancel_futures=True)
                            pool = new_pool()
                            errors = ["worker processes stopped unexpectedly"]
                    if errors:
                        failed[group.key] = errors
                        log(f"FAILED {group.key}: {len(errors)} of {len(tasks)} symbols, such as {errors[0]}")
                        continue
                    entry = {"group": group.key, "event": "built", "outputs": outputs,
                             "at": datetime.now(timezone.utc).isoformat(), "dropped_rows": dropped,
                             "repaired_lines": repaired}
                    state.add(entry)
                    catalogs = _write_catalogs(state, outputs.keys(), out_root)
                    rows = sum(r["rows"] for results in outputs.values() for r in results)
                    files = state.files(group.key)
                    size = sum(s for _, s in files)
                    note = f", skipped {len(skipped)} unrecognized files" if skipped else ""
                    if dropped:
                        note += (f", dropped {sum(dropped.values())} malformed vendor rows in "
                                 + ", ".join(f"{k} ({v})" for k, v in sorted(dropped.items())[:5]))
                    if repaired:
                        note += (f", split {sum(repaired.values())} vendor lines holding two rows in "
                                 + ", ".join(f"{k} ({v})" for k, v in sorted(repaired.items())[:5]))
                    log(f"built {group.key}: {len(tasks):,} symbols, {rows:,} rows, {len(files):,} files, "
                        f"{size / 1e9:.2f} GB in {time.time() - started:.0f}s{note}")
                    if uploader:
                        uploader.submit(group.key, files, extra=catalogs)
                    built_now += 1
        finally:
            pool.shutdown()
    except Exception:
        log("The build stopped on an error:\n" + traceback.format_exc())
        raise
    finally:
        if uploader:
            uploader.close()
        shutil.rmtree(tmp_root, ignore_errors=True)
    return built_now


def upload_store(parquet_root, *, env_file=None, delete_uploaded=False, verify=True, upload_rate_bytes=None,
                 upload_threads=32, log=print):
    """Upload every built group that is not on Vultr yet, then check the bucket against the build.

    Return the number of groups uploaded. With verify, list the Vultr prefix and raise if a
    built file is missing or has a different size.
    """
    out_root = Path(parquet_root).expanduser().resolve()
    state = BuildState(out_root)
    if not state.built:
        raise FileNotFoundError(f"No build record ({STATE_NAME}) in {out_root}")
    destination = store._upload_destination(env_file, pool=upload_threads)
    uploader = Uploader(out_root, destination, state, delete_uploaded=delete_uploaded, threads=upload_threads,
                        rate_bytes=upload_rate_bytes, log=log)
    count = 0
    try:
        for key in list(state.built):
            if key in state.uploaded:
                continue
            files = state.files(key)
            missing = [rel for rel, _ in files if not (out_root / rel).exists()]
            if missing:
                raise FileNotFoundError(f"{key}: {len(missing)} local files are missing, such as {missing[0]}; rebuild it.")
            uploader.submit(key, files)
            count += 1
        uploader.submit(None, [], extra=_write_catalogs(state, _all_datasets(state), out_root))
    finally:
        uploader.close()
    if verify:
        verify_upload(out_root, env_file=env_file, log=log)
    return count


def verify_upload(parquet_root, *, env_file=None, log=print):
    """Compare every built file with the Vultr listing; raise if any is missing or a different size."""
    out_root = Path(parquet_root).expanduser().resolve()
    state = BuildState(out_root)
    bucket, prefix, options = store._upload_destination(env_file)
    remote = {}
    with closing(boto3.client("s3", **options)) as client:
        paginator = client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=f"{prefix}/" if prefix else ""):
            for item in page.get("Contents", []):
                remote[item["Key"][len(prefix) + 1:] if prefix else item["Key"]] = item["Size"]
    problems = []
    expected = 0
    for key in state.built:
        for rel, size in state.files(key):
            expected += 1
            if remote.get(rel) != size:
                problems.append(f"{rel}: local {size:,} bytes, Vultr {remote.get(rel)}")
    log(f"Vultr holds {len(remote):,} objects; {expected - len(problems):,} of {expected:,} built files match.")
    if problems:
        raise RuntimeError(f"{len(problems)} files differ on Vultr, such as:\n  " + "\n  ".join(problems[:20]))
    return len(remote)


# --- Command line -----------------------------------------------------------------------------

def _log(message):
    print(f"{datetime.now():%Y-%m-%d %H:%M:%S} {message}", flush=True)


def _positive_int(value):
    try:
        number = int(value)
    except ValueError:
        number = 0
    if number < 1:
        raise argparse.ArgumentTypeError("must be a positive whole number")
    return number


def main(argv=None):
    """Build the Parquet store from a FirstRate Data bundle ZIP, optionally uploading it."""
    ap = argparse.ArgumentParser(description="Build the multi-instrument Parquet store from a FirstRate Data bundle ZIP.")
    ap.add_argument("bundle_zip", help="Bundle ZIP made by NUSA-Data-Store-download")
    ap.add_argument("parquet_directory", help="Output folder for Parquet files and the build record")
    ap.add_argument("--instrument", action="append", choices=store.INSTRUMENTS,
                    help="Instrument to build; repeat for several (default: all)")
    ap.add_argument("--timeframe", action="append", choices=store.TIMEFRAMES,
                    help="Bar timeframe to build; repeat for several (default: all)")
    ap.add_argument("--derive-from-1min", action="append", default=[], metavar="INSTRUMENT",
                    choices=("stock", "etf", "crypto", "index", "fx"),
                    help="Compute this instrument's 5min, 30min and 1hour bars from its 1min bars")
    ap.add_argument("--workers", type=_positive_int, help="Conversion processes (default: CPU count minus 2)")
    ap.add_argument("--memory-limit", metavar="SIZE", help="DuckDB memory per process, such as 2GB")
    ap.add_argument("--upload", action="store_true", help="Upload each finished group to Vultr Object Storage")
    ap.add_argument("--delete-uploaded", action="store_true", help="Delete local Parquet files once uploaded")
    ap.add_argument("--upload-limit", type=float, metavar="MB_PER_S",
                    help="Cap upload speed in MB/s while a download is still adding to the bundle")
    ap.add_argument("--upload-threads", type=_positive_int, default=32,
                    help="Files uploaded at once (default: 32); raise it on a fast connection")
    ap.add_argument("--follow", action="store_true", help="Keep building as a running download adds archives")
    ap.add_argument("--env-file", help="Environment file for Vultr settings (default: .env)")
    args = ap.parse_args(argv)
    if args.delete_uploaded and not args.upload:
        ap.error("--delete-uploaded needs --upload")
    try:
        count = build_store(args.bundle_zip, args.parquet_directory,
                            instruments=tuple(args.instrument or store.INSTRUMENTS),
                            timeframes=tuple(args.timeframe or store.TIMEFRAMES), derive=tuple(args.derive_from_1min),
                            workers=args.workers, memory_limit=args.memory_limit, upload=args.upload,
                            delete_uploaded=args.delete_uploaded, follow=args.follow,
                            upload_rate_bytes=args.upload_limit * 1e6 if args.upload_limit else None,
                            upload_threads=args.upload_threads, env_file=args.env_file, log=_log)
        if args.upload:
            verify_upload(args.parquet_directory, env_file=args.env_file, log=_log)
        _log(f"Done: built {count} groups.")
    except (FileNotFoundError, ValueError, RuntimeError) as exc:
        sys.exit(str(exc))


def upload_main(argv=None):
    """Upload a built Parquet store to the configured Vultr root."""
    ap = argparse.ArgumentParser(description="Upload the built Parquet store to Vultr Object Storage and check it.")
    ap.add_argument("parquet_directory")
    ap.add_argument("--delete-uploaded", action="store_true", help="Delete local Parquet files once uploaded")
    ap.add_argument("--upload-limit", type=float, metavar="MB_PER_S", help="Cap upload speed in MB/s")
    ap.add_argument("--upload-threads", type=_positive_int, default=32, help="Files uploaded at once (default: 32)")
    ap.add_argument("--env-file", help="Environment file for Vultr settings (default: .env)")
    args = ap.parse_args(argv)
    try:
        count = upload_store(args.parquet_directory, env_file=args.env_file, delete_uploaded=args.delete_uploaded,
                             upload_rate_bytes=args.upload_limit * 1e6 if args.upload_limit else None,
                             upload_threads=args.upload_threads, log=_log)
    except (FileNotFoundError, ValueError, RuntimeError) as exc:
        sys.exit(str(exc))
    _log(f"Uploaded {count} groups.")


if __name__ == "__main__":
    main()
