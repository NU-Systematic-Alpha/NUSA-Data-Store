"""Read a private multi-instrument market data store in Parquet with Python 3.9+.

The store holds the FirstRate Data bundle grouped by instrument: stock, ETF, futures,
crypto, index and FX bars in five timeframes, and end-of-day option chains. Download the
bundle into one ZIP, build the Parquet store and upload it to Vultr:
    NUSA-Data-Store-download C:\\market-data\\FirstRate-Bundle.zip
    NUSA-Data-Store C:\\market-data\\FirstRate-Bundle.zip C:\\market-data\\parquet --upload

Read:
    from NUSA_Data_Store import get_history
    bars = get_history("stock", "AAPL", "2024-01-02", "2024-01-31", timeframe="1min")
    chain = get_history("options", "SPY", "2024-01-02", "2024-01-05")

For Vultr, set FRDATA_PARQUET_ROOT to an s3:// URL and configure VULTR_S3_ENDPOINT,
VULTR_ACCESS_KEY_ID, VULTR_SECRET_ACCESS_KEY and VULTR_API_KEY. FRDATA_ROOT can also point
directly to the Parquet store. Vultr reads check Object Storage bandwidth through the Vultr
API before downloading.
"""

import os
import re
import shutil
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from datetime import date, datetime, time, timedelta
from pathlib import Path
from urllib.parse import urlsplit

import boto3
import duckdb
from botocore.config import Config
from dotenv import dotenv_values

from NUSA_Data_Store_vultr_bandwidth import VultrBandwidthError, VultrReadBudget

INSTRUMENTS = ("stock", "etf", "futures", "crypto", "index", "fx", "options")
TIMEFRAMES = ("1min", "5min", "30min", "1hour", "1day")
ADJUSTMENTS = {
    "stock": ("adj_splitdiv", "adj_split", "UNADJUSTED"),
    "etf": ("adj_splitdiv", "adj_split", "UNADJUSTED"),
    "futures": ("contin_UNadj", "contin_adj_ratio", "contin_adj_absolute", "contracts"),
}
DEFAULT_ADJUSTMENTS = {"stock": "adj_splitdiv", "etf": "adj_splitdiv", "futures": "contin_UNadj"}
REFERENCES = {
    "stock": ("tickers", "splits", "dividends", "ticker_changes", "delisted", "added"),
    "etf": ("tickers", "splits", "dividends"),
    "futures": ("tickers", "contract_dates"),
    "crypto": ("tickers",),
    "index": ("tickers",),
    "fx": ("tickers",),
    "options": (),
}
# Timeframes stored as one file per symbol and year; the others hold one file per symbol.
YEAR_FILES = ("1min", "5min")
OPTION_VALUES = ("strike", "last_price", "bid_price", "ask_price", "bid_iv", "ask_iv", "open_interest",
                 "volume", "delta", "gamma", "vega", "theta", "rho")
VULTR_READER_CONFIG = ("VULTR_S3_ENDPOINT", "VULTR_ACCESS_KEY_ID", "VULTR_SECRET_ACCESS_KEY")
PARQUET_SCAN = "read_parquet(?, hive_partitioning=false, union_by_name=true)"
_CONTRACT = re.compile(r"([FGHJKMNQUVXZ])(\d\d)")


def ident(name):
    return '"' + name.replace('"', '""') + '"'


def symbol_dir(symbol):
    # Keep usual names readable and map all other symbols to a path-safe key.
    if re.fullmatch(r"[A-Z0-9][A-Z0-9._-]*", symbol):
        return "symbol=" + symbol
    return "symbol=~" + symbol.encode("utf-8").hex().upper()


def dataset_path(instrument, timeframe=None, adjustment=None):
    """Return the store-relative folder of one dataset, such as instrument=stock/timeframe=1min/adjustment=adj_splitdiv."""
    parts = [f"instrument={instrument}"]
    if instrument != "options":
        parts.append(f"timeframe={timeframe}")
    if adjustment:
        parts.append(f"adjustment={adjustment}")
    return "/".join(parts)


def resolve_dataset(instrument, timeframe=None, adjustment=None):
    """Validate a dataset choice and fill in its defaults; return (instrument, timeframe, adjustment)."""
    instrument = str(instrument).strip().lower()
    if instrument not in INSTRUMENTS:
        raise ValueError(f"Unknown instrument {instrument!r}. Choose from {', '.join(INSTRUMENTS)}.")
    if instrument == "options":
        if timeframe not in (None, "1day"):
            raise ValueError("Options are end-of-day option chains; leave timeframe unset.")
        if adjustment is not None:
            raise ValueError("Options have no adjustment.")
        return instrument, None, None
    timeframe = "1day" if timeframe is None else str(timeframe)
    if timeframe not in TIMEFRAMES:
        raise ValueError(f"Unknown timeframe {timeframe!r}. Choose from {', '.join(TIMEFRAMES)}.")
    allowed = ADJUSTMENTS.get(instrument, ())
    if adjustment is None:
        adjustment = DEFAULT_ADJUSTMENTS.get(instrument)
    elif adjustment not in allowed:
        raise ValueError(f"{instrument} has {'adjustments ' + ', '.join(allowed) if allowed else 'no adjustment'}"
                         f", not {adjustment!r}.")
    return instrument, timeframe, adjustment


def get_available_columns(instrument, *, timeframe=None, adjustment=None):
    """Return the column names get_history returns for a dataset, in order."""
    instrument, timeframe, adjustment = resolve_dataset(instrument, timeframe, adjustment)
    if instrument == "options":
        return ["symbol", "trade_date", "expiry_date", "strike", "call_put", *OPTION_VALUES[1:]]
    columns = ["symbol"] + (["contract"] if adjustment == "contracts" else []) + \
        ["timestamp", "open", "high", "low", "close"]
    if instrument != "index":
        columns.append("volume")
    if instrument == "futures" and timeframe == "1day":
        columns.append("open_interest")
    return columns


def _column_sql(instrument, name):
    """Return the SELECT expression that gives one column a stable type across files."""
    if name in ("symbol", "contract", "call_put", "timestamp", "trade_date", "expiry_date"):
        return ident(name)
    if name == "open_interest" or (instrument == "options" and name == "volume"):
        return f"CAST({ident(name)} AS BIGINT) AS {ident(name)}"
    return f"CAST({ident(name)} AS DOUBLE) AS {ident(name)}"


def _ticker_symbol(ticker):
    symbol = str(ticker).strip().upper()
    if not symbol:
        raise ValueError("ticker cannot be empty")
    return symbol


def _contract_code(symbol, contract):
    """Return the full contract code, such as ESH24, from "H24", "h24" or "ESH24"."""
    code = str(contract).strip().upper()
    code = code[len(symbol):] if code.startswith(symbol) and len(code) > len(symbol) else code
    if not _CONTRACT.fullmatch(code):
        raise ValueError(f"Give a futures contract as a month code and two-digit year, such as H24, not {contract!r}.")
    return symbol + code


def _moment(value, label):
    """Return (datetime, has_time) for a date, datetime or ISO 8601 string."""
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            raise ValueError(f"{label} must be a naive date or time in the data's own clock "
                             "(US Eastern, or UTC for crypto).")
        return value, True
    if isinstance(value, date):
        return datetime.combine(value, time()), False
    text = str(value).strip()
    try:
        if len(text) == 10:
            return datetime.combine(date.fromisoformat(text), time()), False
        moment = datetime.fromisoformat(text.replace("T", " "))
    except ValueError as exc:
        raise ValueError(f"{label} must be an ISO date or date and time, not {value!r}") from exc
    if moment.tzinfo is not None:
        raise ValueError(f"{label} must not include a time zone.")
    return moment, True


def _window(start, end):
    """Return the half-open [low, high) range of times between inclusive start and end."""
    low, _ = _moment(start, "start")
    high, has_time = _moment(end, "end")
    high += timedelta(microseconds=1) if has_time else timedelta(days=1)
    if high <= low:
        raise ValueError("end precedes start")
    return low, high


def _configuration(env_file):
    path = Path(env_file).expanduser() if env_file is not None else Path(".env")
    if env_file is not None and not path.is_file():
        raise FileNotFoundError(f"Environment file not found: {path}")
    return {**dotenv_values(path, interpolate=False), **os.environ}


def _required_config(config, *names):
    missing = [name for name in names if not config.get(name)]
    if missing:
        raise ValueError(f"Set {', '.join(missing)} in your .env file or shell environment.")
    return tuple(config[name] for name in names)


def _configured_parquet_root(config):
    if config.get("FRDATA_PARQUET_ROOT"):
        return config["FRDATA_PARQUET_ROOT"]
    # FRDATA_ROOT is usually the FirstRate Data API URL; use it only when it names a Parquet store.
    root = config.get("FRDATA_ROOT") or ""
    if not root or root.lower().startswith(("http://", "https://")):
        raise ValueError(
            "Set FRDATA_PARQUET_ROOT to a local Parquet directory or a Vultr S3 URL "
            "such as s3://my-bucket/quotes."
        )
    return root


# --- Readers ------------------------------------------------------------------------------

def get_history(instrument, ticker, start, end, *, timeframe=None, adjustment=None, contract=None,
                columns=None, root=None, env_file=None):
    """Return one ticker's bars or option chains between two inclusive dates as a pandas DataFrame.

    instrument is stock, etf, futures, crypto, index, fx or options. Bars come in timeframe
    1min, 5min, 30min, 1hour or 1day (the default). adjustment picks the series: stock and
    ETF data is split and dividend adjusted (adj_splitdiv); futures default to the unadjusted
    continuous series (contin_UNadj) and also offer contin_adj_ratio, contin_adj_absolute and
    contracts (individual contracts). contract selects one futures contract, such as "H24" or
    "ESH24". start and end are dates, or date-times to cut intraday bars; times are US Eastern
    (UTC for crypto), as the data is stamped. Option chains are selected by trade date.

    Bars are sorted by time (by contract, then time, for individual contracts); option chains
    by trade date, expiry, strike and call/put. Raise LookupError when the store has no files
    for the ticker in those years; a matching ticker with no rows in range gives an empty frame.
    If root is omitted, use FRDATA_PARQUET_ROOT or FRDATA_ROOT from the environment or .env.
    """
    if contract is not None:
        if instrument != "futures":
            raise ValueError("contract applies only to futures.")
        if adjustment not in (None, "contracts"):
            raise ValueError("A single contract comes from adjustment='contracts'.")
        adjustment = "contracts"
    instrument, timeframe, adjustment = resolve_dataset(instrument, timeframe, adjustment)
    symbol = _ticker_symbol(ticker)
    available = get_available_columns(instrument, timeframe=timeframe, adjustment=adjustment)
    if columns is None:
        chosen = available
    else:
        if isinstance(columns, str) or not columns:
            raise ValueError("columns must be a nonempty sequence of column names")
        chosen = list(columns)
        unknown = [name for name in chosen if name not in available]
        if unknown:
            raise ValueError(f"Unknown columns {', '.join(unknown)}. Available: {', '.join(available)}")
    low, high = _window(start, end)
    years = range(low.year, (high - timedelta(microseconds=1)).year + 1)
    prefix = f"{dataset_path(instrument, timeframe, adjustment)}/{symbol_dir(symbol)}/"
    accept = _year_filter(years) if instrument == "options" or timeframe in YEAR_FILES else None
    projection = ", ".join(_column_sql(instrument, name) for name in chosen)
    if instrument == "options":
        where, params = "trade_date BETWEEN ? AND ?", [low.date(), (high - timedelta(microseconds=1)).date()]
        order = "trade_date, expiry_date, strike, call_put"
    else:
        where, params = '"timestamp" >= ? AND "timestamp" < ?', [low, high]
        order = '"timestamp"'
        if adjustment == "contracts":
            order = 'contract, "timestamp"'
            if contract is not None:
                where += " AND contract = ?"
                params.append(_contract_code(symbol, contract))
    with _store_reader([prefix], root, env_file, accept=accept) as (con, files):
        if not files:
            raise LookupError(f"No {instrument} files for {symbol} in {years[0]} through {years[-1]}")
        # ORDER BY may name stored columns the projection leaves out.
        return con.execute(
            f"SELECT {projection} FROM {PARQUET_SCAN} WHERE {where} ORDER BY {order}", [files, *params],
        ).fetchdf()


def get_available_dates(instrument, ticker, year, *, timeframe=None, adjustment=None, contract=None,
                        root=None, env_file=None):
    """Return the ticker's distinct dates with data in a year, as sorted datetime.date objects."""
    year = date(year, 1, 1).year
    column = "trade_date" if str(instrument).strip().lower() == "options" else "timestamp"
    try:
        frame = get_history(instrument, ticker, date(year, 1, 1), date(year, 12, 31), timeframe=timeframe,
                            adjustment=adjustment, contract=contract, columns=[column], root=root,
                            env_file=env_file)
    except LookupError:
        return []
    return sorted({value.date() if hasattr(value, "date") else value for value in frame[column]})


def get_ticker_info(instrument, *, timeframe=None, adjustment=None, root=None, env_file=None):
    """Return a DataFrame describing every ticker in a dataset: first and last time, rows, files and bytes.

    For futures contracts (adjustment="contracts") there is one row per contract.
    """
    instrument, timeframe, adjustment = resolve_dataset(instrument, timeframe, adjustment)
    name = "_contracts.parquet" if adjustment == "contracts" else "_symbols.parquet"
    key = f"{dataset_path(instrument, timeframe, adjustment)}/{name}"
    with _store_reader([key], root, env_file, exact=True) as (con, files):
        if not files:
            raise LookupError(f"No ticker list for {key}; the dataset has not been built.")
        return con.execute(f"SELECT * FROM {PARQUET_SCAN} ORDER BY ALL", [files]).fetchdf()


def get_available_tickers(instrument, *, timeframe=None, adjustment=None, day=None, root=None, env_file=None):
    """Return the sorted tickers in a dataset, optionally only those whose history spans a date.

    With day, a ticker is included when its first and last dates bracket that day.
    """
    try:
        info = get_ticker_info(instrument, timeframe=timeframe, adjustment=adjustment, root=root, env_file=env_file)
    except LookupError:
        return []
    if day is not None:
        day = date.fromisoformat(str(day)) if not isinstance(day, date) else day
        day = day.date() if isinstance(day, datetime) else day
        first = info["first"].map(lambda v: v.date() if hasattr(v, "date") else v)
        last = info["last"].map(lambda v: v.date() if hasattr(v, "date") else v)
        info = info[(first <= day) & (last >= day)]
    return sorted(set(info["symbol"]))


def get_reference(instrument, name, *, root=None, env_file=None):
    """Return a reference table as a DataFrame, such as get_reference("stock", "dividends").

    Tables: stock tickers, splits, dividends, ticker_changes, delisted and added; etf tickers,
    splits and dividends; futures tickers and contract_dates (the contract behind each date of
    the continuous series); crypto, index and fx tickers.
    """
    instrument = str(instrument).strip().lower()
    if instrument not in INSTRUMENTS:
        raise ValueError(f"Unknown instrument {instrument!r}. Choose from {', '.join(INSTRUMENTS)}.")
    if name not in REFERENCES[instrument]:
        choices = ", ".join(REFERENCES[instrument]) or "none"
        raise ValueError(f"{instrument} reference tables: {choices}.")
    key = f"instrument={instrument}/reference/{name}.parquet"
    with _store_reader([key], root, env_file, exact=True) as (con, files):
        if not files:
            raise LookupError(f"No reference table at {key}")
        return con.execute(f"SELECT * FROM {PARQUET_SCAN}", [files]).fetchdf()


def _year_filter(years):
    wanted = {str(y) for y in years}

    def accept(relative):
        match = re.match(r"year=(\d{4})/", relative)
        return bool(match) and match.group(1) in wanted
    return accept


def _local_files(root, prefixes, accept, exact):
    if re.match(r"[a-zA-Z][a-zA-Z0-9+.-]+://", root):
        raise ValueError("Use a local directory or a Vultr S3 URL such as s3://my-bucket/quotes.")
    files = []
    for prefix in prefixes:
        target = Path(root) / prefix
        if exact:
            files.extend([target] if target.is_file() else [])
            continue
        if not target.is_dir():
            continue
        for path in sorted(target.rglob("*.parquet")):
            relative = path.relative_to(target).as_posix()
            if not relative.startswith("_") and "/_" not in relative and (accept is None or accept(relative)):
                files.append(path)
    return files


@contextmanager
def _store_reader(prefixes, root, env_file, *, accept=None, exact=False):
    """Yield a DuckDB connection and the local paths of the matching Parquet files.

    On Vultr the files are listed, checked against the bandwidth budget and downloaded to a
    temporary folder that is removed afterwards.
    """
    config = _configuration(env_file)
    root = str(root or _configured_parquet_root(config)).rstrip("/")
    with ExitStack() as resources, duckdb.connect() as con:
        if root.startswith("s3://"):
            staging = resources.enter_context(tempfile.TemporaryDirectory(prefix="NUSA-Data-Store-vultr-read-"))
            bucket, base, options = _vultr_destination(root, *_required_config(config, *VULTR_READER_CONFIG))
            budget = _vultr_budget(config)
            with closing(boto3.client("s3", **options)) as client:
                objects = _list_objects(client, bucket, base, prefixes, accept=accept, exact=exact)
                files = _download_objects(client, bucket, objects, Path(staging), budget=budget)
        else:
            files = [str(path) for path in _local_files(root, prefixes, accept, exact)]
        yield con, files


def get_remaining_budget(*, env_file=None):
    """Return the bytes Vultr reads may still download this UTC month.

    The figure is VULTR_BANDWIDTH_LIMIT_BYTES minus the subscription's outbound
    transfer reported by the Vultr API. Recent downloads may not be included yet.
    """
    return _vultr_budget(_configuration(env_file)).remaining_bytes()


def _vultr_budget(config):
    api_key, access_key = _required_config(config, "VULTR_API_KEY", "VULTR_ACCESS_KEY_ID")
    return VultrReadBudget(api_key, access_key, config.get("VULTR_BANDWIDTH_LIMIT_BYTES"))


def _list_objects(client, bucket, base, prefixes, *, accept=None, exact=False):
    paginator = client.get_paginator("list_objects_v2")
    objects = []
    for prefix in prefixes:
        full = "/".join(filter(None, (base, prefix)))
        for page in paginator.paginate(Bucket=bucket, Prefix=full):
            for item in page.get("Contents", []):
                relative = item["Key"][len(full):]
                if exact:
                    if item["Key"] == full:
                        objects.append(item)
                elif (relative.endswith(".parquet") and not relative.startswith("_") and "/_" not in relative
                      and (accept is None or accept(relative))):
                    objects.append(item)
    return objects


def _download_objects(client, bucket, objects, staging, *, budget):
    if not objects:
        return []
    if any(type(item.get("Size")) is not int or item["Size"] < 0 for item in objects):
        raise VultrBandwidthError("Vultr did not return a valid size for every selected Parquet file.")
    budget.check(sum(item["Size"] for item in objects))

    def download(entry):
        number, item = entry
        path = staging / f"{number}.parquet"
        response = client.get_object(Bucket=bucket, Key=item["Key"], IfMatch=item["ETag"])
        with closing(response["Body"]) as body:
            if response.get("ContentLength") != item["Size"]:
                raise VultrBandwidthError("Vultr returned a download size different from the listed object size.")
            with path.open("wb") as out:
                shutil.copyfileobj(body, out)
        return str(path)

    if len(objects) == 1:
        return [download((0, objects[0]))]
    with ThreadPoolExecutor(max_workers=16) as pool:
        return list(pool.map(download, enumerate(objects)))


def _vultr_destination(root, endpoint, access_key, secret_key, pool=64):
    destination = urlsplit(root)
    if (destination.scheme != "s3" or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", destination.netloc)
            or destination.query or destination.fragment):
        raise ValueError("Set the Vultr root to an S3 URL such as s3://my-bucket/quotes.")
    hostname = endpoint.strip().lower().removeprefix("https://").rstrip("/")
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]*\.vultrobjects\.com", hostname):
        raise ValueError("Set VULTR_S3_ENDPOINT to the regional hostname, such as ewr1.vultrobjects.com.")
    client_options = {
        "endpoint_url": f"https://{hostname}",
        "region_name": "us-east-1",
        "aws_access_key_id": access_key,
        "aws_secret_access_key": secret_key,
        "config": Config(
            signature_version="s3v4",
            s3={"addressing_style": "path" if "." in destination.netloc else "virtual"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
            retries={"max_attempts": 10, "mode": "standard"},
            max_pool_connections=max(pool, 64),
        ),
    }
    return destination.netloc, destination.path.strip("/"), client_options


def _upload_destination(env_file, pool=64):
    config = _configuration(env_file)
    root = _configured_parquet_root(config)
    values = _required_config(
        config, "VULTR_S3_ENDPOINT", "VULTR_UPLOAD_ACCESS_KEY_ID", "VULTR_UPLOAD_SECRET_ACCESS_KEY",
    )
    return _vultr_destination(root, *values, pool=pool)


# --- Building and uploading (implemented in NUSA_Data_Store_build) --------------------------

def build_store(bundle_zip, parquet_root, **options):
    """Convert a FirstRate Data bundle ZIP into the Parquet store; see NUSA_Data_Store_build.build_store."""
    from NUSA_Data_Store_build import build_store as build

    return build(bundle_zip, parquet_root, **options)


def upload_store(parquet_root, **options):
    """Upload built Parquet files that are not on Vultr yet; see NUSA_Data_Store_build.upload_store."""
    from NUSA_Data_Store_build import upload_store as upload

    return upload(parquet_root, **options)


def main():
    """Build the Parquet store from a bundle ZIP (the NUSA-Data-Store command)."""
    from NUSA_Data_Store_build import main as build_main

    build_main()


def upload_main():
    """Upload a built Parquet store (the NUSA-Data-Store-upload command)."""
    from NUSA_Data_Store_build import upload_main as upload

    upload()


if __name__ == "__main__":
    main()
