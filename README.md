# NUSA-Data-Store

Query stocks, ETFs, futures, crypto, indices, FX and options from one Parquet store grouped by financial instrument. A single person downloads the FirstRate Data bundle, builds the store once and shares read access with teammates. The market data lives on your disk or in a private Vultr Object Storage bucket.

## Install NUSA-Data-Store

Use Python 3.9 or newer. Pip installs pandas, a compatible DuckDB version from `>=1.4.5,<3`, and inflate64, which reads the Deflate64 compression some FirstRate Data archives use. Installing from GitHub requires read access to the private repository. [NUSA-Data-Store on GitHub](https://github.com/NU-Systematic-Alpha/NUSA-Data-Store)

### Set up your Python environment

Activate your existing project environment or create one from your research project directory on macOS.

```bash
python3 --version
python3 -m venv .venv
source .venv/bin/activate
```

### Install the release wheel

Sign in to GitHub and download the [NUSA-Data-Store v0.9.0 wheel](https://github.com/NU-Systematic-Alpha/NUSA-Data-Store/releases/download/v0.9.0/nusa_data_store-0.9.0-py3-none-any.whl). Run this command from the download directory.

```bash
python -m pip install --upgrade nusa_data_store-0.9.0-py3-none-any.whl
```

### Build and install a wheel

Run these commands from the repository checkout.

```bash
python -m pip install build
python -m build
python -m pip install --upgrade dist/nusa_data_store-0.9.0-py3-none-any.whl
```

### Install from a local checkout

Run this in the directory containing `pyproject.toml`. For development, use `python -m pip install -e .`.

```bash
python -m pip install --upgrade .
```

### Install from GitHub over SSH

With GitHub SSH configured, install from the `v0.9.0` release tag.

```bash
python -m pip install --upgrade "git+ssh://git@github.com/NU-Systematic-Alpha/NUSA-Data-Store.git@v0.9.0"
```

### Verify the installation

```bash
python -m pip show NUSA-Data-Store
NUSA-Data-Store --help
NUSA-Data-Store-upload --help
NUSA-Data-Store-download --help
NUSA-Data-Store-verify --help
```

Check that pip reports version `0.9.0`.

## What the store holds

Each instrument is a separate group of datasets, one per timeframe and adjustment. Bars are stamped at the start of each period.

| Instrument | Contents | Timeframes | `adjustment` | Clock |
| --- | --- | --- | --- | --- |
| `stock` | US stocks, including delisted tickers with a `-DELISTED` suffix | `1min`, `5min`, `30min`, `1hour`, `1day` | `adj_splitdiv` (split and dividend adjusted) | US Eastern |
| `etf` | US ETFs | same | `adj_splitdiv` | US Eastern |
| `futures` | Continuous futures and individual contracts | same | `contin_UNadj` (default), `contin_adj_ratio`, `contin_adj_absolute`, `contracts` | US Eastern |
| `crypto` | Crypto currencies | same | none | UTC |
| `index` | US and major world indices | same | none | US Eastern |
| `fx` | FX crosses | same | none | US Eastern |
| `options` | End-of-day option chains from 2010 for stocks, ETFs and indices | end of day | none | trade date |

Bars have `symbol`, `timestamp`, `open`, `high`, `low`, `close` and `volume` columns. Index bars have no volume. Daily futures bars add `open_interest`, and individual contracts add `contract`, such as `ESH24`. Option chains have `symbol`, `trade_date`, `expiry_date`, `strike`, `call_put` (`C` or `P`), `last_price`, `bid_price`, `ask_price`, `bid_iv`, `ask_iv`, `open_interest`, `volume`, `delta`, `gamma`, `vega`, `theta` and `rho`.

## Read a ticker

```python
from NUSA_Data_Store import get_history

aapl = get_history("stock", "AAPL", "2024-01-02", "2024-01-31", timeframe="1min")
spy = get_history(
    "options", "SPY", "2024-01-02", "2024-01-05",
    columns=["trade_date", "expiry_date", "strike", "call_put", "bid_price", "ask_price"],
)
es = get_history("futures", "ES", "2024-03-01", "2024-03-31", adjustment="contin_adj_ratio")
esm24 = get_history("futures", "ES", "2024-03-01", "2024-03-31", timeframe="1hour", contract="M24")
btc = get_history("crypto", "BTC", "2024-03-01 09:30", "2024-03-01 16:00", timeframe="5min")
```

`get_history(instrument, ticker, start, end, *, timeframe=None, adjustment=None, contract=None, columns=None, root=None, env_file=None)` returns a pandas DataFrame.

- **timeframe:** `1min`, `5min`, `30min`, `1hour` or `1day` (the default). Leave it unset for options.
- **adjustment:** the series to read. Stocks and ETFs use `adj_splitdiv`. Futures default to `contin_UNadj`. Use `contracts` for every individual contract of a futures root, or pass `contract` (such as `"M24"` or `"ESM24"`) for one contract.
- **start and end:** inclusive. Pass `YYYY-MM-DD` strings, `datetime.date` objects or, to cut intraday bars, date-times such as `"2024-01-02 09:30"`. Times are in the data's own clock: US Eastern, or UTC for crypto. Option chains are selected by trade date.
- **sort order:** bars are sorted by time (by contract, then time, for individual contracts). Option chains are sorted by trade date, expiry, strike and call/put.
- **columns:** the columns to return in that order. Omit it to return every column.

A ticker with no files in the requested years raises `LookupError`. If files exist and there are no rows in the range, the result is an empty DataFrame. In a notebook, select the Python environment where you installed the package.

## Discover available data

The discovery functions accept the same `timeframe`, `adjustment`, `root` and `env_file` arguments as `get_history`. Every dataset keeps a small ticker list, so they download kilobytes rather than market data.

```python
from NUSA_Data_Store import (
    get_available_columns, get_available_dates, get_available_tickers, get_reference, get_ticker_info,
)

columns = get_available_columns("futures", timeframe="1day")
etfs = get_available_tickers("etf", day="2024-01-03")
info = get_ticker_info("stock", timeframe="1min")
dates = get_available_dates("options", "SPY", 2024)
dividends = get_reference("stock", "dividends")
```

- **`get_available_columns`** returns the columns `get_history` returns for a dataset.
- **`get_available_tickers`** returns sorted tickers. With `day`, it keeps only tickers whose first and last dates bracket that day.
- **`get_ticker_info`** returns each ticker's first and last time, rows, files and bytes, with one row per contract for `adjustment="contracts"`.
- **`get_available_dates`** returns the sorted `datetime.date` values with data for one ticker in a year. It reads that ticker's files.
- **`get_reference`** returns reference tables:
  - **stock:** `tickers` (names and date ranges), `splits`, `dividends`, `ticker_changes`, `delisted` and `added`.
  - **etf:** `tickers`, `splits` and `dividends`.
  - **futures:** `tickers` and `contract_dates` (the contract behind each date of the continuous series).
  - **crypto, index and fx:** `tickers`.

`INSTRUMENTS`, `TIMEFRAMES`, `ADJUSTMENTS` and `REFERENCES` list the valid choices. See the [example notebook](examples/NUSA-Data-Store-Read-from-Vultr.ipynb) for a complete read workflow.

## Configure Vultr Standard Object Storage

Copy `.env.example` to `.env` in your working directory and fill in the credentials for the operation you need. Set `FRDATA_PARQUET_ROOT` to your Parquet location and `VULTR_S3_ENDPOINT` to the regional hostname for your subscription. Shell variables override values in the environment file. [Environment template](.env.example) · [Vultr Object Storage endpoints](https://docs.vultr.com/support/products/storage/object-storage/what-are-the-available-vultr-object-storage-locations) · [Vultr S3 credentials](https://docs.vultr.com/products/storage/object-storage/management/manage-credentials)

| Variable | Value |
| --- | --- |
| `FRDATA_PARQUET_ROOT` | Local Parquet directory, such as `./parquet`, or Vultr bucket and optional prefix, such as `s3://my-bucket/quotes` |
| `FRDATA_ROOT` | FirstRate Data API endpoint for downloads, or the Parquet location when `FRDATA_PARQUET_ROOT` is unset |
| `FIRSTRATE_DATA_KEY` | FirstRate Data user ID from your customer download page, needed only to download the bundle |
| `VULTR_S3_ENDPOINT` | Regional S3 hostname, for example `ewr1.vultrobjects.com` |
| `VULTR_ACCESS_KEY_ID` | Reader's S3 access key |
| `VULTR_SECRET_ACCESS_KEY` | Reader's S3 secret key |
| `VULTR_UPLOAD_ACCESS_KEY_ID` | Uploader's S3 access key |
| `VULTR_UPLOAD_SECRET_ACCESS_KEY` | Uploader's S3 secret key |
| `VULTR_BANDWIDTH_LIMIT_BYTES` | Optional monthly outbound budget from `0` to `1000000000000` bytes. Defaults to `1000000000000` (1 TB). |
| `VULTR_API_KEY` | Vultr management API key. Required for Vultr reads, which check Object Storage bandwidth before downloading. Allow the reader's IP address under the key's access control. |

Omit `root` to use the configured Parquet location. Use `get_history(..., env_file=".env.vultr")` if you saved the settings in `.env.vultr`. The FirstRate Data license allows users within one institution to share the data; don't give access to anyone outside it. [FirstRate Data license](https://firstratedata.com/about/license)

### Vultr download budget

Standard Object Storage includes 1 TB of outbound transfer per month. Inbound transfer is unlimited. NUSA-Data-Store lists the Parquet objects for the requested ticker and years, then finds the Object Storage subscription whose access key matches `VULTR_ACCESS_KEY_ID` and requests its detailed view (`GET https://api.vultr.com/v2/object-storage/{id}` with the JSON body `{"schema": "members_detail"}`). It sums the daily `tx_bytes` in `bw_array` for the current UTC month. If the combined object size exceeds `VULTR_BANDWIDTH_LIMIT_BYTES` minus that outbound usage, the read fails before any download. Each ticker is stored as one file, or one file per year for `1min` and `5min` bars and option chains, and the time and column filters apply after those files are downloaded. Call `get_remaining_budget()` (optionally with `env_file=`) to get the bytes left this month as an integer. [Vultr Object Storage billing](https://docs.vultr.com/support/platform/billing/how-is-object-storage-billed)

The figure covers the whole subscription, so traffic from other users, machines and tools counts too. Vultr updates it periodically, so recent downloads may not be included yet. The detailed view is not part of Vultr's published API reference and could change. Check Object Storage outbound traffic under **Usage Data** in the Vultr console. [Vultr Object Storage usage](https://docs.vultr.com/products/storage/object-storage/management/monitor-object-storage)

## Build the store

Building takes three steps: download the bundle, check it, then convert it to Parquet and upload it. Set `FIRSTRATE_DATA_KEY` for the download and the Vultr upload credentials for the upload. The FirstRate Data download links stay live only while your subscription is active, so download within the first month.

### 1. Download the bundle into one ZIP

```bash
NUSA-Data-Store-download ./FirstRate-Bundle.zip
```

The download stores every full-history archive the FirstRate Data API serves, unchanged, in one ZIP grouped by instrument:

- `stock/full/1min/adj_splitdiv/stock_A_full_1min_adj_splitdiv.zip`, and the delisted tickers under `stock/delisted/...`
- `futures/continuous/...` and `futures/contracts/...`
- `options/2024/options_2024_q1.zip`
- splits, dividends, ticker listings and futures contract dates under `<instrument>/meta/`

Stocks and ETFs default to the split and dividend adjusted series. Add `--equity-adjustment adj_split` or `--equity-adjustment UNADJUSTED` to include the others. Limit the download with `--instrument`.

Every archive is checked against the server's MD5 ETag and its ZIP CRCs before it joins the bundle. The bundle's manifest, `FirstRate-Bundle.zip.manifest.jsonl`, lists each stored archive and the files in it, and `MANIFEST.json` inside the ZIP repeats it once the download completes.

Downloads are staged in a `staging` folder beside the ZIP, capped by `--staging-limit-gb` (40 by default), and each archive is moved into the bundle as soon as it passes. The disk holds at most the bundle plus the staging limit. Rerun the same command to resume after an interruption: partial downloads continue where they stopped, and an append cut short is rolled back.

The full bundle with split and dividend adjusted stocks and ETFs was about 254 GB in December 2026: 413 archives.

### 2. Check it against the product page

Save the bundle's product page from your browser, then run:

```bash
NUSA-Data-Store-verify ./FirstRate-Bundle.zip "Complete Bundle.html" --report verify.json
```

The report covers three things:

- **Archives:** any missing archive or one that failed its checks.
- **Tickers:** for each instrument and timeframe, the tickers on the page that no archive contains. FirstRate Data publishes no options ticker list as data, so options are checked quarter by quarter against the options count the page states.
- **History:** add `--parquet-root ./parquet` after building to also compare each ticker's first bar with the page's start date.

Add `--deep` to recompute every archive's CRC from the bundle.

### 3. Build Parquet and upload it

```bash
NUSA-Data-Store ./FirstRate-Bundle.zip ./parquet --upload --delete-uploaded
```

The build converts each vendor file into `instrument=<instrument>/timeframe=<timeframe>/adjustment=<adjustment>/symbol=<SYMBOL>/`:

- **One file per ticker:** `data.parquet` for `30min`, `1hour` and `1day` bars.
- **One file per year:** `year=<YYYY>/data_0.parquet` for `1min` and `5min` bars and option chains (`instrument=options/symbol=<SYMBOL>/year=<YYYY>/`).
- **Catalogs and references:** each dataset folder gets `_symbols.parquet` (and `_contracts.parquet` for futures contracts), and each instrument gets `reference/` tables.

When several vendor files cover one ticker, the later file supersedes the earlier one from its first row on. This applies to a futures contract in both the archive and the update file, and to option quarters.

**Storage format.** Prices, strikes, implied volatilities and Greeks are stored as `DECIMAL` at the smallest scale that reproduces every vendor value exactly, and counts as integers. Values that don't fit stay `DOUBLE`. Files use zstd and the Parquet V2 encodings, and option chains are ordered by contract. Option chains come out about half the size of plain `DOUBLE` columns and smaller than the vendor's ZIPs, which cuts upload time and every reader's download. `get_history` returns prices as `float64` and sorts the result as described above.

**Performance.** The build runs one DuckDB process per CPU core minus two, sharing 70% of RAM. Raise or lower that with `--workers` and `--memory-limit`.

**Upload.** With `--upload`, each finished group of files is uploaded on a background thread, 32 files at a time, while the next group builds. `--delete-uploaded` removes local copies once they are on Vultr, so the disk needs only the bundle and a 40 GB upload backlog. After the build, the uploader lists the bucket and checks that every file is there at its local size.

**Resuming.** The build keeps a record, `_build_state.jsonl`, in the output folder: rerun the same command to resume. Add `--follow` to start building while `NUSA-Data-Store-download` is still running; the build converts each group as soon as its archives arrive. Limit a build with `--instrument` and `--timeframe`.

To upload a build made without `--upload`, or to retry failed uploads:

```bash
NUSA-Data-Store-upload ./parquet
NUSA-Data-Store-upload ./parquet --env-file .env.writer
```

All four steps are also available in Python: `download_bundle` and `verify_bundle` in `NUSA_Data_Store_firstrate`, and `build_store` and `upload_store` in `NUSA_Data_Store`.

## Publish to PyPI for installation by name

Public PyPI makes the package source publicly downloadable. Use an available distribution name in `pyproject.toml` and a PyPI account authorized for that name. From the source directory, build in a clean `dist/` and upload the resulting archives. Twine accepts your PyPI API token at its credential prompt.

```bash
python -m pip install build twine
python -m build
python -m twine check dist/*
python -m twine upload dist/*
```

After publishing under this distribution name, readers can install it with `python -m pip install NUSA-Data-Store` and import it with `from NUSA_Data_Store import get_history`.
