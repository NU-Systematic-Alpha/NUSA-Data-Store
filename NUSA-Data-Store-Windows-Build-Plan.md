# NUSA-Data-Store Windows build plan

How to download the FirstRate Data Complete Bundle + Options into one ZIP, convert it to the Parquet store and upload it to Vultr Object Storage, on one Windows PC. The figures come from the December 2026 build.

## Summary

- **The bundle is 413 archives and about 254 GB zipped** with stocks and ETFs in the split and dividend adjusted series only. Unzipped, the CSVs are about 0.8–1 TB.
- **Use a wired connection.** On Wi-Fi (a 173 Mbps link) downloads and uploads shared about 17 MB/s in total, and an upload running during a download took its speed straight out of the download. Over wired Ethernet the same PC downloaded at 140–250 MB/s and uploaded to Vultr at up to 250 MB/s. That turns about 15 hours of transfers into about one.
- **The Parquet store is 193 GB in 587,783 files**, 0.76× the vendor ZIPs. Option chains are the most compact at 0.63×.
- **The disk needs about 300 GB free:** the bundle ZIP (254 GB), up to 40 GB of downloads in progress and up to 40 GB of Parquet waiting to upload.
- **Download, build and upload run at the same time.** The build converts each group of archives as it arrives and uploads it while the next one converts. Every step resumes after an interruption. Over Ethernet the CPU then bounds the total: 14 conversion processes took about an hour, most of it on option chains.
- **Vultr Standard Object Storage** includes 1 TB of storage and 1 TB of outbound transfer a month. The store uses about a fifth of the storage.

## Hardware

| Component | Spec | Role |
|---|---|---|
| CPU | AMD Ryzen 7 7800X3D (8 cores / 16 threads) | 14 DuckDB conversion processes, about 3 million rows a second |
| RAM | 32 GB | 70% shared between the conversion processes |
| SSD | about 300 GB free | Bundle ZIP, download staging and the Parquet upload backlog |
| Network | Wired Ethernet (2.5 GbE) | 140–250 MB/s down, up to 250 MB/s up to Vultr |

## Folder layout

```
C:\market-data\firstrate\FirstRate-Complete-Bundle.zip            the bundle (vendor archives, grouped by instrument)
C:\market-data\firstrate\FirstRate-Complete-Bundle.zip.manifest.jsonl   one line per stored archive
C:\market-data\firstrate\staging\                                   downloads in progress
C:\market-data\firstrate\logs\                                      download and build logs
C:\market-data\parquet\                                             build record and Parquet waiting to upload
```

Vultr destination: `s3://my-bucket/quotes/instrument=.../`, the layout the readers expect.

## One-time setup (Windows, PowerShell)

1. **Python and NUSA-Data-Store**. [Download the release wheel](README.md#install-the-release-wheel) and place it in `C:\market-data`.
   ```powershell
   winget install Python.Python.3.12
   cd C:\market-data
   py -m venv .venv
   .venv\Scripts\activate
   python -m pip install nusa_data_store-0.9.0-py3-none-any.whl
   NUSA-Data-Store-download --help
   ```
2. **`.env`** in `C:\market-data`, copied from `.env.example`.
   - `FIRSTRATE_DATA_KEY`: the user ID from your FirstRate Data customer page.
   - `FRDATA_PARQUET_ROOT`: your Vultr bucket and optional prefix.
   - The upload keys.
3. **Exclude the data folders from Defender real-time scanning** (admin PowerShell). Otherwise every one of several hundred thousand Parquet files gets scanned as it's written.
   ```powershell
   Add-MpPreference -ExclusionPath C:\market-data
   ```
4. **Keep the PC plugged in.** The download keeps Windows awake while it runs, so no power-plan change is needed.

## Run it

Start the download, then the build in a second window. The build follows the download and uploads each group as soon as it is converted.

```powershell
NUSA-Data-Store-download C:\market-data\firstrate\FirstRate-Complete-Bundle.zip

NUSA-Data-Store C:\market-data\firstrate\FirstRate-Complete-Bundle.zip C:\market-data\parquet `
  --upload --delete-uploaded --follow --upload-limit 7
```

`--upload-limit 7` caps uploads at 7 MB/s while the bundle is still growing and lifts the cap once the download stops. Use it only on Wi-Fi, where both directions share the link. On a wired connection, leave it out and add `--upload-threads 64`: most files are a few hundred KB, so more parallel uploads help.

Both commands resume when rerun with the same arguments:

- **Download:** partial downloads continue from where they stopped, and an interrupted append is rolled back.
- **Build:** groups already converted or uploaded are skipped.

When both finish, save the bundle's product page from your browser and check the result:

```powershell
NUSA-Data-Store-verify C:\market-data\firstrate\FirstRate-Complete-Bundle.zip "Complete Bundle.html" `
  --parquet-root C:\market-data\parquet --deep --report C:\market-data\firstrate\verify.json
```

The build already checks the upload itself. It lists the bucket and compares every file's size with the build record. Run `NUSA-Data-Store-upload C:\market-data\parquet` to retry any upload that failed.

## What to check

- **Download log:** no `FAILED` or `UNAVAILABLE` lines. Rerun the download to retry them.
- **Build log:** no `FAILED` lines. A group that fails is skipped for the rest of the run and retried on the next one.
- **Verification report:**
  - no missing archives and no CRC failures;
  - tickers listed on the page but missing from the archives are vendor-side gaps to raise with FirstRate Data.
- **Vultr console:** storage under the plan's included 1 TB.

## Decisions and measurements

- **Parallel downloads help only on a fast line.** On Wi-Fi eight streams gave the same 17 MB/s as one. Over Ethernet one stream reached 118 MB/s and eight reached 141 MB/s.
- **Don't derive 5min, 30min and 1hour bars from 1min bars.** On 137 million ETF bars the prices matched, but about 3% of the vendor's volumes differ by a few shares, and the vendor files hold bars the 1min files don't. Uploading, not downloading, bounds the total time, so deriving would save little. The builder still has `--derive-from-1min` for other uses.
- **Prices are stored as exact decimals.** Option chains are about half the size of plain DOUBLE columns and smaller than the vendor's ZIPs, which cuts upload time and teammates' downloads.
- **Vendor files are imperfect in small ways the builder handles.**
  - Three archives (two delisted-stock 1min archives and options 2023 Q3) use Deflate64, which Python's `zipfile` can't read; the package reads them with `inflate64`.
  - Some files mix CRLF and LF line endings.
  - Some daily futures contract rows leave out open interest.
  - One options file had two rows on one line, and one stock file ended in a row without a timestamp. The builder splits the first and drops the second, and the build log counts both.
  - Futures contracts and option quarters overlap between files; the later file supersedes the earlier one from its first row on.
- **The product page and the archives differ slightly.** About 620 tickers the page lists under their plain names are in the delisted archives as `TICKER-DELISTED`, and about 50 listed stocks are filed with the ETFs. The verification counts both as present. What is really absent:
  - 24 listed stocks and about 100–200 delisted ones, mostly SPAC units and warrants;
  - the RLS and VRO indices and the NZDILS FX cross;
  - futures contract months that haven't traded yet.

  About 2% of stock tickers start later than the page says.
- **Line speed is the limit.** On Wi-Fi at a 173 Mbps link rate, download plus upload never exceeded about 17 MB/s combined.

## Windows notes

- Activate the venv with `.venv\Scripts\activate`, not `source .venv/bin/activate`.
- Symbol folder names are uppercase (`symbol=SPY`). Unusual symbols are hex-encoded (`symbol=~…`), so case-insensitive NTFS and reserved names like `CON` aren't a problem.
- The build's working folder `.NUSA-Data-Store-staging` sits inside the Parquet folder, so that drive needs the free space.
