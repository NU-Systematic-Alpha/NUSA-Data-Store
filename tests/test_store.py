"""Tests for NUSA-Data-Store. Run from the repository root: python -m unittest discover -s tests

Run from any other folder to test the installed package instead of the checkout.
"""

import json
import os
import tempfile
import unittest
import zipfile
from datetime import date, datetime
from pathlib import Path

import NUSA_Data_Store as store
import NUSA_Data_Store_build as build
import NUSA_Data_Store_firstrate as frd


def vendor_zip(path, members):
    """Write a vendor-style archive: {name: text} becomes deflated members."""
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, text in members.items():
            archive.writestr(name, text)
    return path


def add_to_bundle(bundle, entries):
    """Store vendor archives in a bundle and record them the way the downloader does."""
    for arcname, source in entries:
        located = bundle.append([(arcname, source)])[arcname]
        bundle.record({"path": arcname, "size": located[2], "header_offset": located[0],
                       "data_offset": located[1], "crc_verified": True,
                       "members": frd._inspect_zip(str(source))})


class LayoutTests(unittest.TestCase):
    def test_resolve_dataset_defaults_and_errors(self):
        self.assertEqual(store.resolve_dataset("stock"), ("stock", "1day", "adj_splitdiv"))
        self.assertEqual(store.resolve_dataset("FUTURES", "1min"), ("futures", "1min", "contin_UNadj"))
        self.assertEqual(store.resolve_dataset("crypto", "5min"), ("crypto", "5min", None))
        self.assertEqual(store.resolve_dataset("options"), ("options", None, None))
        for args in (("bonds",), ("stock", "2min"), ("crypto", "1day", "adj_split"), ("options", "1min")):
            with self.assertRaises(ValueError):
                store.resolve_dataset(*args)

    def test_paths(self):
        self.assertEqual(store.dataset_path("stock", "1min", "adj_splitdiv"),
                         "instrument=stock/timeframe=1min/adjustment=adj_splitdiv")
        self.assertEqual(store.dataset_path("fx", "1day"), "instrument=fx/timeframe=1day")
        self.assertEqual(store.dataset_path("options"), "instrument=options")
        self.assertEqual(store.symbol_dir("AA.B-DELISTED"), "symbol=AA.B-DELISTED")
        self.assertTrue(store.symbol_dir("a/b").startswith("symbol=~"))

    def test_window_and_contracts(self):
        self.assertEqual(store._window("2024-01-02", "2024-01-02"),
                         (datetime(2024, 1, 2), datetime(2024, 1, 3)))
        low, high = store._window("2024-01-02 09:30", date(2024, 1, 2))
        self.assertEqual((low, high), (datetime(2024, 1, 2, 9, 30), datetime(2024, 1, 3)))
        with self.assertRaises(ValueError):
            store._window("2024-01-03", "2024-01-02")
        self.assertEqual(store._contract_code("ES", "h24"), "ESH24")
        self.assertEqual(store._contract_code("ES", "ESM24"), "ESM24")
        with self.assertRaises(ValueError):
            store._contract_code("ES", "2024")

    def test_catalog_and_plan(self):
        catalog = frd.bundle_catalog(through=date(2026, 12, 9))
        archives = [a for a in catalog if not a.optional]
        self.assertEqual((len(catalog), len(archives)), (413, 403))
        self.assertEqual(sum(a.path.startswith("options/") for a in archives), 68)
        self.assertFalse(any("adj_split/" in a.path or "UNADJUSTED" in a.path for a in archives))
        groups = {g.key: g for g in build.plan_groups(timeframes=("1day",))}
        self.assertEqual(len(groups["stock/delisted/1day/adj_splitdiv"].archives), 6)
        self.assertEqual(len(groups["futures/contracts/1day"].archives), 2)
        derived = {g.key: g for g in build.plan_groups(("stock",), derive=("stock",))}
        self.assertFalse(any("/5min/" in key for key in derived))
        self.assertEqual(derived["stock/full/1min/adj_splitdiv/stock_A_full_1min_adj_splitdiv.zip"].derive,
                         ("5min", "30min", "1hour"))

    def test_member_names(self):
        self.assertEqual(frd._member_ticker("AA.B-DELISTED_full_1day_adjsplitdiv.txt"), "AA.B-DELISTED")
        self.assertEqual(frd._member_ticker("SPY_2026_q4_option_chain.txt"), "SPY")
        self.assertEqual(frd._member_ticker("A6_F25_1day.txt"), "A6")
        self.assertEqual(frd._contract_name("A6_F25_1day.txt"), "A6F25")


class EtagTests(unittest.TestCase):
    def test_single_and_multipart(self):
        import hashlib

        data = os.urandom(250_000)
        check = frd._EtagCheck(hashlib.md5(data).hexdigest(), len(data))
        check.update(data[:1000])
        check.update(data[1000:])
        self.assertTrue(check.result())
        size = 8 * 1024 * 1024
        big = os.urandom(size * 2 + 5)
        parts = [big[i:i + size] for i in range(0, len(big), size)]
        etag = hashlib.md5(b"".join(hashlib.md5(p).digest() for p in parts)).hexdigest() + "-3"
        check = frd._EtagCheck(etag, len(big))
        for i in range(0, len(big), 1_000_003):
            check.update(big[i:i + 1_000_003])
        self.assertTrue(check.result())
        self.assertFalse(frd._EtagCheck("0" * 32, 3).result())


class BundleZipTests(unittest.TestCase):
    def test_append_recover_and_read_back(self):
        with tempfile.TemporaryDirectory() as work:
            work = Path(work)
            source = vendor_zip(work / "src.zip", {"BTC_full_1day.txt": "2024-01-02,1,2,0.5,1.5,10\n"})
            bundle = frd.BundleZip(work / "bundle.zip")
            add_to_bundle(bundle, [("crypto/full/1day/crypto_full_1day.zip", source)])
            names = bundle.names()
            # Interrupt an append: back up the tail, then overwrite the central directory.
            with zipfile.ZipFile(bundle.path) as archive:
                offset = archive.start_dir
            tail = bundle.path.read_bytes()[offset:]
            bundle.tail.write_bytes(tail)
            bundle.tail_state.write_text(json.dumps({"offset": offset, "length": len(tail)}))
            with bundle.path.open("r+b") as handle:
                handle.seek(offset)
                handle.write(os.urandom(4096))
            recovered = frd.BundleZip(bundle.path)
            self.assertEqual(recovered.names(), names)
            self.assertIsNone(zipfile.ZipFile(recovered.path).testzip())
            record = frd.read_manifest(recovered.path)[0]
            with frd.open_bundle_archive(recovered.path, record) as inner:
                self.assertEqual(inner.read("BTC_full_1day.txt"), b"2024-01-02,1,2,0.5,1.5,10\n")
            # A member stored without its manifest line gets its record rebuilt.
            recovered.append([("crypto/full/1hour/crypto_full_1hour.zip", source)])
            rebuilt = frd.BundleZip(bundle.path).records()[-1]
            self.assertTrue(rebuilt["recovered"])
            self.assertEqual(rebuilt["members"][0][0], "BTC_full_1day.txt")


class ConversionTests(unittest.TestCase):
    """Convert synthetic vendor files with the worker code, in this process."""

    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.TemporaryDirectory()
        cls.work = Path(cls.dir.name)
        (cls.work / "spill").mkdir()
        build._worker_init(1, "1GB", str(cls.work / "spill"))
        cls.bundle = frd.BundleZip(cls.work / "bundle.zip")
        contracts_archive = vendor_zip(cls.work / "a.zip", {
            "ES_H24_1day.txt": "2023-12-01,4600,4610,4590,4605.25,100,1000\r\n"
                               "2023-12-04,4605,4620,4600,4615.5,0,1100\r\n"
                               "2023-12-05,4615,4630,4610,4625.75,120,1200\r\n"})
        contracts_update = vendor_zip(cls.work / "u.zip", {
            "ES_H24_1day.txt": "2023-12-05,4615.00,4630.00,4610.00,4625.75,125,1250\n"
                               "2023-12-06,4625,4640,4620,4635,130\n",  # open interest missing
            "ES_M24_1day.txt": "2023-12-06,4700,4710,4690,4705,5,50\n"})
        options_q1 = vendor_zip(cls.work / "q1.zip", {
            "SPY_2024_q1_option_chain.txt": "2024-01-02,470,2024-01-19,c,5.1,5,5.2,0.12,0.13,100,10,0.55,0.02,0.3,-0.1,0.05\n"})
        options_q2 = vendor_zip(cls.work / "q2.zip", {
            "SPY_2024_q2_option_chain.txt": "2024-04-01,470,2024-04-19,p,1e-05,0,0.05,0,0.000123,0,0,0,0,0,0,0\n",
            # Two rows on one line, as in one vendor file.
            "A_2024_q2_option_chain.txt": "2024-04-01,220,2025-01-17,p,100.6,98,103,0,0.53,0,0,-0.95,0.003,0.18,-0.0004,-331.5766"
                                          "2024-04-02,70,2024-04-19,c,49.76,49.4,50.2,0,1.46,0,0,1,0,0,-0.01,0.03\n"})
        options_2023 = vendor_zip(cls.work / "y2023.zip", {
            "SPY_2023_q4_option_chain.txt": "2023-12-29,470,2024-01-19,c,5.1,5,5.2,0.12,0.13,100,10,0.55,0.02,0.3,-0.1,0.05\n"})
        bars = vendor_zip(cls.work / "bars.zip", {
            # Mixed line endings, as in some vendor files.
            "AAPL_full_1min_adjsplitdiv.txt": "2023-12-29 15:59:00,192.1,192.2,192.0,192.05,1000\n"
                                              "2024-01-02 09:30:00,187.15,188.0,187.1,187.9,1500\r\n"
                                              "2024-01-02 09:31:00,187.9,188.1,187.85,188.0,1200.5\n",
            # A trailing row with no timestamp, as at the end of one vendor file.
            "ABC_full_1min_adjsplitdiv.txt": "2024-01-02 09:30:00,10,11,9,10.5,100\n,17.156,17.156,17.1,17.1,2836.0\n"})
        add_to_bundle(cls.bundle, [
            ("futures/contracts/1day/futures_contracts_archive_1day.zip", contracts_archive),
            ("futures/contracts/1day/futures_contracts_update_1day.zip", contracts_update),
            ("options/2024/options_2024_q1.zip", options_q1),
            ("options/2024/options_2024_q2.zip", options_q2),
            ("options/2023/options_2023_q4.zip", options_2023),
            ("stock/full/1min/adj_splitdiv/stock_A_full_1min_adj_splitdiv.zip", bars)])
        cls.present = {r["path"]: r for r in frd.read_manifest(cls.bundle.path)}
        cls.out = cls.work / "parquet"

    @classmethod
    def tearDownClass(cls):
        build._WORKER["con"].close()
        for archive in build._WORKER["archives"].values():
            archive.close()
        cls.dir.cleanup()

    def convert(self, key, instrument, timeframe, adjustment, kind, archives):
        group = build.Group(key, instrument, timeframe, adjustment, kind)
        group.archives = archives
        tasks, skipped = build._tasks(group, self.present, self.bundle.path, self.out, self.work)
        self.assertEqual(skipped, [])
        return {t["symbol"]: build._run_unit(t) for t in tasks}

    def test_contracts_update_supersedes_archive(self):
        results = self.convert("futures/contracts/1day", "futures", "1day", "contracts", "contracts", [
            "futures/contracts/1day/futures_contracts_archive_1day.zip",
            "futures/contracts/1day/futures_contracts_update_1day.zip"])
        summary = results["ES"]["outputs"]["instrument=futures/timeframe=1day/adjustment=contracts"]
        self.assertEqual(summary["rows"], 5)
        frame = store.get_history("futures", "ES", "2023-12-01", "2023-12-31", contract="H24", root=self.out)
        self.assertEqual(list(frame["volume"]), [100, 0, 125, 130])  # the update wins from 2023-12-05
        self.assertEqual(frame["open_interest"].isna().sum(), 1)
        self.assertEqual(sorted(store.get_history("futures", "ES", "2023-12-06", "2023-12-06", adjustment="contracts",
                                                  root=self.out)["contract"]), ["ESH24", "ESM24"])

    def test_options_lossless_and_sorted(self):
        self.convert("options/2024", "options", None, None, "options",
                     ["options/2024/options_2024_q1.zip", "options/2024/options_2024_q2.zip"])
        frame = store.get_history("options", "spy", "2024-01-01", "2024-12-31", root=self.out)
        self.assertEqual(list(frame["call_put"]), ["C", "P"])
        self.assertEqual(frame["last_price"].iloc[1], 1e-05)
        self.assertEqual(frame["ask_iv"].iloc[1], 0.000123)
        self.assertEqual(str(frame["open_interest"].dtype), "int64")
        files = sorted(p.relative_to(self.out).as_posix() for p in self.out.rglob("instrument=options/**/*.parquet"))
        self.assertIn("instrument=options/symbol=SPY/year=2024/data_0.parquet", files)

    def test_option_years_built_separately_keep_each_other(self):
        first = self.convert("options/2023", "options", None, None, "options", ["options/2023/options_2023_q4.zip"])
        second = self.convert("options/2024", "options", None, None, "options",
                              ["options/2024/options_2024_q1.zip", "options/2024/options_2024_q2.zip"])
        own = [f for r in (first, second) for f in r["SPY"]["outputs"]["instrument=options"]["files"]]
        self.assertEqual([f[0].split("/")[2] for f in own], ["year=2023", "year=2024"])
        frame = store.get_history("options", "SPY", "2023-01-01", "2024-12-31", root=self.out)
        self.assertEqual([d.year for d in frame["trade_date"]], [2023, 2024, 2024])
        # The ticker list combines the years built by separate groups.
        state = build.BuildState(self.work)
        for key, result in (("options/2023", first), ("options/2024", second)):
            summary = dict(result["SPY"]["outputs"]["instrument=options"], symbol="SPY")
            state.add({"group": key, "event": "built", "outputs": {"instrument=options": [summary]}})
        symbols, _ = build._catalog_rows(state, "instrument=options")
        self.assertEqual([(s[0], s[1], s[2], s[3], s[4]) for s in symbols],
                         [("SPY", "2023-12-29", "2024-04-01", 3, 2)])

    def test_bars_mixed_newlines_years_and_derived(self):
        group = build.Group("bars", "stock", "1min", "adj_splitdiv", "bars")
        group.archives = ["stock/full/1min/adj_splitdiv/stock_A_full_1min_adj_splitdiv.zip"]
        group.derive = ("5min",)
        tasks, _ = build._tasks(group, self.present, self.bundle.path, self.out, self.work)
        result = build._run_unit(next(t for t in tasks if t["symbol"] == "AAPL"))
        minute = result["outputs"]["instrument=stock/timeframe=1min/adjustment=adj_splitdiv"]
        self.assertEqual([f[0].rsplit("/", 2)[1] for f in minute["files"]], ["year=2023", "year=2024"])
        frame = store.get_history("stock", "AAPL", "2024-01-02 09:30", "2024-01-02 09:30:59", timeframe="1min",
                                  root=self.out)
        self.assertEqual(list(frame["close"]), [187.9])
        five = store.get_history("stock", "AAPL", "2024-01-02", "2024-01-02", timeframe="5min", root=self.out)
        self.assertEqual((five["open"].iloc[0], five["close"].iloc[0], five["volume"].iloc[0]), (187.15, 188.0, 2700.5))
        with self.assertRaises(LookupError):
            store.get_history("stock", "MSFT", "2024-01-02", "2024-01-02", timeframe="1min", root=self.out)

    def test_malformed_trailing_row_is_dropped(self):
        group = build.Group("bars", "stock", "1min", "adj_splitdiv", "bars")
        group.archives = ["stock/full/1min/adj_splitdiv/stock_A_full_1min_adj_splitdiv.zip"]
        tasks, _ = build._tasks(group, self.present, self.bundle.path, self.out, self.work)
        result = build._run_unit(next(t for t in tasks if t["symbol"] == "ABC"))
        self.assertEqual(result["dropped"], 1)
        self.assertEqual(result["outputs"]["instrument=stock/timeframe=1min/adjustment=adj_splitdiv"]["rows"], 1)

    def test_glued_rows_are_split(self):
        results = self.convert("options/2024", "options", None, None, "options",
                               ["options/2024/options_2024_q1.zip", "options/2024/options_2024_q2.zip"])
        self.assertEqual(results["A"]["repaired"], 1)
        frame = store.get_history("options", "A", "2024-01-01", "2024-12-31", root=self.out)
        self.assertEqual(list(frame["rho"]), [-331.5766, 0.03])

    def test_scales(self):
        con = build._WORKER["con"]
        con.execute("CREATE OR REPLACE TEMP TABLE s AS SELECT * FROM (VALUES (1.25::DOUBLE, 3.0::DOUBLE, 0.1::DOUBLE + 0.2::DOUBLE), (2.5, NULL, 1.0)) v(a, b, c)")
        self.assertEqual(build._scales(con, "s", ["a", "b", "c"]), {"a": 2, "b": 0, "c": None})


class BuildStoreTests(unittest.TestCase):
    def test_end_to_end_local(self):
        with tempfile.TemporaryDirectory() as work:
            work = Path(work)
            bundle = frd.BundleZip(work / "bundle.zip")
            source = vendor_zip(work / "c.zip", {"BTC_full_1day.txt": "2024-01-02,42000.5,45000,41000,44000.25,12.5\n",
                                                 "ETH_full_1day.txt": "2024-01-02,2300,2400,2250,2350,100.125\n"})
            add_to_bundle(bundle, [("crypto/full/1day/crypto_full_1day.zip", source)])
            out = work / "parquet"
            self.assertEqual(build.build_store(bundle.path, out, instruments=("crypto",), timeframes=("1day",),
                                               workers=2, log=lambda *_: None), 1)
            self.assertEqual(store.get_available_tickers("crypto", root=out), ["BTC", "ETH"])
            info = store.get_ticker_info("crypto", root=out)
            self.assertEqual(list(info["rows"]), [1, 1])
            frame = store.get_history("crypto", "ETH", "2024-01-01", "2024-01-03", root=out)
            self.assertEqual(frame["volume"].iloc[0], 100.125)
            # A rerun finds everything built.
            self.assertEqual(build.build_store(bundle.path, out, instruments=("crypto",), timeframes=("1day",),
                                               workers=2, log=lambda *_: None), 0)


if __name__ == "__main__":
    unittest.main()
