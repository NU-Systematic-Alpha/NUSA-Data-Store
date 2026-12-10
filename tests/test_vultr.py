"""Integration tests that read the real store on Vultr through the installed package.

They need FRDATA_PARQUET_ROOT set to an s3:// URL and the Vultr reader settings, in the shell
or in the environment file named by NUSA_DATA_STORE_ENV_FILE (default: the repository's .env).
Without them every test is skipped. The reads are small: daily bars, one year of 1-minute bars
and one underlying's option chains, a few MB of the monthly Vultr budget in all.
"""

import os
import unittest
from datetime import date
from pathlib import Path

import pandas as pd

import NUSA_Data_Store as store

ENV_FILE = os.environ.get("NUSA_DATA_STORE_ENV_FILE") or str(Path(__file__).resolve().parents[1] / ".env")


def _vultr_configured():
    try:
        config = store._configuration(ENV_FILE if Path(ENV_FILE).is_file() else None)
        root = store._configured_parquet_root(config)
    except (ValueError, FileNotFoundError):
        return False
    needed = ("VULTR_S3_ENDPOINT", "VULTR_ACCESS_KEY_ID", "VULTR_SECRET_ACCESS_KEY", "VULTR_API_KEY")
    return root.startswith("s3://") and all(config.get(name) for name in needed)


@unittest.skipUnless(_vultr_configured(), "Vultr store not configured (set FRDATA_PARQUET_ROOT=s3://... and keys)")
class VultrReadTests(unittest.TestCase):
    def read(self, *args, **kwargs):
        return store.get_history(*args, env_file=ENV_FILE, **kwargs)

    def assert_bars(self, frame, instrument, timeframe=None, adjustment=None):
        self.assertFalse(frame.empty)
        self.assertEqual(list(frame.columns),
                         store.get_available_columns(instrument, timeframe=timeframe, adjustment=adjustment))
        self.assertTrue(frame["timestamp"].is_monotonic_increasing or adjustment == "contracts")
        for column in ("open", "high", "low", "close"):
            self.assertEqual(str(frame[column].dtype), "float64")
        self.assertTrue((frame["high"] >= frame["low"]).all())

    def test_remaining_budget(self):
        remaining = store.get_remaining_budget(env_file=ENV_FILE)
        self.assertIsInstance(remaining, int)
        self.assertGreaterEqual(remaining, 0)

    def test_daily_bars_for_every_bar_instrument(self):
        for instrument, ticker, adjustment in (("stock", "AAPL", None), ("etf", "SPY", None), ("futures", "ES", None),
                                               ("futures", "ES", "contin_adj_ratio"), ("crypto", "BTC", None),
                                               ("index", "SPX", None), ("fx", "EURUSD", None),
                                               ("stock", "BBBY-DELISTED", None)):
            with self.subTest(instrument=instrument, ticker=ticker, adjustment=adjustment):
                start, end = ("2022-01-03", "2022-03-31") if ticker == "BBBY-DELISTED" else ("2024-01-02", "2024-03-28")
                frame = self.read(instrument, ticker, start, end, adjustment=adjustment)
                self.assert_bars(frame, instrument, "1day", adjustment)
                self.assertEqual(set(frame["symbol"]), {ticker})
                self.assertGreaterEqual(frame["timestamp"].min(), pd.Timestamp(start))
                self.assertLess(frame["timestamp"].max(), pd.Timestamp(end) + pd.Timedelta(days=1))
                self.assertGreater(len(frame), 40)

    def test_known_prices(self):
        aapl = self.read("stock", "AAPL", "2020-08-31", "2020-08-31", columns=["timestamp", "close", "volume"])
        self.assertEqual(len(aapl), 1)
        self.assertGreater(aapl["close"].iloc[0], 100)  # After the 4-for-1 split that took effect that day
        spx = self.read("index", "SPX", "2024-01-02", "2024-01-02", columns=["close"])
        self.assertAlmostEqual(spx["close"].iloc[0], 4742.83, delta=0.01)

    def test_intraday_window_and_years(self):
        frame = self.read("stock", "AAPL", "2024-01-02 09:30", "2024-01-02 09:34", timeframe="1min")
        self.assert_bars(frame, "stock", "1min")
        self.assertEqual(frame["timestamp"].dt.strftime("%H:%M").tolist(), ["09:30", "09:31", "09:32", "09:33", "09:34"])
        hours = self.read("crypto", "ETH", "2024-03-01", "2024-03-01", timeframe="1hour")
        self.assertEqual(len(hours), 24)  # Crypto trades around the clock (UTC).

    def test_futures_contract(self):
        frame = self.read("futures", "ES", "2024-03-01", "2024-03-08", contract="M24")
        self.assert_bars(frame, "futures", "1day", "contracts")
        self.assertEqual(set(frame["contract"]), {"ESM24"})
        self.assertIn("open_interest", frame.columns)
        all_contracts = self.read("futures", "ES", "2024-03-01", "2024-03-01", adjustment="contracts")
        self.assertIn("ESM24", set(all_contracts["contract"]))

    def test_option_chain(self):
        chain = self.read("options", "AAL", "2024-01-02", "2024-01-03")
        self.assertFalse(chain.empty)
        self.assertEqual(list(chain.columns), store.get_available_columns("options"))
        self.assertEqual(set(chain["call_put"]), {"C", "P"})
        trade_dates = pd.to_datetime(chain["trade_date"])
        self.assertEqual(sorted(set(trade_dates.dt.date)), [date(2024, 1, 2), date(2024, 1, 3)])
        keys = list(zip(trade_dates, pd.to_datetime(chain["expiry_date"]), chain["strike"], chain["call_put"]))
        self.assertEqual(keys, sorted(keys))
        self.assertEqual(str(chain["open_interest"].dtype), "int64")

    def test_discovery(self):
        self.assertIn("BTC", store.get_available_tickers("crypto", env_file=ENV_FILE))
        self.assertIn("SPY", store.get_available_tickers("options", env_file=ENV_FILE))
        info = store.get_ticker_info("futures", adjustment="contracts", env_file=ENV_FILE)
        self.assertIn("ESM24", set(info["contract"]))
        dates = store.get_available_dates("index", "SPX", 2024, env_file=ENV_FILE)
        self.assertTrue(250 <= len(dates) <= 253, len(dates))
        self.assertEqual(dates[0], date(2024, 1, 2))
        splits = store.get_reference("stock", "splits", env_file=ENV_FILE)
        aapl = splits[(splits["symbol"] == "AAPL") & (splits["date"].astype(str).str.startswith("2020-08-31"))]
        self.assertEqual(list(aapl["ratio"]), [4.0])

    def test_errors(self):
        with self.assertRaises(LookupError):
            self.read("stock", "NOSUCHTICKER", "2024-01-02", "2024-01-03")
        with self.assertRaises(ValueError):
            self.read("bonds", "AAPL", "2024-01-02", "2024-01-03")
        with self.assertRaises(ValueError):
            self.read("crypto", "BTC", "2024-01-02", "2024-01-03", adjustment="adj_split")
        empty = self.read("crypto", "BTC", "2009-01-01", "2009-01-31")
        self.assertTrue(empty.empty)


if __name__ == "__main__":
    unittest.main()
