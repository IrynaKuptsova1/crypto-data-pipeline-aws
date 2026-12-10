import os
import unittest
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import quotes_etl


class DataQualityTests(unittest.TestCase):
    def test_rules_cover_source_schema_and_utc_interval(self):
        rules = quotes_etl.rules_for(date(2026, 12, 8))
        self.assertIn('IsPrimaryKey "symbol" "market" "interval_start"', rules)
        self.assertIn('ColumnValues "price" > 0', rules)
        self.assertIn('ColumnValues "created_time" >= 1796688000000', rules)
        self.assertIn('ColumnValues "created_time" < 1796774400000', rules)
        self.assertIn("= 3840", rules)
        for column in quotes_etl.COLUMNS:
            self.assertIn(f'IsComplete "{column}"', rules)

    def test_only_a_measured_coverage_shortfall_is_a_warning(self):
        coverage = {"Rule": quotes_etl.COVERAGE_RULE, "Outcome": "Failed"}
        invalid = {"Rule": 'IsComplete "price"', "Outcome": "Failed"}
        with self.assertRaises(RuntimeError):
            quotes_etl.quality_status([invalid])
        self.assertEqual(quotes_etl.quality_status([coverage]), ([], [coverage["Rule"]]))
        coverage["EvaluatedMetrics"] = {"Dataset.*.CustomSQL": 1920}
        self.assertEqual(
            quotes_etl.quality_status([coverage, invalid]),
            ([coverage["Rule"]], [invalid["Rule"]]),
        )

    def test_coverage_names_missing_symbols_and_utc_intervals(self):
        first_slot = 1796688000000 // quotes_etl.INTERVAL_MS
        counts = [
            {"symbol": symbol, "market": "CoinBase", "slot": first_slot + offset, "count": 1}
            for symbol in quotes_etl.SYMBOLS if symbol != "TRX"
            for offset in range(96)
            if offset != 1 and (symbol, offset) != ("ETH", 2)
        ]
        coverage = quotes_etl.coverage_details(date(2026, 12, 8), counts)
        self.assertEqual(coverage["missing_symbols"], ["TRX"])
        self.assertEqual(coverage["missing_intervals_utc"], ["00:15"])
        self.assertEqual(coverage["missing_intervals_by_symbol_utc"]["ETH"], ["00:15", "00:30"])
        self.assertEqual(len(coverage["missing_intervals_by_symbol_utc"]["TRX"]), 96)
        self.assertEqual(coverage["rows_by_market"]["CoinBase"], len(counts))
        self.assertEqual(coverage["rows_by_market"]["Kucoin"], 0)


@unittest.skipUnless(os.environ.get("RUN_SPARK_TESTS") == "1", "requires local PySpark and Java")
class SparkTests(unittest.TestCase):
    def test_parse_csv_and_roundtrip_parquet(self):
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.master("local[1]").appName("quotes-test").getOrCreate()
        self.addCleanup(spark.stop)
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MILLIS")
        with TemporaryDirectory() as work:
            source = Path(work) / "quotes.csv"
            source.write_text(
                ",".join(quotes_etl.COLUMNS) + "\n"
                "1,BTC,CoinBase,101.2,1796688000051,2026-12-08 00:00:00.051,1796688000000\n"
                "2,BTC,CoinStats,Infinity,1796688000051,2026-12-08 00:00:00.051,1796688000000\n"
                "3, ,CoinStats,broken,broken,broken,1796688000000\n"
                "4,BTC,Kucoin,NaN,1796688000051,2026-12-08 00:00:00.051,1796688000000\n",
                encoding="utf-8",
            )
            frame = quotes_etl.read_quotes(spark, str(source))
            target = str(Path(work) / "quote_date=2026-12-08")
            frame.coalesce(1).write.parquet(target, compression="snappy")
            rows = spark.read.parquet(target).orderBy("id").collect()
            self.assertEqual(rows[0].price, 101.2)
            self.assertEqual(rows[0].created_at.microsecond, 51000)
            self.assertIsNone(rows[1].price)
            self.assertIsNone(rows[2].symbol)
            self.assertIsNone(rows[2].price)
            self.assertIsNone(rows[2].created_time)
            self.assertIsNone(rows[3].price)
            slots = frame.selectExpr("created_time DIV 900000 AS slot").first()
            self.assertEqual(slots.slot, 1796688000051 // 900000)
