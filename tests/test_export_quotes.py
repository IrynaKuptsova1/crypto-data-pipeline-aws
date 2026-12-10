import os
import unittest
from contextlib import chdir, redirect_stderr, redirect_stdout
from datetime import UTC, datetime, timedelta
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import boto3
from botocore.stub import ANY, Stubber

import export_quotes


class ExportTests(unittest.TestCase):
    def setUp(self):
        session = TemporaryDirectory()
        self.addCleanup(session.cleanup)
        self.enterContext(chdir(session.name))
        self.output = StringIO()
        self.enterContext(redirect_stdout(self.output))
        self.enterContext(redirect_stderr(self.output))
        self.enterContext(patch.dict(os.environ, {
            "TIDB_HOST": "db.invalid", "TIDB_USER": "readonly",
            "TIDB_PASSWORD": "fake-secret", "AWS_REGION": "eu-central-1",
            "S3_BUCKET": "crypto-example-offline", "AWS_PROFILE": "crypto-pipeline",
        }, clear=True))
        self.now = datetime(2026, 12, 9, 0, 5, tzinfo=UTC)
        clock = self.enterContext(patch.object(export_quotes, "datetime", wraps=datetime))
        clock.now.return_value = self.now
        self.client = boto3.client(
            "s3", region_name="eu-central-1", aws_access_key_id="offline",
            aws_secret_access_key="offline",
        )
        self.aws_session = self.enterContext(patch.object(export_quotes.boto3, "Session"))
        self.aws_session.return_value.client.return_value = self.client
        self.db = self.enterContext(patch.object(export_quotes.pymysql, "connect"))
        connection = self.db.return_value.__enter__.return_value
        self.cursor = connection.cursor.return_value.__enter__.return_value
        self.cursor.__iter__.return_value = [
            (1, "BTC", "CoinBase", 0.0001234, 1796688000051, "2026-12-08 00:00:00.051", 1796688000000)
        ]

    def run_cli(self, *args):
        with patch("sys.argv", ["export_quotes.py", *args]):
            return export_quotes.main()

    def test_bootstrap_partitions_completed_utc_days(self):
        self.assertEqual(self.run_cli("--bootstrap", "--csv-only"), 0)
        end = self.now.replace(hour=0, minute=0)
        start = end - timedelta(days=7)
        expected = [(int((start + timedelta(days=i)).timestamp()) * 1000,
                     int((start + timedelta(days=i + 1)).timestamp()) * 1000) for i in range(7)]
        self.assertEqual([x.args[1][-2:] for x in self.cursor.execute.call_args_list], expected)
        self.assertEqual(len(list(Path("data").rglob("quotes.csv"))), 7)
        self.aws_session.assert_not_called()

    def test_retry_uses_the_same_conditional_s3_key(self):
        params = {
            "Bucket": "crypto-example-offline",
            "Key": "raw/quotes/quote_date=2026-12-08/quotes.csv",
            "Body": ANY, "ContentType": "text/csv", "IfNoneMatch": "*",
        }
        with Stubber(self.client) as stub:
            stub.add_response("put_object", {"ETag": "test"}, params)
            self.assertEqual(self.run_cli(), 0)
            stub.add_client_error("put_object", "PreconditionFailed", http_status_code=412, expected_params=params)
            self.assertEqual(self.run_cli("--date", "2026-12-08"), 0)
            stub.add_client_error("put_object", "AccessDenied", http_status_code=403, expected_params=params)
            self.assertEqual(self.run_cli(), 1)
            stub.assert_no_pending_responses()
        self.aws_session.assert_called_with(profile_name="crypto-pipeline", region_name="eu-central-1")
        self.aws_session.return_value.client.assert_called_with("s3")
        path = Path("data/quote_date=2026-12-08/quotes.csv")
        self.assertIn("0.0001234", path.read_text())
        self.assertIn("Already present", self.output.getvalue())

    def test_rejects_root_and_unavailable_dates_before_connecting(self):
        for day in ("2026-12-09", "2026-12-01"):
            with self.subTest(day=day), self.assertRaises(SystemExit):
                self.run_cli("--date", day, "--csv-only")
        with patch.dict(os.environ, {"TIDB_USER": "cluster.root"}), self.assertRaises(SystemExit):
            self.run_cli("--csv-only")
        self.db.assert_not_called()
        self.aws_session.assert_not_called()

    def test_no_upload_without_rows(self):
        self.cursor.__iter__.return_value = []
        self.assertEqual(self.run_cli(), 1)
        self.aws_session.assert_not_called()
        self.assertFalse(list(Path("data").rglob("quotes.csv")))
