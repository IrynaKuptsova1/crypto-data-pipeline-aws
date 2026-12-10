import argparse
import csv
import os
import ssl
import sys
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import boto3
import pymysql
from botocore.exceptions import BotoCoreError, ClientError
from pymysql.cursors import SSCursor

from quotes_etl import COLUMNS, SYMBOLS


RETENTION_DAYS = 7
SYMBOL_PLACEHOLDERS = ", ".join(["%s"] * len(SYMBOLS))
EXPORT_QUERY = f"""
    SELECT {", ".join(COLUMNS)}
    FROM crypto_details
    WHERE symbol IN ({SYMBOL_PLACEHOLDERS})
      AND created_time >= %s AND created_time < %s
    ORDER BY symbol, created_time, id
"""


def export_csv(path: Path, start_ms: int, end_ms: int) -> int:
    tls = ssl.create_default_context(cafile=os.environ.get("TIDB_CA_PATH") or None)
    tls.minimum_version = ssl.TLSVersion.TLSv1_2
    path.parent.mkdir(parents=True, exist_ok=True)

    with TemporaryDirectory(dir=path.parent) as temp_dir:
        temp_path = Path(temp_dir) / path.name
        with pymysql.connect(
            host=os.environ["TIDB_HOST"],
            port=int(os.environ.get("TIDB_PORT") or "4000"),
            user=os.environ["TIDB_USER"],
            password=os.environ["TIDB_PASSWORD"],
            database=os.environ.get("TIDB_DATABASE") or "crypto",
            ssl=tls,
            charset="utf8mb4",
            autocommit=True,
            cursorclass=SSCursor,
            connect_timeout=10,
            read_timeout=60,
        ) as connection, connection.cursor() as cursor, temp_path.open(
            "w", encoding="utf-8", newline=""
        ) as output:
            cursor.execute(EXPORT_QUERY, (*SYMBOLS, start_ms, end_ms))
            writer = csv.writer(output)
            writer.writerow(COLUMNS)
            count = 0
            for row in cursor:
                writer.writerow(row)
                count += 1

        if count:
            temp_path.replace(path)
    return count


def main() -> int:
    parser = argparse.ArgumentParser(description="Export raw TiDB quotes by completed UTC day.")
    schedule = parser.add_mutually_exclusive_group()
    schedule.add_argument("--bootstrap", action="store_true", help="Export the last seven completed UTC days.")
    schedule.add_argument("--date", type=date.fromisoformat, metavar="YYYY-MM-DD", help="Export one completed UTC day.")
    parser.add_argument("--csv-only", action="store_true", help="Skip the S3 upload.")
    args = parser.parse_args()

    today = datetime.now(UTC).date()
    oldest = today - timedelta(days=RETENTION_DAYS)
    if args.date is not None and not oldest <= args.date < today:
        parser.error(f"--date must be a completed UTC day from {oldest} to {today - timedelta(days=1)}")
    if args.bootstrap:
        days = [oldest + timedelta(days=offset) for offset in range(RETENTION_DAYS)]
    else:
        days = [args.date or today - timedelta(days=1)]

    required = ["TIDB_HOST", "TIDB_USER", "TIDB_PASSWORD"]
    if not args.csv_only:
        required.extend(("AWS_REGION", "S3_BUCKET"))
    missing = [name for name in required if not os.environ.get(name)]
    if missing:
        parser.error(f"Set the required environment variables: {', '.join(missing)}")
    if os.environ["TIDB_USER"].strip().rsplit(".", 1)[-1].lower() == "root":
        parser.error("Use a TiDB account with SELECT access to crypto_details, not root.")

    s3 = None
    exported = False
    for day in days:
        start = datetime.combine(day, time.min, tzinfo=UTC)
        end = start + timedelta(days=1)
        partition = f"quote_date={day}/quotes.csv"
        path = Path("data") / partition
        try:
            count = export_csv(path, int(start.timestamp() * 1000), int(end.timestamp() * 1000))
        except (OSError, ValueError, pymysql.MySQLError) as error:
            print(f"{day}: CSV export failed ({type(error).__name__}).", file=sys.stderr)
            return 1
        if count == 0:
            print(f"{day}: no quotes available in TiDB.", file=sys.stderr)
            continue

        exported = True
        print(f"{day}: exported {count} rows to {path}.")
        if args.csv_only:
            continue

        bucket = os.environ["S3_BUCKET"]
        key = f"raw/quotes/{partition}"
        try:
            if s3 is None:
                session = boto3.Session(
                    profile_name=os.environ.get("AWS_PROFILE") or None,
                    region_name=os.environ["AWS_REGION"],
                )
                s3 = session.client("s3")
            with path.open("rb") as source:
                s3.put_object(
                    Bucket=bucket, Key=key, Body=source, ContentType="text/csv", IfNoneMatch="*"
                )
        except ClientError as error:
            if error.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 412:
                print(f"Already present: s3://{bucket}/{key}")
                continue
            code = error.response.get("Error", {}).get("Code", type(error).__name__)
            print(f"S3 upload failed ({code}). The CSV is available at {path}.", file=sys.stderr)
            return 1
        except (OSError, BotoCoreError) as error:
            print(f"S3 upload failed ({type(error).__name__}). The CSV is available at {path}.", file=sys.stderr)
            return 1
        print(f"Uploaded to s3://{bucket}/{key}")
    return 0 if exported else 1


if __name__ == "__main__":
    sys.exit(main())
