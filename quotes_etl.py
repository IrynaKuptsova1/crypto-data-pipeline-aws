"""One Glue Spark run processes one completed UTC date."""
import json
import math
import sys
from datetime import UTC, date, datetime, time, timedelta
from uuid import uuid4

COLUMNS = ("id", "symbol", "market", "price", "created_time", "created_at", "interval_start")
SYMBOLS = ("BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "TRX", "AVAX", "LINK")
MARKETS = ("CoinBase", "CoinMarketCap", "Kucoin", "CoinStats")
INTERVAL_MS = 15 * 60 * 1000
INTERVALS_PER_DAY = 96
EXPECTED_SLOTS = len(SYMBOLS) * len(MARKETS) * INTERVALS_PER_DAY
COVERAGE_RULE = (
    f'CustomSql "select count(distinct symbol, market, created_time DIV {INTERVAL_MS}) from primary"'
    f" = {EXPECTED_SLOTS}"
)


def read_quotes(spark, location):
    from pyspark.sql import functions as F

    schema = ", ".join(f"{name} STRING" for name in COLUMNS)
    raw = (
        spark.read.schema(schema)
        .option("header", True)
        .option("enforceSchema", False)
        .option("mode", "FAILFAST")
        .csv(location)
    )
    price = F.expr("try_cast(price as double)")
    return raw.select(
        F.expr("try_cast(id as bigint)").alias("id"),
        F.when(F.length(F.trim("symbol")) > 0, F.trim("symbol")).alias("symbol"),
        F.when(F.length(F.trim("market")) > 0, F.trim("market")).alias("market"),
        F.when(~F.isnan(price) & (F.abs(price) < float("inf")), price).alias("price"),
        F.expr("try_cast(created_time as bigint)").alias("created_time"),
        F.expr("try_cast(created_at as timestamp)").alias("created_at"),
        F.expr("try_cast(interval_start as bigint)").alias("interval_start"),
    )


def rules_for(day):
    start = datetime.combine(day, time.min, tzinfo=UTC)
    start_ms = int(start.timestamp()) * 1000
    end_ms = start_ms + 86_400_000
    rules = [
        "RowCount > 0",
        *(f'IsComplete "{column}"' for column in COLUMNS),
        'IsPrimaryKey "symbol" "market" "interval_start"',
        'ColumnValues "price" > 0',
        f'ColumnValues "symbol" in {json.dumps(SYMBOLS)}',
        f'ColumnValues "market" in {json.dumps(MARKETS)}',
        f'ColumnValues "created_time" >= {start_ms}',
        f'ColumnValues "created_time" < {end_ms}',
        f'ColumnValues "interval_start" >= {start_ms}',
        f'ColumnValues "interval_start" < {end_ms}',
        COVERAGE_RULE,
    ]
    return "Rules = [\n" + ",\n".join(rules) + "\n]"


def quality_status(results):
    if not any(rule["Rule"].lower().startswith("customsql ") for rule in results):
        raise RuntimeError("Missing Glue Data Quality rule results")

    warnings, errors = [], []
    for rule in results:
        if rule["Outcome"] != "Passed":
            coverage_shortfall = rule["Outcome"] == "Failed" and rule["Rule"].lower().startswith("customsql ") and any(
                name.lower().endswith(".customsql") and 0 <= value < EXPECTED_SLOTS
                for name, value in (rule.get("EvaluatedMetrics") or {}).items()
                if value is not None
            )
            target = warnings if coverage_shortfall else errors
            target.append(rule["Rule"])
    return warnings, errors


def coverage_details(day, counts):
    first_slot = int(datetime.combine(day, time.min, tzinfo=UTC).timestamp()) * 1000 // INTERVAL_MS
    expected = set(range(first_slot, first_slot + INTERVALS_PER_DAY))
    slots_by_symbol = {symbol: set() for symbol in SYMBOLS}
    rows_by_market = dict.fromkeys(MARKETS, 0)
    for row in counts:
        symbol, market, slot = row["symbol"], row["market"], row["slot"]
        if market in rows_by_market:
            rows_by_market[market] += row["count"]
            if symbol in slots_by_symbol and slot in expected:
                slots_by_symbol[symbol].add(slot)

    def missing_times(observed):
        return [
            datetime.fromtimestamp(slot * INTERVAL_MS // 1000, UTC).strftime("%H:%M")
            for slot in sorted(expected - observed)
        ]

    return {
        "rows_by_market": rows_by_market,
        "missing_symbols": [symbol for symbol, slots in slots_by_symbol.items() if not slots],
        "missing_intervals_utc": missing_times(set().union(*slots_by_symbol.values())),
        "missing_intervals_by_symbol_utc": {
            symbol: missing_times(slots) for symbol, slots in slots_by_symbol.items()
            if slots != expected
        },
    }


def main():
    import boto3
    from awsglue.context import GlueContext
    from awsglue.dynamicframe import DynamicFrame
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from awsgluedq.transforms import EvaluateDataQuality
    from pyspark.context import SparkContext
    from pyspark.sql import functions as F

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "bucket", "quote_date"])
    day = date.fromisoformat(args["quote_date"])
    if day >= datetime.now(UTC).date():
        raise ValueError("quote_date must be a completed UTC day")
    bucket = args["bucket"]
    partition = f"quote_date={day}"
    raw_key = f"raw/quotes/{partition}/quotes.csv"

    context = GlueContext(SparkContext.getOrCreate())
    spark = context.spark_session
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MILLIS")
    spark.conf.set("spark.sql.csv.parser.columnPruning.enabled", "false")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    job = Job(context)
    job.init(args["JOB_NAME"], args)

    s3 = boto3.client("s3")
    quotes = read_quotes(spark, f"s3://{bucket}/{raw_key}").cache()
    result = EvaluateDataQuality.apply(
        frame=DynamicFrame.fromDF(quotes, context, "quotes"),
        ruleset=rules_for(day),
        publishing_options={
            "dataQualityEvaluationContext": "quotes",
            "enableDataQualityCloudWatchMetrics": False,
            "enableDataQualityResultsPublishing": False,
        },
    )
    outcomes = [row.asDict(recursive=True) for row in result.toDF().collect()]
    warnings, errors = quality_status(outcomes)
    counts = quotes.groupBy(
        "symbol", "market", F.expr(f"created_time DIV {INTERVAL_MS}").alias("slot")
    ).count().collect()
    coverage = coverage_details(day, counts)
    if coverage["missing_symbols"]:
        warnings.append("Missing symbols: " + ", ".join(coverage["missing_symbols"]))
    if coverage["missing_intervals_utc"]:
        warnings.append("Missing UTC intervals: " + ", ".join(coverage["missing_intervals_utc"]))
    for outcome in outcomes:
        outcome["EvaluatedMetrics"] = {
            name: value if value is not None and math.isfinite(value) else None
            for name, value in (outcome.get("EvaluatedMetrics") or {}).items()
        }
    report = {
        "quote_date": str(day),
        "expected_quote_slots": EXPECTED_SLOTS,
        **coverage,
        "warnings": warnings,
        "errors": errors,
        "rules": outcomes,
    }
    s3.put_object(
        Bucket=bucket,
        Key=f"quality/quotes/{partition}/results.json",
        Body=json.dumps(report, allow_nan=False).encode("utf-8"),
        ContentType="application/json",
    )
    if errors:
        raise RuntimeError(f"Data quality failed for {day}: {', '.join(errors)}")
    if warnings:
        print(f"Coverage below expectation for {day}; see the quality report.")

    # Stage Spark output away from Athena and publish one complete object per date.
    staging = f"staging/parquet/{partition}/{uuid4().hex}/"
    quotes.coalesce(1).write.parquet(f"s3://{bucket}/{staging}", compression="snappy")
    staged = s3.list_objects_v2(Bucket=bucket, Prefix=staging).get("Contents", [])
    parts = [obj["Key"] for obj in staged if obj["Key"].endswith(".parquet")]
    if len(parts) != 1:
        raise RuntimeError(f"Expected one staged Parquet file, got {len(parts)}")
    s3.copy_object(
        Bucket=bucket,
        Key=f"curated/quotes/{partition}/quotes.parquet",
        CopySource={"Bucket": bucket, "Key": parts[0]},
    )
    job.commit()


if __name__ == "__main__":
    main()
