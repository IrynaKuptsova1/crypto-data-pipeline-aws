# Crypto Data Pipeline on AWS

A batch pipeline that turns cryptocurrency quotes from a read-only TiDB source into date-partitioned datasets for SQL analysis. It tracks BTC, ETH, SOL, BNB, XRP, DOGE, ADA, TRX, AVAX, and LINK across four markets. The pipeline is independent of the application that collects the quotes.

## Architecture

```mermaid
flowchart LR
    TiDB[(TiDB)] -->|Read-only SQL over TLS| Python[Python exporter]
    Python --> Raw[S3 raw CSV]
    Raw --> Glue[AWS Glue PySpark and Data Quality]
    Glue --> Parquet[S3 Parquet]
    Glue --> Report[S3 quality reports]
    Parquet --> Catalog[Glue Data Catalog]
    Catalog --> Athena[Amazon Athena]
```

**Stack:** Python 3.11+, PyMySQL, boto3, Amazon S3, AWS Glue 5.0, PySpark, Glue Data Quality, Glue Data Catalog, Athena, CloudFormation, and GitHub Actions.

The exporter selects raw, per-market rows from `crypto.crypto_details` over completed UTC days. The source retains quotes for seven days, so the oldest bootstrap partition can be partial. Thirty days of history accumulate in S3 through daily exports. An S3 conditional write keeps a single raw object per date, including during retries.

| Dataset | S3 key |
| --- | --- |
| Raw CSV | `raw/quotes/quote_date=YYYY-MM-DD/quotes.csv` |
| Curated Parquet | `curated/quotes/quote_date=YYYY-MM-DD/quotes.parquet` |
| Quality report | `quality/quotes/quote_date=YYYY-MM-DD/results.json` |

The CSV columns are `id, symbol, market, price, created_time, created_at, interval_start`. Prices are in USD. `created_time` and `interval_start` are Unix milliseconds. Glue rejects missing fields, duplicate quote keys, invalid prices, and out-of-day timestamps. Missing symbols and 15-minute slots appear as coverage warnings in the quality report. Athena uses partition projection to discover daily Parquet partitions.

## Verified results

The first live TiDB-to-S3 export covered December 3–9, 2026 UTC. It uploaded **7,668 quotes in 6 CSV files**. Row counts matched the upload logs, with **zero duplicates** by source ID and by `(symbol, market, interval_start)`. December 4 had no rows and produced no file. TRX was absent from the source window.

**7 standard tests passed.** An eighth, optional test exercises local Spark CSV-to-Parquet conversion and also passed.

The AWS smoke test processed the **2026-12-05 UTC** partition in `eu-central-1`. All **792 Parquet rows** matched the source CSV field for field. Glue Data Quality reported 16 passed rules and one coverage shortfall. The report named **TRX** as missing and identified **55 empty 15-minute intervals**, with no blocking errors.

One Athena query read `crypto_pipeline.quotes` through the Glue Catalog. Counts, unique IDs, averages, minimums, and maximums matched the source CSV by market.

| Market | Verified rows |
| --- | ---: |
| Coinbase | 369 |
| CoinMarketCap | 27 |
| CoinStats | 369 |
| KuCoin | 27 |

Glue used **214 DPU-seconds** over **107 seconds** on two G.1X workers and completed on its first attempt. Athena scanned **9,749 bytes**. Estimated Glue and Athena query charges were **about $0.026** before credits, taxes, and S3 or CloudWatch charges.

| Status | Scope |
| --- | --- |
| Verified | Live TiDB export and S3 upload, deployed CloudFormation stack, Glue ETL and Data Quality, Glue Data Catalog, and one Athena query |
| Implemented, awaiting a scheduled run | Daily GitHub Actions workflow |
| Planned | Enable the schedule and build a Power BI dashboard |

## Run the exporter

Use a TiDB account with `SELECT` on `crypto.crypto_details` and an AWS profile with `s3:PutObject` on `raw/quotes/*` in an existing private bucket in `eu-central-1`.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
test -f .env || cp .env.example .env
chmod 600 .env
```

Set `TIDB_HOST`, `TIDB_USER`, `TIDB_PASSWORD`, `S3_BUCKET`, and `AWS_PROFILE` in `.env`. The defaults are database `crypto`, TiDB port `4000`, and AWS region `eu-central-1`. Set `TIDB_CA_PATH` only if you need a custom CA bundle. The connection verifies the certificate and server hostname. Use the AWS profile for AWS credentials and keep `.env` local.

```sh
set -a
source ./.env
set +a
python export_quotes.py --bootstrap --csv-only
python export_quotes.py --bootstrap
```

The `--csv-only` flag writes local CSVs without an AWS call. Run `python export_quotes.py` for yesterday UTC or add `--date YYYY-MM-DD` to replay a date within the seven-day export window.

## Deploy to AWS

Configure the deployment, operator, and analyst permissions using the [AWS Console IAM guide](infra/iam/README.md). Use a separate deployment profile. The stack uses an existing private SSE-S3 bucket in the same account and region. It provisions the Glue job, Glue catalog, IAM resources, and Athena workgroup. Deploy and run the smoke test only after approving the AWS charges.

```sh
export AWS_PROFILE=crypto-pipeline-deployer
export AWS_REGION=eu-central-1 AWS_DEFAULT_REGION=eu-central-1
stack=crypto-data-pipeline-aws
bucket=YOUR_EXISTING_BUCKET
role_arn=arn:aws:iam::ACCOUNT_ID:role/crypto-data-pipeline-aws-cfn

aws s3api put-object --bucket "$bucket" --key scripts/quotes_etl.py --body quotes_etl.py
aws cloudformation create-stack --template-body file://infra/template.yaml \
  --stack-name "$stack" --role-arn "$role_arn" --capabilities CAPABILITY_NAMED_IAM \
  --parameters "ParameterKey=BucketName,ParameterValue=$bucket"
aws cloudformation wait stack-create-complete --stack-name "$stack"
```

Use `update-stack` and `stack-update-complete` for an existing stack. If OIDC is already configured, preserve the `GitHubRepository` stack parameter with `ParameterKey=GitHubRepository,UsePreviousValue=true` unless you intend to change it. For the smoke test, switch to the operator profile and choose one date with an uploaded CSV. Check the job status and its S3 quality report before running Athena under the analyst profile.

```sh
day=YYYY-MM-DD
export AWS_PROFILE=crypto-pipeline-operator
run_id=$(aws glue start-job-run --job-name "${stack}-quotes-etl" \
  --arguments "$(printf '{"--quote_date":"%s"}' "$day")" --query JobRunId --output text)
aws glue get-job-run --job-name "${stack}-quotes-etl" --run-id "$run_id" \
  --query JobRun.JobRunState --output text
```

Once the Glue job reports `SUCCEEDED`, run the query:

```sh
export AWS_PROFILE=crypto-pipeline-analyst
aws athena start-query-execution --work-group "${stack}-athena" \
  --query-string "SELECT symbol, count(*) AS quotes FROM crypto_pipeline.quotes WHERE quote_date = '$day' GROUP BY symbol ORDER BY symbol"
```

The [Athena SQL](athena/) covers daily average/minimum/maximum prices, market comparisons, and daily trends. The workgroup caps scans at 10 MiB per query. Glue uses two `G.1X` workers, a five-minute timeout, and zero automated retries. The [IAM guide](infra/iam/README.md#single-run-cost-in-eu-central-1) includes the estimated smoke-test cost.

### Enable daily processing

1. Publish the project to a GitHub repository with `main` as the default branch. In IAM, reuse or create the identity provider `https://token.actions.githubusercontent.com` with audience `sts.amazonaws.com`. [GitHub OIDC setup for AWS](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws)
2. Update the stack's `GitHubRepository` parameter with `OWNER@OWNER_ID/REPO@REPO_ID` for a new repository. Get that value after creating the repository with the command below. Repositories using the legacy OIDC subject format use `OWNER/REPO`. The AWS role trusts an exact subject on `refs/heads/main`. [GitHub OIDC subject formats](https://docs.github.com/en/actions/reference/security/oidc#immutable-subject-claims)
3. In **Settings → Secrets and variables → Actions**, set repository variables `AWS_ROLE_ARN` (the `GitHubRoleArn` stack output), `S3_BUCKET`, `GLUE_JOB_NAME`, and `TIDB_HOST`. Set `TIDB_PORT` when it differs from 4000. Add repository secrets `TIDB_USER` and `TIDB_PASSWORD` for the read-only account. The runner must be able to reach TiDB over TLS.
4. Set `PIPELINE_ENABLED=true` when daily AWS runs are approved. The workflow runs at **01:17 UTC**, exports the previous complete UTC date, and submits one Glue run without retrying the submission. Use **Run workflow** with a date to replay a missed day within the TiDB retention window. Read the existing Glue run status before repeating an ambiguous submission. [GitHub Actions schedule](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#schedule)

```sh
gh api repos/OWNER/REPO --jq '"\(.owner.login)@\(.owner.id)/\(.name)@\(.id)"'
```

For the first publication, create an empty GitHub repository, then connect it and push:

```sh
git remote add origin https://github.com/OWNER/REPO.git
git push -u origin main
```

## Local checks

```sh
python -m unittest discover -s tests -v
python -m pip install cfn-lint
cfn-lint --region eu-central-1 --template infra/template.yaml
```

With Java 17 and `pyspark==3.5.4` installed in the local test environment, run `RUN_SPARK_TESTS=1 python -m unittest discover -s tests -v` for the Spark round-trip test. The tests use fixtures and AWS stubs.
