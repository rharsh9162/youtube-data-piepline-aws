"""
Lambda: Data Quality Checks (Silver Layer Gate)
------------------------------------------------
Called by Step Functions (or manually) after the Silver layer is built.
Validates data quality across Silver Glue tables before Gold aggregation runs.

Checks performed:
  1. Row count - is there enough data?
  2. Null percentage - are critical columns populated?
  3. Schema validation - do expected columns exist?
  4. Value range checks - are numeric metrics reasonable?
  5. Freshness - is the latest record within the freshness window?

Project Defaults (083032719789 / ap-southeast-2):
    S3_BUCKET_SILVER        - yt-data-pipeline-silver-hraj
    GLUE_DB_SILVER          - yt-pipeline-silver-dev
    ATHENA_OUTPUT_LOCATION  - s3://yt-data-pipeline-silver-hraj/athena-results/
    SNS_ALERT_TOPIC_ARN     - arn:aws:sns:ap-southeast-2:083032719789:yt-data-pipeline-alerts-dev
"""

import json
import logging
import os
import re
from datetime import datetime, timedelta, timezone

import awswrangler as wr
import boto3
import pandas as pd
from botocore.exceptions import ClientError

# -- Logging ------------------------------------------------------------------
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# -- AWS Clients --------------------------------------------------------------
sns_client = boto3.client("sns")

# -- Config -------------------------------------------------------------------
SILVER_BUCKET = os.environ.get(
    "S3_BUCKET_SILVER",
    "yt-data-pipeline-silver-hraj",
)
GLUE_DB_SILVER = os.environ.get(
    "GLUE_DB_SILVER",
    "yt-pipeline-silver-dev",
)
ATHENA_OUTPUT = os.environ.get(
    "ATHENA_OUTPUT_LOCATION",
    f"s3://{SILVER_BUCKET}/athena-results/",
)
ATHENA_WORKGROUP = os.environ.get("ATHENA_WORKGROUP", "primary")
SNS_TOPIC = os.environ.get(
    "SNS_ALERT_TOPIC_ARN",
    "arn:aws:sns:ap-southeast-2:083032719789:yt-data-pipeline-alerts-dev",
)

# -- Thresholds ---------------------------------------------------------------
MIN_ROW_COUNT = int(os.environ.get("DQ_MIN_ROW_COUNT", "10"))
MAX_NULL_PCT = float(os.environ.get("DQ_MAX_NULL_PERCENT", "5.0"))
MAX_VIEWS = 50_000_000_000  # 50B sanity ceiling for view counts
FRESHNESS_HOURS = int(os.environ.get("DQ_FRESHNESS_HOURS", "48"))

CRITICAL_COLUMNS = {
    "clean_statistics": ["video_id", "title", "channel_title", "views", "region"],
    "clean_reference_data": ["id", "snippet_title", "region"],
}

DEFAULT_TABLES = ["clean_statistics", "clean_reference_data"]


def check_row_count(df: pd.DataFrame, table_name: str) -> dict:
    """Check that table has minimum number of rows."""
    count = len(df)
    passed = count >= MIN_ROW_COUNT
    return {
        "check": "row_count",
        "table": table_name,
        "value": count,
        "threshold": MIN_ROW_COUNT,
        "passed": passed,
        "message": f"Row count: {count} (min: {MIN_ROW_COUNT})",
    }


def check_null_percentage(df: pd.DataFrame, table_name: str) -> list[dict]:
    """Check null percentages for critical columns."""
    results = []
    cols = CRITICAL_COLUMNS.get(table_name, [])

    for col in cols:
        if col not in df.columns:
            results.append({
                "check": "null_pct",
                "table": table_name,
                "column": col,
                "passed": False,
                "message": f"Column '{col}' missing from table",
            })
            continue

        null_pct = (df[col].isna().sum() / len(df)) * 100 if len(df) > 0 else 0.0
        passed = null_pct <= MAX_NULL_PCT
        results.append({
            "check": "null_pct",
            "table": table_name,
            "column": col,
            "value": round(float(null_pct), 2),
            "threshold": MAX_NULL_PCT,
            "passed": passed,
            "message": f"{col} null%: {null_pct:.2f}% (max: {MAX_NULL_PCT}%)",
        })

    return results


def check_schema(df: pd.DataFrame, table_name: str) -> dict:
    """Check that expected critical columns exist."""
    expected = set(CRITICAL_COLUMNS.get(table_name, []))
    actual = set(df.columns)
    missing = sorted(expected - actual)
    passed = len(missing) == 0
    return {
        "check": "schema",
        "table": table_name,
        "missing_columns": missing,
        "passed": passed,
        "message": (
            f"Missing columns: {missing}"
            if missing
            else "All expected columns present"
        ),
    }


def check_value_ranges(df: pd.DataFrame, table_name: str) -> list[dict]:
    """Check that numeric engagement metrics are within reasonable ranges."""
    results = []

    if table_name != "clean_statistics":
        return results

    if "views" in df.columns:
        views = pd.to_numeric(df["views"], errors="coerce")
        negative = int((views < 0).sum())
        extreme = int((views > MAX_VIEWS).sum())
        passed = negative == 0 and extreme == 0
        results.append({
            "check": "value_range",
            "table": table_name,
            "column": "views",
            "negative_count": negative,
            "extreme_count": extreme,
            "passed": passed,
            "message": f"Views: {negative} negative, {extreme} extreme (>{MAX_VIEWS})",
        })

    for col in ("likes", "dislikes", "comment_count"):
        if col in df.columns:
            vals = pd.to_numeric(df[col], errors="coerce")
            negative = int((vals < 0).sum())
            results.append({
                "check": "value_range",
                "table": table_name,
                "column": col,
                "negative_count": negative,
                "passed": negative == 0,
                "message": f"{col}: {negative} negative",
            })

    return results


def check_freshness(df: pd.DataFrame, table_name: str) -> dict:
    """Check that data includes recent records within FRESHNESS_HOURS."""
    if "_processed_at" not in df.columns and "_ingestion_timestamp" not in df.columns:
        return {
            "check": "freshness",
            "table": table_name,
            "passed": True,
            "message": "No timestamp column found - skipping freshness check",
        }

    ts_col = "_processed_at" if "_processed_at" in df.columns else "_ingestion_timestamp"
    parsed = pd.to_datetime(df[ts_col], utc=True, errors="coerce")
    latest = parsed.max()

    if pd.isna(latest):
        return {
            "check": "freshness",
            "table": table_name,
            "passed": False,
            "message": f"Column '{ts_col}' contains no valid timestamps",
        }

    cutoff = datetime.now(timezone.utc) - timedelta(hours=FRESHNESS_HOURS)
    passed = latest.to_pydatetime() >= cutoff
    return {
        "check": "freshness",
        "table": table_name,
        "latest_record": str(latest),
        "cutoff": str(cutoff),
        "passed": passed,
        "message": f"Latest: {latest}, Cutoff: {cutoff}",
    }


def send_alert(subject: str, message: str) -> None:
    """Send data quality failure alert via SNS."""
    if not SNS_TOPIC:
        return
    try:
        sns_client.publish(
            TopicArn=SNS_TOPIC,
            Subject=subject[:100],
            Message=message,
        )
    except ClientError:
        logger.exception("Failed to publish SNS alert")


def lambda_handler(event, context):
    """
    Run data quality checks on Silver layer tables.

    Optional event payload:
    {
        "layer": "silver",
        "database": "yt-pipeline-silver-dev",
        "tables": ["clean_statistics", "clean_reference_data"]
    }
    """
    event = event if isinstance(event, dict) else {}
    database = event.get("database", GLUE_DB_SILVER)
    tables = event.get("tables", DEFAULT_TABLES)
    if isinstance(tables, str):
        tables = [t.strip() for t in tables.split(",") if t.strip()]

    all_results = []
    overall_passed = True

    for table_name in tables:
        if not re.fullmatch(r"[A-Za-z0-9_]+", table_name):
            all_results.append({
                "check": "read_table",
                "table": table_name,
                "passed": False,
                "message": f"Invalid table name: {table_name}",
            })
            overall_passed = False
            continue

        logger.info("Running DQ checks on %s.%s...", database, table_name)

        try:
            query = f'SELECT * FROM "{table_name}" LIMIT 10000'
            df = wr.athena.read_sql_query(
                sql=query,
                database=database,
                s3_output=ATHENA_OUTPUT,
                workgroup=ATHENA_WORKGROUP,
                ctas_approach=False,
            )
        except Exception as e:
            logger.error("Could not read %s.%s: %s", database, table_name, e)
            all_results.append({
                "check": "read_table",
                "table": table_name,
                "passed": False,
                "message": str(e),
            })
            overall_passed = False
            continue

        checks = [
            check_row_count(df, table_name),
            *check_null_percentage(df, table_name),
            check_schema(df, table_name),
            *check_value_ranges(df, table_name),
            check_freshness(df, table_name),
        ]

        for check in checks:
            logger.info(
                "  %s: %s - %s",
                check["check"],
                "PASS" if check["passed"] else "FAIL",
                check["message"],
            )
            if not check["passed"]:
                overall_passed = False

        all_results.extend(checks)

    passed_count = sum(1 for r in all_results if r["passed"])
    total_count = len(all_results)
    logger.info(
        "DQ Summary: %d/%d checks passed. Overall: %s",
        passed_count,
        total_count,
        "PASS" if overall_passed else "FAIL",
    )

    if not overall_passed:
        failed = [r for r in all_results if not r["passed"]]
        send_alert(
            subject="[YT Pipeline] Data quality checks FAILED",
            message=json.dumps(failed, indent=2, default=str),
        )

    return {
        "quality_passed": bool(overall_passed),
        "checks_passed": int(passed_count),
        "checks_total": int(total_count),
        "details": json.loads(json.dumps(all_results, default=str)),
    }
