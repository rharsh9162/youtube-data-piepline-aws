"""
Lambda: JSON Reference Data -> Silver Layer (Parquet)
-----------------------------------------------------
Triggered by S3 event (or EventBridge / Step Functions / manual process_all)
when new category JSON lands in the Bronze bucket under the reference_data prefix.

Project Defaults (083032719789 / ap-southeast-2):
    S3_BUCKET_BRONZE      - yt-data-pipeline-bronze-hraj
    S3_BUCKET_SILVER      - yt-data-pipeline-silver-hraj
    GLUE_DB_SILVER        - yt-pipeline-silver-dev
    GLUE_TABLE_REFERENCE  - clean_reference_data
    SNS_ALERT_TOPIC_ARN   - arn:aws:sns:ap-southeast-2:083032719789:yt-data-pipeline-alerts-dev
"""

import json
import logging
import os
from datetime import datetime, timezone
from urllib.parse import unquote_plus

import awswrangler as wr
import boto3
import pandas as pd
from botocore.exceptions import ClientError

# -- Logging ------------------------------------------------------------------
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# -- AWS Clients --------------------------------------------------------------
s3_client = boto3.client("s3")
sns_client = boto3.client("sns")

# -- Config -------------------------------------------------------------------
BRONZE_BUCKET = os.environ.get(
    "S3_BUCKET_BRONZE",
    "yt-data-pipeline-bronze-hraj",
)
SILVER_BUCKET = os.environ.get(
    "S3_BUCKET_SILVER",
    "yt-data-pipeline-silver-hraj",
)
GLUE_DB = os.environ.get(
    "GLUE_DB_SILVER",
    "yt-pipeline-silver-dev",
)
GLUE_TABLE = os.environ.get(
    "GLUE_TABLE_REFERENCE",
    "clean_reference_data",
)
SNS_TOPIC = os.environ.get(
    "SNS_ALERT_TOPIC_ARN",
    "arn:aws:sns:ap-southeast-2:083032719789:yt-data-pipeline-alerts-dev",
)
BRONZE_PREFIX = "youtube/raw_statistics_reference_data/"
SILVER_PATH = f"s3://{SILVER_BUCKET}/youtube/reference_data/"


def read_json_from_s3(bucket: str, key: str) -> dict:
    """
    Read raw JSON from S3 using boto3 instead of awswrangler.
    awswrangler.s3.read_json() fails on the Kaggle/YouTube category JSON
    because it has mixed types (strings + nested arrays), which pandas
    cannot parse directly into a DataFrame.
    """
    response = s3_client.get_object(Bucket=bucket, Key=key)
    content = response["Body"].read().decode("utf-8")
    return json.loads(content)


def validate_category_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Validate, clean, and normalize the category reference data.
    Returns cleaned DataFrame with SQL-friendly column names or raises ValueError.
    """
    if df.empty:
        raise ValueError("Empty DataFrame - no category items found")

    required_cols = {"id", "snippet.title"}
    actual_cols = set(df.columns)
    missing = required_cols - actual_cols
    if missing:
        raise ValueError(
            f"Missing required columns: {missing}. Available: {sorted(actual_cols)}"
        )

    before = len(df)
    df = df.dropna(subset=["id", "snippet.title"]).copy()
    df["id"] = df["id"].astype("string").str.strip()
    df["snippet.title"] = df["snippet.title"].astype("string").str.strip()
    df = df[(df["id"] != "") & (df["snippet.title"] != "")]

    # Drop duplicate categories (same id)
    df = df.drop_duplicates(subset=["id"], keep="last").copy()
    if df.empty:
        raise ValueError("No valid category records remaining after cleaning")

    after = len(df)
    if before != after:
        logger.info("Removed %d invalid or duplicate categories", before - after)

    # Normalize nested JSON column names to match Silver Glue schema
    df = df.rename(columns={
        "snippet.channelId": "snippet_channel_id",
        "snippet.title": "snippet_title",
        "snippet.assignable": "snippet_assignable",
    })
    df.columns = [c.replace(".", "_") for c in df.columns]

    return df


def extract_region(key: str) -> str:
    """Extract lowercase region partition value from S3 key (e.g., region=US -> us)."""
    for part in key.split("/"):
        if part.startswith("region="):
            region = part.split("=", 1)[1].strip().lower()
            if region:
                return region
    raise ValueError(f"Region partition not found in key: {key}")


def get_existing_records() -> list[dict]:
    """Discover the latest JSON reference file per region in the Bronze bucket."""
    paginator = s3_client.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=BRONZE_BUCKET, Prefix=BRONZE_PREFIX)

    latest_files = {}
    for page in pages:
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(".json"):
                continue
            region = extract_region(key)
            if (
                region not in latest_files
                or obj["LastModified"] > latest_files[region]["LastModified"]
            ):
                latest_files[region] = obj

    return [
        {
            "s3": {
                "bucket": {"name": BRONZE_BUCKET},
                "object": {"key": obj["Key"]},
            }
        }
        for obj in latest_files.values()
    ]


def _extract_records(event: dict | None) -> tuple[list[dict], bool]:
    """Normalize S3, EventBridge, direct, or batch invocation payloads."""
    if not isinstance(event, dict):
        raise ValueError("Event payload must be a JSON object")

    if "Records" in event:
        return event["Records"], True

    if "s3" in event:
        return [event], True

    # EventBridge S3 Event Notification format
    detail = event.get("detail")
    if isinstance(detail, dict) and "bucket" in detail and "object" in detail:
        return [
            {
                "s3": {
                    "bucket": {"name": detail["bucket"]["name"]},
                    "object": {"key": detail["object"]["key"]},
                }
            }
        ], False

    if event.get("process_all") is True or event.get("triggered_by") == "step_functions":
        return get_existing_records(), False

    raise ValueError("Unsupported Lambda event payload")


def send_alert(subject: str, message: str) -> None:
    """Send failure alert via SNS."""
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
    """Process S3, EventBridge, or batch events for Bronze JSON reference files."""
    records, decode_keys = _extract_records(event)
    if not records:
        raise ValueError("No reference files found to process")

    processed = []
    errors = []

    for record in records:
        key = "unknown"
        try:
            s3_info = record["s3"]
            bucket = s3_info["bucket"]["name"]
            key = s3_info["object"]["key"]
            if decode_keys:
                key = unquote_plus(key)

            logger.info("Processing: s3://%s/%s", bucket, key)

            if (
                bucket != BRONZE_BUCKET
                or not key.startswith(BRONZE_PREFIX)
                or not key.endswith(".json")
            ):
                logger.warning("Skipping unsupported file: s3://%s/%s", bucket, key)
                continue

            # -- Read raw JSON ------------------------------------------------
            # Use boto3 + json.loads instead of wr.s3.read_json() because the
            # category JSON has mixed top-level fields alongside a nested
            # "items" array.
            raw_data = read_json_from_s3(bucket, key)

            if "items" not in raw_data or not isinstance(raw_data["items"], list):
                raise ValueError("Invalid JSON: 'items' array missing")

            df = pd.json_normalize(raw_data["items"])
            logger.info("Raw shape: %s", df.shape)

            # -- Validate and normalize columns -------------------------------
            df = validate_category_data(df)

            # -- Add metadata and partition columns ---------------------------
            region = extract_region(key)
            df["_ingestion_timestamp"] = datetime.now(timezone.utc).isoformat()
            df["_source_file"] = key
            df["region"] = region

            logger.info("Clean shape: %s, region: %s", df.shape, region)

            # -- Write to Silver layer as Parquet -----------------------------
            wr_response = wr.s3.to_parquet(
                df=df,
                path=SILVER_PATH,
                dataset=True,
                database=GLUE_DB,
                table=GLUE_TABLE,
                partition_cols=["region"],
                mode="overwrite_partitions",
                schema_evolution=True,
                compression="snappy",
                index=False,
            )

            logger.info("Written to Silver: %s", SILVER_PATH)
            processed.append({
                "key": key,
                "region": region,
                "rows": len(df),
                "output_paths": wr_response["paths"],
            })

        except Exception as e:
            logger.error("Error processing %s: %s", key, e, exc_info=True)
            errors.append({"key": key, "error": str(e)})

    # -- Summary & Alerting ---------------------------------------------------
    if errors:
        send_alert(
            subject="[YT Pipeline] Silver reference transform failed",
            message=json.dumps(errors, indent=2),
        )
        raise RuntimeError(json.dumps(errors))

    return {
        "statusCode": 200,
        "processed": processed,
        "errors": errors,
    }
