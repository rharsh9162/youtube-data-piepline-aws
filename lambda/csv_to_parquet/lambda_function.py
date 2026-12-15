"""
Lambda: Bronze -> Silver (Statistics Data, Parquet)
---------------------------------------------------
Serverless replacement for the Glue Spark job using AWSSDKPandas.
Reads raw Kaggle CSV or YouTube Data API v3 JSON files from the Bronze
S3 bucket, enforces schema, cleanses and deduplicates records, writes
Snappy Parquet partitioned by region to the Silver S3 bucket, and registers
the table in the AWS Glue Data Catalog.

Project Defaults (083032719789 / ap-southeast-2):
    S3_BUCKET_BRONZE      - yt-data-pipeline-bronze-hraj
    S3_BUCKET_SILVER      - yt-data-pipeline-silver-hraj
    GLUE_DB_SILVER        - yt-pipeline-silver-dev
    GLUE_TABLE_STATISTICS - clean_statistics
    SNS_ALERT_TOPIC_ARN   - arn:aws:sns:ap-southeast-2:083032719789:yt-data-pipeline-alerts-dev
"""

import gc
import io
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
    "GLUE_TABLE_STATISTICS",
    "clean_statistics",
)
SNS_TOPIC = os.environ.get(
    "SNS_ALERT_TOPIC_ARN",
    "arn:aws:sns:ap-southeast-2:083032719789:yt-data-pipeline-alerts-dev",
)
BRONZE_PREFIX = "youtube/raw_statistics/"
SILVER_PATH = f"s3://{SILVER_BUCKET}/youtube/statistics/"

SILVER_DTYPES = {
    "video_id": "string",
    "trending_date": "string",
    "title": "string",
    "channel_title": "string",
    "category_id": "bigint",
    "publish_time": "string",
    "tags": "string",
    "views": "bigint",
    "likes": "bigint",
    "dislikes": "bigint",
    "comment_count": "bigint",
    "thumbnail_link": "string",
    "comments_disabled": "boolean",
    "ratings_disabled": "boolean",
    "video_error_or_removed": "boolean",
    "description": "string",
    "trending_date_parsed": "date",
    "like_ratio": "double",
    "engagement_rate": "double",
    "_processed_at": "timestamp",
    "_job_name": "string",
    "region": "string",
}

OUTPUT_COLUMNS = [
    "video_id",
    "trending_date",
    "title",
    "channel_title",
    "category_id",
    "publish_time",
    "tags",
    "views",
    "likes",
    "dislikes",
    "comment_count",
    "thumbnail_link",
    "comments_disabled",
    "ratings_disabled",
    "video_error_or_removed",
    "description",
    "trending_date_parsed",
    "like_ratio",
    "engagement_rate",
    "_processed_at",
    "_job_name",
    "region",
]


def extract_region(key: str) -> str:
    """Extract lowercase region partition value from an S3 key."""
    for part in key.split("/"):
        if part.startswith("region="):
            region = part.split("=", 1)[1].strip().lower()
            if region:
                return region
    raise ValueError(f"Region partition not found in key: {key}")


def list_region_keys(region: str | None = None) -> dict[str, list[str]]:
    """List Bronze CSV/JSON statistics object keys grouped by lowercase region."""
    paginator = s3_client.get_paginator("list_objects_v2")
    prefix = f"{BRONZE_PREFIX}region={region.lower()}/" if region else BRONZE_PREFIX

    grouped: dict[str, list[str]] = {}
    for page in paginator.paginate(Bucket=BRONZE_BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            lower_key = key.lower()
            if not (lower_key.endswith(".csv") or lower_key.endswith(".json")):
                continue
            key_region = extract_region(key)
            grouped.setdefault(key_region, []).append(key)

    return grouped


def _to_bool_series(series: pd.Series) -> pd.Series:
    """Convert mixed boolean/string values into clean booleans."""
    if series.dtype == bool:
        return series
    normalized = series.astype("string").str.strip().str.lower()
    return normalized.isin({"true", "1", "yes"})


def _read_csv_from_s3(bucket: str, key: str) -> pd.DataFrame:
    """Read a Bronze CSV file with UTF-8 replacement fallback for stray bytes."""
    response = s3_client.get_object(Bucket=bucket, Key=key)
    raw_bytes = response["Body"].read()
    text = raw_bytes.decode("utf-8", errors="replace")
    return pd.read_csv(io.StringIO(text), dtype=str, keep_default_na=True)


def _read_api_json_from_s3(bucket: str, key: str) -> pd.DataFrame:
    """Read a YouTube Data API v3 JSON file and flatten items to match CSV schema."""
    response = s3_client.get_object(Bucket=bucket, Key=key)
    payload = json.loads(response["Body"].read().decode("utf-8"))
    items = payload.get("items", [])
    if not items:
        return pd.DataFrame(columns=OUTPUT_COLUMNS)

    flat = pd.json_normalize(items)
    meta = payload.get("_pipeline_metadata", {})
    default_trending = datetime.now(timezone.utc).strftime("%y.%d.%m")
    if meta.get("ingestion_timestamp"):
        try:
            dt = datetime.fromisoformat(meta["ingestion_timestamp"])
            default_trending = dt.strftime("%y.%d.%m")
        except ValueError:
            pass

    def col_or_none(name: str) -> pd.Series:
        if name in flat.columns:
            return flat[name]
        return pd.Series([None] * len(flat), index=flat.index)

    tags_series = col_or_none("snippet.tags").apply(
        lambda v: "|".join(str(x) for x in v) if isinstance(v, list) else v
    )

    return pd.DataFrame({
        "video_id": col_or_none("id"),
        "trending_date": default_trending,
        "title": col_or_none("snippet.title"),
        "channel_title": col_or_none("snippet.channelTitle"),
        "category_id": col_or_none("snippet.categoryId"),
        "publish_time": col_or_none("snippet.publishedAt"),
        "tags": tags_series,
        "views": col_or_none("statistics.viewCount"),
        "likes": col_or_none("statistics.likeCount"),
        "dislikes": col_or_none("statistics.dislikeCount"),
        "comment_count": col_or_none("statistics.commentCount"),
        "thumbnail_link": col_or_none("snippet.thumbnails.default.url"),
        "comments_disabled": False,
        "ratings_disabled": False,
        "video_error_or_removed": False,
        "description": col_or_none("snippet.description"),
    })


def _parse_trending_date(series: pd.Series) -> pd.Series:
    """Parse Kaggle yy.dd.MM or ISO yyyy-MM-dd trending_date into Python date objects."""
    text = series.astype("string").str.strip()
    is_kaggle = text.str.match(r"^\d{2}\.\d{2}\.\d{2}$", na=False)
    is_iso = text.str.match(r"^\d{4}-\d{2}-\d{2}", na=False)

    parsed = pd.Series(pd.NaT, index=series.index, dtype="datetime64[ns]")
    if is_kaggle.any():
        parsed.loc[is_kaggle] = pd.to_datetime(
            text.loc[is_kaggle], format="%y.%d.%m", errors="coerce"
        )
    if is_iso.any():
        parsed.loc[is_iso] = pd.to_datetime(
            text.loc[is_iso].str.slice(0, 10), format="%Y-%m-%d", errors="coerce"
        )
    return parsed.dt.date


def clean_and_dedup(
    df: pd.DataFrame, region: str, job_name: str
) -> tuple[pd.DataFrame, dict]:
    """Enforce types, compute engagement metrics, deduplicate, and gather DQ counts."""
    initial_count = len(df)
    if initial_count == 0:
        return df, {"initial_count": 0, "clean_count": 0}

    df = df.copy()
    df["video_id"] = df["video_id"].astype("string").str.strip()
    df = df[df["video_id"].notna() & (df["video_id"] != "")].copy()

    string_cols = [
        "trending_date",
        "title",
        "channel_title",
        "publish_time",
        "tags",
        "thumbnail_link",
        "description",
    ]
    for col in string_cols:
        if col not in df.columns:
            df[col] = pd.Series(pd.NA, index=df.index, dtype="string")
        else:
            df[col] = df[col].astype("string")

    df["category_id"] = pd.to_numeric(
        df.get("category_id"), errors="coerce"
    ).astype("Int64")

    for num_col in ["views", "likes", "dislikes", "comment_count"]:
        df[num_col] = (
            pd.to_numeric(df.get(num_col), errors="coerce")
            .fillna(0)
            .astype("int64")
        )

    for bool_col in [
        "comments_disabled",
        "ratings_disabled",
        "video_error_or_removed",
    ]:
        df[bool_col] = _to_bool_series(df[bool_col]).astype("boolean")

    df["region"] = pd.Series(region.lower(), index=df.index, dtype="string")
    df["trending_date_parsed"] = _parse_trending_date(df["trending_date"])

    views_positive = df["views"] > 0
    df["like_ratio"] = 0.0
    df.loc[views_positive, "like_ratio"] = (
        (df.loc[views_positive, "likes"] / df.loc[views_positive, "views"]) * 100.0
    ).round(4)

    df["engagement_rate"] = 0.0
    total_eng = (
        df.loc[views_positive, "likes"]
        + df.loc[views_positive, "dislikes"]
        + df.loc[views_positive, "comment_count"]
    )
    df.loc[views_positive, "engagement_rate"] = (
        (total_eng / df.loc[views_positive, "views"]) * 100.0
    ).round(4)

    df["_processed_at"] = pd.Timestamp.now(tz="UTC")
    df["_job_name"] = pd.Series(job_name, index=df.index, dtype="string")

    # Deterministic deduplication keeping highest engagement per video/region/date
    df = df.sort_values(
        by=["views", "likes", "comment_count", "publish_time"],
        ascending=[False, False, False, False],
        na_position="last",
    )
    df = df.drop_duplicates(
        subset=["video_id", "region", "trending_date_parsed"],
        keep="first",
    ).copy()

    df = df[OUTPUT_COLUMNS]

    dq = {
        "initial_count": initial_count,
        "clean_count": len(df),
        "null_title": int(df["title"].isna().sum()),
        "null_channel_title": int(df["channel_title"].isna().sum()),
        "null_trending_date": int(df["trending_date_parsed"].isna().sum()),
        "negative_views": int((df["views"] < 0).sum()),
    }
    return df, dq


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


def _resolve_target_regions(event: dict | None) -> list[str]:
    """Determine which regions to process from S3, EventBridge, or batch payloads."""
    if not isinstance(event, dict) or not event:
        raise ValueError("Event payload must be a non-empty JSON object")

    if "regions" in event and event["regions"]:
        raw = event["regions"]
        if isinstance(raw, str):
            raw = raw.split(",")
        return sorted({str(r).strip().lower() for r in raw if str(r).strip()})

    if "Records" in event:
        regions = set()
        for rec in event["Records"]:
            key = unquote_plus(rec["s3"]["object"]["key"])
            if key.startswith(BRONZE_PREFIX):
                regions.add(extract_region(key))
        return sorted(regions)

    if "s3" in event:
        key = unquote_plus(event["s3"]["object"]["key"])
        return [extract_region(key)]

    detail = event.get("detail")
    if isinstance(detail, dict) and "object" in detail:
        key = detail["object"]["key"]
        return [extract_region(key)]

    if event.get("process_all") is True or event.get("triggered_by") == "step_functions":
        return sorted(list_region_keys().keys())

    raise ValueError("Unsupported Lambda event payload")


def lambda_handler(event, context):
    """Transform Bronze statistics CSV/JSON per region into Silver Parquet."""
    job_name = (
        getattr(context, "function_name", None)
        or "yt-data-pipeline-bronze-to-silver-dev"
    )
    target_regions = _resolve_target_regions(event)
    if not target_regions:
        raise ValueError("No matching Bronze statistics regions found")

    processed = []
    errors = []

    for region in target_regions:
        try:
            keys = list_region_keys(region).get(region, [])
            if not keys:
                logger.warning("No files found for region=%s", region)
                continue

            frames = []
            for key in keys:
                logger.info("Reading s3://%s/%s", BRONZE_BUCKET, key)
                if key.lower().endswith(".json"):
                    frames.append(_read_api_json_from_s3(BRONZE_BUCKET, key))
                else:
                    frames.append(_read_csv_from_s3(BRONZE_BUCKET, key))

            combined = pd.concat(frames, ignore_index=True)
            del frames

            cleaned, dq = clean_and_dedup(combined, region, job_name)
            del combined

            if cleaned.empty:
                logger.warning("No valid records for region=%s", region)
                continue

            wr_response = wr.s3.to_parquet(
                df=cleaned,
                path=SILVER_PATH,
                dataset=True,
                database=GLUE_DB,
                table=GLUE_TABLE,
                partition_cols=["region"],
                mode="overwrite_partitions",
                dtype=SILVER_DTYPES,
                schema_evolution=True,
                compression="snappy",
                index=False,
            )

            logger.info(
                "Wrote region=%s (%d rows, removed %d dupes/invalid) -> %s",
                region,
                dq["clean_count"],
                dq["initial_count"] - dq["clean_count"],
                wr_response["paths"],
            )

            processed.append({
                "region": region,
                "files": len(keys),
                "dq": dq,
                "output_paths": wr_response["paths"],
            })

            del cleaned
            gc.collect()

        except Exception as e:
            logger.error("Error processing region=%s: %s", region, e, exc_info=True)
            errors.append({"region": region, "error": str(e)})

    if errors:
        send_alert(
            subject="[YT Pipeline] Silver statistics transform failed",
            message=json.dumps(errors, indent=2),
        )
        raise RuntimeError(json.dumps(errors))

    return {
        "statusCode": 200,
        "processed": processed,
        "errors": errors,
    }
