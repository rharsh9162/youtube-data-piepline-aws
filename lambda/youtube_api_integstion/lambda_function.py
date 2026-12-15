"""
Lambda: YouTube Data API Ingestion (Bronze Layer)
--------------------------------------------------
Triggered by EventBridge on a schedule (e.g., every 6 hours) or manually.
Pulls trending videos and category reference data from the YouTube Data API v3
for each configured region and writes raw JSON responses to the Bronze S3 bucket.

Project Defaults (083032719789 / ap-southeast-2):
    S3_BUCKET_BRONZE      - yt-data-pipeline-bronze-hraj
    SNS_ALERT_TOPIC_ARN   - arn:aws:sns:ap-southeast-2:083032719789:yt-data-pipeline-alerts-dev
    YOUTUBE_REGIONS       - US,GB,CA,DE,FR,IN,JP,KR,MX,RU

Required Environment Variable:
    YOUTUBE_API_KEY       - Google API key with YouTube Data API v3 enabled
"""

import json
import logging
import os
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import boto3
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
SNS_TOPIC = os.environ.get(
    "SNS_ALERT_TOPIC_ARN",
    "arn:aws:sns:ap-southeast-2:083032719789:yt-data-pipeline-alerts-dev",
)
DEFAULT_REGIONS = [
    r.strip().upper()
    for r in os.environ.get(
        "YOUTUBE_REGIONS",
        "US,GB,CA,DE,FR,IN,JP,KR,MX,RU",
    ).split(",")
    if r.strip()
]
API_BASE = "https://www.googleapis.com/youtube/v3"
MAX_RESULTS = int(os.environ.get("YOUTUBE_MAX_RESULTS", "50"))


def _get_api_key() -> str:
    """Return the YouTube Data API key from environment variables."""
    api_key = os.environ.get("YOUTUBE_API_KEY", "").strip()
    if not api_key:
        raise ValueError(
            "YOUTUBE_API_KEY environment variable is required and not set"
        )
    return api_key


def _sanitize_error(err: Exception, api_key: str) -> str:
    """Redact the API key from exception messages before logging or alerting."""
    message = str(err)
    if isinstance(err, HTTPError):
        try:
            body = err.read().decode("utf-8", errors="replace")
            if body:
                message = f"{message} | body={body}"
        except Exception:
            pass
    if api_key:
        message = message.replace(api_key, "***REDACTED***")
    return message


def fetch_trending_videos(region_code: str, api_key: str) -> dict:
    """Fetch current most-popular trending videos for an uppercase region code."""
    params = urlencode({
        "part": "snippet,statistics,contentDetails",
        "chart": "mostPopular",
        "regionCode": region_code.upper(),
        "maxResults": MAX_RESULTS,
        "key": api_key,
    })
    url = f"{API_BASE}/videos?{params}"

    req = Request(url, headers={"Accept": "application/json"})
    with urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_video_categories(region_code: str, api_key: str) -> dict:
    """Fetch YouTube video category reference mappings for an uppercase region code."""
    params = urlencode({
        "part": "snippet",
        "regionCode": region_code.upper(),
        "key": api_key,
    })
    url = f"{API_BASE}/videoCategories?{params}"

    req = Request(url, headers={"Accept": "application/json"})
    with urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8"))


def write_to_s3(data: dict, bucket: str, key: str, ingestion_ts: str) -> dict:
    """Write JSON payload to the Bronze S3 bucket with ingestion metadata."""
    body = json.dumps(data, ensure_ascii=False, indent=2)
    return s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=body.encode("utf-8"),
        ContentType="application/json",
        Metadata={
            "ingestion_timestamp": ingestion_ts,
            "source": "youtube_data_api_v3",
        },
    )


def send_alert(subject: str, message: str) -> None:
    """Send partial or full failure alert via SNS."""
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


def _resolve_regions(event: dict | None) -> list[str]:
    """Resolve target regions from event override or configured defaults."""
    if isinstance(event, dict) and event.get("regions"):
        raw_regions = event["regions"]
        if isinstance(raw_regions, str):
            raw_regions = raw_regions.split(",")
        regions = [str(r).strip().upper() for r in raw_regions if str(r).strip()]
        if regions:
            return regions
    return DEFAULT_REGIONS


def lambda_handler(event, context):
    """
    Main handler. Iterates over regions, fetches trending videos and category
    mappings from YouTube Data API v3, and writes JSON files to Bronze S3.
    """
    api_key = _get_api_key()
    regions = _resolve_regions(event)

    now = datetime.now(timezone.utc)
    now_iso = now.isoformat()
    date_partition = now.strftime("%Y-%m-%d")
    hour_partition = now.strftime("%H")
    ingestion_id = now.strftime("%Y%m%d_%H%M%S")

    results = {"success": [], "failed": []}

    for api_region in regions:
        partition_region = api_region.lower()
        logger.info("Processing region: %s", partition_region)

        # -- Fetch trending videos --------------------------------------------
        try:
            trending_data = fetch_trending_videos(api_region, api_key)
            video_count = len(trending_data.get("items", []))

            trending_data["_pipeline_metadata"] = {
                "ingestion_id": ingestion_id,
                "region": partition_region,
                "ingestion_timestamp": now_iso,
                "video_count": video_count,
                "source": "youtube_data_api_v3",
            }

            s3_key = (
                f"youtube/raw_statistics/"
                f"region={partition_region}/"
                f"date={date_partition}/"
                f"hour={hour_partition}/"
                f"{ingestion_id}.json"
            )
            write_to_s3(trending_data, BRONZE_BUCKET, s3_key, now_iso)
            logger.info(
                "Wrote %d videos to s3://%s/%s",
                video_count,
                BRONZE_BUCKET,
                s3_key,
            )

        except (HTTPError, URLError) as e:
            err_msg = _sanitize_error(e, api_key)
            logger.error("API error for %s trending: %s", partition_region, err_msg)
            results["failed"].append({
                "region": partition_region,
                "type": "trending",
                "error": err_msg,
            })
            continue
        except (ClientError, Exception) as e:
            err_msg = _sanitize_error(e, api_key)
            logger.error("Unexpected error for %s trending: %s", partition_region, err_msg)
            results["failed"].append({
                "region": partition_region,
                "type": "trending",
                "error": err_msg,
            })
            continue

        # -- Fetch category reference data ------------------------------------
        try:
            category_data = fetch_video_categories(api_region, api_key)
            category_data["_pipeline_metadata"] = {
                "ingestion_id": ingestion_id,
                "region": partition_region,
                "ingestion_timestamp": now_iso,
                "source": "youtube_data_api_v3",
            }

            ref_key = (
                f"youtube/raw_statistics_reference_data/"
                f"region={partition_region}/"
                f"date={date_partition}/"
                f"{partition_region}_category_id.json"
            )
            write_to_s3(category_data, BRONZE_BUCKET, ref_key, now_iso)
            logger.info(
                "Wrote categories to s3://%s/%s",
                BRONZE_BUCKET,
                ref_key,
            )

        except (HTTPError, URLError) as e:
            err_msg = _sanitize_error(e, api_key)
            logger.error("API error for %s categories: %s", partition_region, err_msg)
            results["failed"].append({
                "region": partition_region,
                "type": "categories",
                "error": err_msg,
            })
            continue
        except (ClientError, Exception) as e:
            err_msg = _sanitize_error(e, api_key)
            logger.error("Unexpected error for %s categories: %s", partition_region, err_msg)
            results["failed"].append({
                "region": partition_region,
                "type": "categories",
                "error": err_msg,
            })
            continue

        results["success"].append(partition_region)

    # -- Summary & Alerting ---------------------------------------------------
    logger.info(
        "Ingestion %s complete. Success: %d/%d regions. Failed: %d.",
        ingestion_id,
        len(results["success"]),
        len(regions),
        len(results["failed"]),
    )

    if results["failed"]:
        send_alert(
            subject=f"[YT Pipeline] Ingestion partial failure - {ingestion_id}",
            message=json.dumps(results, indent=2),
        )

    return {
        "statusCode": 200,
        "ingestion_id": ingestion_id,
        "results": results,
    }
