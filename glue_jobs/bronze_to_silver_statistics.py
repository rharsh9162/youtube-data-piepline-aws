"""
Glue Job: Bronze -> Silver (Statistics Data)
---------------------------------------------
Reads raw CSV/JSON statistics from the Bronze layer, applies schema
enforcement, data cleansing, deduplication, and writes Snappy Parquet
to the Silver layer with Glue Data Catalog updates.

Project Defaults (083032719789 / ap-southeast-2):
    --bronze_database  yt_pipeline_bronze_dev
    --bronze_table     raw_statistics
    --silver_bucket    yt-data-pipeline-silver-hraj
    --silver_database  yt-pipeline-silver-dev
    --silver_table     clean_statistics
    --regions          ca,de,fr,gb,in,jp,kr,mx,ru,us
"""

import sys
from datetime import datetime, timezone

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import BooleanType, LongType, StringType
from pyspark.sql.window import Window


def _get_optional_arg(argv: list[str], name: str, default: str) -> str:
    """Read an optional --name value from Glue job sys.argv."""
    flag = f"--{name}"
    if flag in argv:
        idx = argv.index(flag)
        if idx + 1 < len(argv) and not argv[idx + 1].startswith("--"):
            return argv[idx + 1]
    for item in argv:
        if item.startswith(f"{flag}="):
            return item.split("=", 1)[1]
    return default


# -- Job Setup ----------------------------------------------------------------
required_args = getResolvedOptions(sys.argv, ["JOB_NAME"])
JOB_NAME = required_args["JOB_NAME"]

BRONZE_DB = _get_optional_arg(sys.argv, "bronze_database", "yt_pipeline_bronze_dev")
BRONZE_TABLE = _get_optional_arg(sys.argv, "bronze_table", "raw_statistics")
SILVER_BUCKET = _get_optional_arg(
    sys.argv, "silver_bucket", "yt-data-pipeline-silver-hraj"
)
SILVER_DB = _get_optional_arg(sys.argv, "silver_database", "yt-pipeline-silver-dev")
SILVER_TABLE = _get_optional_arg(sys.argv, "silver_table", "clean_statistics")
REGIONS_ARG = _get_optional_arg(
    sys.argv, "regions", "ca,de,fr,gb,in,jp,kr,mx,ru,us"
)
SILVER_PATH = _get_optional_arg(
    sys.argv, "silver_path", f"s3://{SILVER_BUCKET}/youtube/statistics/"
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(JOB_NAME, required_args)
logger = glueContext.get_logger()

logger.info(f"Bronze: {BRONZE_DB}.{BRONZE_TABLE}")
logger.info(f"Silver: {SILVER_DB}.{SILVER_TABLE} -> {SILVER_PATH}")


def _build_region_predicate(regions_csv: str) -> str:
    """Build a Glue pushdown predicate covering lower and uppercase region partitions."""
    regions = [r.strip().lower() for r in regions_csv.split(",") if r.strip()]
    values = []
    for r in regions:
        values.append(f"'{r}'")
        if r.upper() != r:
            values.append(f"'{r.upper()}'")
    return f"region in ({', '.join(values)})"


def _normalize_schema(raw_df: DataFrame) -> DataFrame:
    """Normalize raw YouTube API JSON or Kaggle CSV records into a unified schema."""
    columns = set(raw_df.columns)

    # Raw YouTube Data API v3 JSON payload contains top-level 'items' array
    if "items" in columns and "video_id" not in columns:
        logger.info("Detected raw YouTube API JSON with items array - exploding...")
        exploded = raw_df.select(
            F.explode("items").alias("item"),
            F.col("region").cast(StringType()).alias("region"),
        )
        default_trending = datetime.now(timezone.utc).strftime("%y.%d.%m")
        return exploded.select(
            F.col("item.id").cast(StringType()).alias("video_id"),
            F.lit(default_trending).alias("trending_date"),
            F.col("item.snippet.title").cast(StringType()).alias("title"),
            F.col("item.snippet.channelTitle").cast(StringType()).alias("channel_title"),
            F.col("item.snippet.categoryId").cast(LongType()).alias("category_id"),
            F.col("item.snippet.publishedAt").cast(StringType()).alias("publish_time"),
            F.concat_ws("|", F.col("item.snippet.tags")).alias("tags"),
            F.col("item.statistics.viewCount").cast(LongType()).alias("views"),
            F.col("item.statistics.likeCount").cast(LongType()).alias("likes"),
            F.col("item.statistics.dislikeCount").cast(LongType()).alias("dislikes"),
            F.col("item.statistics.commentCount").cast(LongType()).alias("comment_count"),
            F.col("item.snippet.thumbnails.default.url")
            .cast(StringType())
            .alias("thumbnail_link"),
            F.lit(False).alias("comments_disabled"),
            F.lit(False).alias("ratings_disabled"),
            F.lit(False).alias("video_error_or_removed"),
            F.col("item.snippet.description").cast(StringType()).alias("description"),
            F.col("region"),
        )

    # Pre-flattened YouTube API JSON format
    if "snippet.title" in columns or "snippet__title" in columns:
        logger.info("Detected flattened YouTube API format - mapping columns...")
        use_dot = "snippet.title" in columns
        p = "snippet." if use_dot else "snippet__"
        s = "statistics." if use_dot else "statistics__"
        default_trending = datetime.now(timezone.utc).strftime("%y.%d.%m")

        def pick(col_name: str):
            return F.col(f"`{col_name}`") if "." in col_name else F.col(col_name)

        return raw_df.select(
            F.col("id").cast(StringType()).alias("video_id"),
            F.lit(default_trending).alias("trending_date"),
            pick(f"{p}title").cast(StringType()).alias("title"),
            pick(f"{p}channelTitle").cast(StringType()).alias("channel_title"),
            pick(f"{p}categoryId").cast(LongType()).alias("category_id"),
            pick(f"{p}publishedAt").cast(StringType()).alias("publish_time"),
            (
                pick(f"{p}tags").cast(StringType()).alias("tags")
                if f"{p}tags" in columns
                else F.lit(None).cast(StringType()).alias("tags")
            ),
            pick(f"{s}viewCount").cast(LongType()).alias("views"),
            pick(f"{s}likeCount").cast(LongType()).alias("likes"),
            (
                pick(f"{s}dislikeCount").cast(LongType()).alias("dislikes")
                if f"{s}dislikeCount" in columns
                else F.lit(0).cast(LongType()).alias("dislikes")
            ),
            pick(f"{s}commentCount").cast(LongType()).alias("comment_count"),
            (
                pick(f"{p}thumbnails.default.url")
                .cast(StringType())
                .alias("thumbnail_link")
                if f"{p}thumbnails.default.url" in columns
                else F.lit(None).cast(StringType()).alias("thumbnail_link")
            ),
            F.lit(False).alias("comments_disabled"),
            F.lit(False).alias("ratings_disabled"),
            F.lit(False).alias("video_error_or_removed"),
            pick(f"{p}description").cast(StringType()).alias("description"),
            F.col("region").cast(StringType()).alias("region"),
        )

    # Kaggle CSV format
    logger.info("Detected Kaggle CSV format - casting types...")
    return raw_df.select(
        F.col("video_id").cast(StringType()),
        F.col("trending_date").cast(StringType()),
        F.col("title").cast(StringType()),
        F.col("channel_title").cast(StringType()),
        F.col("category_id").cast(LongType()),
        F.col("publish_time").cast(StringType()),
        F.col("tags").cast(StringType()),
        F.col("views").cast(LongType()),
        F.col("likes").cast(LongType()),
        F.col("dislikes").cast(LongType()),
        F.col("comment_count").cast(LongType()),
        F.col("thumbnail_link").cast(StringType()),
        F.col("comments_disabled").cast(BooleanType()),
        F.col("ratings_disabled").cast(BooleanType()),
        F.col("video_error_or_removed").cast(BooleanType()),
        F.col("description").cast(StringType()),
        F.col("region").cast(StringType()),
    )


# -- Step 1: Read from Bronze -------------------------------------------------
logger.info("Reading from Bronze catalog...")
predicate = _build_region_predicate(REGIONS_ARG)
logger.info(f"Pushdown predicate: {predicate}")

datasource = glueContext.create_dynamic_frame.from_catalog(
    database=BRONZE_DB,
    table_name=BRONZE_TABLE,
    transformation_ctx="datasource",
    push_down_predicate=predicate,
)

df = datasource.toDF()

if df.rdd.isEmpty():
    logger.info("No new records to process. Committing empty job.")
else:
    initial_count = df.count()
    logger.info(f"Bronze records read: {initial_count}")

    # -- Step 2: Schema Enforcement -------------------------------------------
    logger.info("Enforcing schema and casting types...")
    df = _normalize_schema(df)

    # -- Step 3: Data Cleansing -----------------------------------------------
    logger.info("Cleansing data...")

    df = df.filter(
        F.col("video_id").isNotNull() & (F.trim(F.col("video_id")) != "")
    )
    df = df.withColumn("region", F.lower(F.trim(F.col("region"))))

    df = df.withColumn(
        "trending_date_parsed",
        F.when(
            F.col("trending_date").rlike(r"^\d{2}\.\d{2}\.\d{2}$"),
            F.to_date(F.col("trending_date"), "yy.dd.MM"),
        ).when(
            F.col("trending_date").rlike(r"^\d{4}-\d{2}-\d{2}"),
            F.to_date(F.substring(F.col("trending_date"), 1, 10), "yyyy-MM-dd"),
        ).otherwise(F.lit(None).cast("date")),
    )

    for col_name in ["views", "likes", "dislikes", "comment_count"]:
        df = df.withColumn(col_name, F.coalesce(F.col(col_name), F.lit(0)))

    df = df.withColumn(
        "like_ratio",
        F.when(
            F.col("views") > 0,
            F.round(F.col("likes") / F.col("views") * 100, 4),
        ).otherwise(F.lit(0.0)),
    )
    df = df.withColumn(
        "engagement_rate",
        F.when(
            F.col("views") > 0,
            F.round(
                (F.col("likes") + F.col("dislikes") + F.col("comment_count"))
                / F.col("views")
                * 100,
                4,
            ),
        ).otherwise(F.lit(0.0)),
    )

    df = df.withColumn("_processed_at", F.current_timestamp())
    df = df.withColumn("_job_name", F.lit(JOB_NAME))

    # -- Step 4: Deduplication ------------------------------------------------
    logger.info("Deduplicating...")
    dedup_window = Window.partitionBy(
        "video_id", "region", "trending_date_parsed"
    ).orderBy(
        F.col("views").desc_nulls_last(),
        F.col("likes").desc_nulls_last(),
        F.col("comment_count").desc_nulls_last(),
        F.col("publish_time").desc_nulls_last(),
    )

    df = (
        df.withColumn("_row_num", F.row_number().over(dedup_window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )

    df.cache()

    # -- Step 5: Data Quality Checks (Single Pass) ----------------------------
    logger.info("Running data quality checks...")
    dq_row = df.agg(
        F.count(F.lit(1)).alias("clean_count"),
        F.sum(F.when(F.col("video_id").isNull(), 1).otherwise(0)).alias("null_video_id"),
        F.sum(F.when(F.col("title").isNull(), 1).otherwise(0)).alias("null_title"),
        F.sum(F.when(F.col("channel_title").isNull(), 1).otherwise(0)).alias(
            "null_channel_title"
        ),
        F.sum(F.when(F.col("trending_date_parsed").isNull(), 1).otherwise(0)).alias(
            "null_trending_date"
        ),
        F.sum(F.when(F.col("views") < 0, 1).otherwise(0)).alias("negative_views"),
    ).collect()[0]

    clean_count = dq_row["clean_count"]
    logger.info(
        f"After cleansing & dedup: {clean_count} records (removed {initial_count - clean_count})"
    )

    for metric in [
        "null_video_id",
        "null_title",
        "null_channel_title",
        "null_trending_date",
        "negative_views",
    ]:
        if dq_row[metric] and dq_row[metric] > 0:
            logger.warn(f"DQ WARNING: {metric} = {dq_row[metric]}")

    # -- Step 6: Write to Silver Layer ----------------------------------------
    logger.info(f"Writing to Silver: {SILVER_PATH}")
    dynamic_frame = DynamicFrame.fromDF(df, glueContext, "silver_statistics")

    sink = glueContext.getSink(
        connection_type="s3",
        path=SILVER_PATH,
        enableUpdateCatalog=True,
        updateBehavior="UPDATE_IN_DATABASE",
        partitionKeys=["region"],
    )
    sink.setCatalogInfo(catalogDatabase=SILVER_DB, catalogTableName=SILVER_TABLE)
    sink.setFormat("glueparquet", compression="snappy")
    sink.writeFrame(dynamic_frame)

    df.unpersist()
    logger.info(f"Silver write complete. {clean_count} records written.")

job.commit()
