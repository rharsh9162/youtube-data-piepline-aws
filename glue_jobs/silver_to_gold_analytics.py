"""
Glue Job: Silver -> Gold (Analytics Aggregations)
--------------------------------------------------
Reads cleansed statistics and reference data from the Silver layer,
joins them, and produces business-level aggregations in the Gold layer
optimized for Amazon Athena and QuickSight.

Gold tables produced:
  1. trending_analytics  - Daily trending summaries per region
  2. channel_analytics   - Channel performance metrics ranked per region
  3. category_analytics  - Category-level trends and view share over time

Project Defaults (083032719789 / ap-southeast-2):
    --silver_database  yt-pipeline-silver-dev
    --gold_bucket      yt-data-pipeline-gold-hraj
    --gold_database    yt-pipeline-gold-dev
"""

import sys

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, functions as F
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

SILVER_DB = _get_optional_arg(sys.argv, "silver_database", "yt-pipeline-silver-dev")
GOLD_BUCKET = _get_optional_arg(
    sys.argv, "gold_bucket", "yt-data-pipeline-gold-hraj"
)
GOLD_DB = _get_optional_arg(sys.argv, "gold_database", "yt-pipeline-gold-dev")

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(JOB_NAME, required_args)
logger = glueContext.get_logger()

logger.info(f"Silver DB: {SILVER_DB}")
logger.info(f"Gold DB: {GOLD_DB} -> s3://{GOLD_BUCKET}/youtube/")


def _enrich_with_categories(stats_df: DataFrame) -> DataFrame:
    """Left-join Silver reference data to attach category_name per category_id and region."""
    logger.info("Attempting to read Silver reference data for category names...")
    try:
        ref_dyf = glueContext.create_dynamic_frame.from_catalog(
            database=SILVER_DB,
            table_name="clean_reference_data",
            transformation_ctx="ref",
        )
        ref_df = ref_dyf.toDF()

        title_col = None
        if "snippet_title" in ref_df.columns:
            title_col = F.col("snippet_title")
        elif "snippet.title" in ref_df.columns:
            title_col = F.col("`snippet.title`")

        if "id" in ref_df.columns and title_col is not None:
            has_region = "region" in ref_df.columns
            if has_region:
                category_lookup = (
                    ref_df.select(
                        F.col("id").cast("long").alias("category_id"),
                        F.lower(F.trim(F.col("region"))).alias("region"),
                        title_col.alias("category_name"),
                    )
                    .filter(F.col("category_id").isNotNull())
                    .dropDuplicates(["category_id", "region"])
                )
                join_keys = ["category_id", "region"]
            else:
                category_lookup = (
                    ref_df.select(
                        F.col("id").cast("long").alias("category_id"),
                        title_col.alias("category_name"),
                    )
                    .filter(F.col("category_id").isNotNull())
                    .dropDuplicates(["category_id"])
                )
                join_keys = ["category_id"]

            logger.info(f"Category lookup entries: {category_lookup.count()}")

            if "category_id" in stats_df.columns:
                stats_df = stats_df.withColumn(
                    "category_id", F.col("category_id").cast("long")
                )
            if has_region and "region" in stats_df.columns:
                stats_df = stats_df.withColumn(
                    "region", F.lower(F.trim(F.col("region")))
                )

            stats_df = stats_df.join(
                F.broadcast(category_lookup),
                on=join_keys,
                how="left",
            )
        else:
            logger.warn(
                "Could not find expected category title columns in reference data. "
                f"Columns found: {ref_df.columns}"
            )
    except Exception as e:
        logger.warn(
            f"Could not load reference data: {e}. Proceeding without category names."
        )

    if "category_name" not in stats_df.columns:
        return stats_df.withColumn("category_name", F.lit("Unknown"))
    return stats_df.fillna("Unknown", subset=["category_name"])


def _write_gold_table(df: DataFrame, table_name: str) -> None:
    """Write a Gold aggregation DataFrame as Snappy Parquet and update Glue Catalog."""
    gold_path = f"s3://{GOLD_BUCKET}/youtube/{table_name}/"
    df.cache()
    row_count = df.count()

    dynamic_frame = DynamicFrame.fromDF(df, glueContext, table_name)
    sink = glueContext.getSink(
        connection_type="s3",
        path=gold_path,
        enableUpdateCatalog=True,
        updateBehavior="UPDATE_IN_DATABASE",
        partitionKeys=["region"],
    )
    sink.setCatalogInfo(catalogDatabase=GOLD_DB, catalogTableName=table_name)
    sink.setFormat("glueparquet", compression="snappy")
    sink.writeFrame(dynamic_frame)

    df.unpersist()
    logger.info(f"Written {row_count} rows -> {gold_path}")


# -- Step 1: Read Silver Tables -----------------------------------------------
logger.info("Reading Silver layer tables...")
stats_dyf = glueContext.create_dynamic_frame.from_catalog(
    database=SILVER_DB,
    table_name="clean_statistics",
    transformation_ctx="stats",
)
stats_df = stats_dyf.toDF()

if stats_df.rdd.isEmpty():
    logger.info("No records found in clean_statistics. Committing empty job.")
else:
    stats_df = _enrich_with_categories(stats_df)
    stats_df.cache()
    logger.info(f"Statistics records: {stats_df.count()}")

    # -- Gold Table 1: Trending Analytics (daily summaries per region) --------
    logger.info("Building Gold: trending_analytics...")
    trending = (
        stats_df.groupBy("region", "trending_date_parsed")
        .agg(
            F.count("video_id").alias("total_videos"),
            F.sum("views").alias("total_views"),
            F.sum("likes").alias("total_likes"),
            F.sum("dislikes").alias("total_dislikes"),
            F.sum("comment_count").alias("total_comments"),
            F.avg("views").alias("avg_views_per_video"),
            F.avg("like_ratio").alias("avg_like_ratio"),
            F.avg("engagement_rate").alias("avg_engagement_rate"),
            F.max("views").alias("max_views"),
            F.countDistinct("channel_title").alias("unique_channels"),
            F.countDistinct("category_id").alias("unique_categories"),
        )
        .withColumn("_aggregated_at", F.current_timestamp())
    )
    _write_gold_table(trending, "trending_analytics")

    # -- Gold Table 2: Channel Analytics --------------------------------------
    logger.info("Building Gold: channel_analytics...")
    channel = stats_df.groupBy("channel_title", "region").agg(
        F.countDistinct("video_id").alias("total_videos"),
        F.sum("views").alias("total_views"),
        F.sum("likes").alias("total_likes"),
        F.sum("comment_count").alias("total_comments"),
        F.avg("views").alias("avg_views_per_video"),
        F.avg("engagement_rate").alias("avg_engagement_rate"),
        F.max("views").alias("peak_views"),
        F.count("trending_date_parsed").alias("times_trending"),
        F.min("trending_date_parsed").alias("first_trending"),
        F.max("trending_date_parsed").alias("last_trending"),
        F.collect_set("category_name").alias("categories"),
    )

    window_rank = Window.partitionBy("region").orderBy(F.col("total_views").desc())
    channel = channel.withColumn(
        "rank_in_region", F.row_number().over(window_rank)
    ).withColumn("_aggregated_at", F.current_timestamp())
    _write_gold_table(channel, "channel_analytics")

    # -- Gold Table 3: Category Analytics (trend over time) -------------------
    logger.info("Building Gold: category_analytics...")
    category = stats_df.groupBy(
        "category_name", "category_id", "region", "trending_date_parsed"
    ).agg(
        F.count("video_id").alias("video_count"),
        F.sum("views").alias("total_views"),
        F.sum("likes").alias("total_likes"),
        F.sum("comment_count").alias("total_comments"),
        F.avg("engagement_rate").alias("avg_engagement_rate"),
        F.countDistinct("channel_title").alias("unique_channels"),
    )

    window_total = Window.partitionBy("region", "trending_date_parsed")
    day_total_views = F.sum("total_views").over(window_total)
    category = category.withColumn(
        "view_share_pct",
        F.when(
            day_total_views > 0,
            F.round(F.col("total_views") / day_total_views * 100, 2),
        ).otherwise(F.lit(0.0)),
    ).withColumn("_aggregated_at", F.current_timestamp())
    _write_gold_table(category, "category_analytics")

    stats_df.unpersist()
    logger.info("Gold layer build complete.")

job.commit()
