# YouTube Trending Data Pipeline (AWS)

An end-to-end, serverless **Medallion Architecture (Bronze → Silver → Data Quality Gate → Gold)** data engineering pipeline on AWS for analyzing trending YouTube videos across 10 regions (`CA`, `DE`, `FR`, `GB`, `IN`, `JP`, `KR`, `MX`, `RU`, `US`).

It combines historical Kaggle YouTube trending datasets with automated live ingestion from the **YouTube Data API v3**, orchestrated end-to-end with **AWS Step Functions**, **AWS Lambda**, **AWS Glue (Data Catalog & PySpark ETL)**, **Amazon S3**, **Amazon Athena**, **Amazon SNS**, and **Amazon CloudWatch**.

![YouTube Trending Data Pipeline Architecture](docs/architecture.jpg)

---

## Table of Contents

- [Architecture & Workflow](#architecture--workflow)
  - [1. Data Sources & Bronze Layer (Raw Data)](#1-data-sources--bronze-layer-raw-data)
  - [2. Silver Layer (Cleansed & Standardized Parquet)](#2-silver-layer-cleansed--standardized-parquet)
  - [3. Data Quality Gate](#3-data-quality-gate)
  - [4. Gold Layer (Business Aggregations)](#4-gold-layer-business-aggregations)
  - [5. Orchestration, Security & Alerting](#5-orchestration-security--alerting)
- [Repository Structure](#repository-structure)
- [AWS Resources & Region](#aws-resources--region)
- [Setup & Deployment](#setup--deployment)
- [Key Engineering Fixes & Design Decisions](#key-engineering-fixes--design-decisions)
- [Reference](#reference)

---

## Architecture & Workflow

The pipeline follows a four-stage Medallion workflow orchestrated by AWS Step Functions (`yt-pipeline-orchestation`):

```mermaid
flowchart TD
    Start(["Start Execution"]) --> Ingest["IngestFromYouTubeAPI\n(Lambda: youtube-ingestion-dev)"]

    Ingest -->|"Success"| Wait["WaitForS3Consistency\n(Wait: 10s)"]
    Ingest -.->|"Catch: States.ALL"| FailIngest["NotifyIngestionFailure\n(SNS Alert)"]

    Wait --> ParallelIn

    subgraph ProcessInParallel ["ProcessInParallel (Parallel Silver Transforms)"]
        direction TB
        ParallelIn(["Parallel Start"]) --> Ref["TransformReferenceData\n(Lambda: json-to-parquet-dev)"]
        ParallelIn --> Stats["TransformStatisticsToSilver\n(Lambda: bronze-to-silver-dev)"]
        Ref --> ParallelOut(["Parallel Join"])
        Stats --> ParallelOut
    end

    ParallelOut -->|"Success"| DQ["RunDataQualityChecks\n(Lambda + Athena: data-quality-dev)"]
    ProcessInParallel -.->|"Catch: States.ALL"| FailTransform["NotifyTransformFailure\n(SNS Alert)"]

    DQ -->|"Success"| Choice{"EvaluateDataQuality\nquality_passed == true?"}
    DQ -.->|"Catch: States.ALL"| FailDQ["NotifyDQFailure\n(SNS Alert)"]

    Choice -->|"true"| Gold["RunSilverToGold\n(Glue 6.0 PySpark: silver-to-gold-dev)"]
    Choice -->|"false (Default)"| FailDQ

    Gold -->|"Success"| Success["NotifySuccess\n(SNS Success Alert)"]
    Gold -.->|"Catch: States.ALL"| FailGold["NotifyGoldFailure\n(SNS Alert)"]

    Success --> Done(["Execution Succeeded"])

    FailIngest --> Failed(["PipelineFailed\n(Fail State)"])
    FailTransform --> Failed
    FailDQ --> Failed
    FailGold --> Failed

    classDef terminal fill:#1E293B,stroke:#0F172A,color:#FFFFFF
    classDef lambda fill:#E67E22,stroke:#B95D0B,color:#FFFFFF
    classDef waitNode fill:#475569,stroke:#334155,color:#FFFFFF
    classDef choiceNode fill:#0284C7,stroke:#0369A1,color:#FFFFFF
    classDef glueNode fill:#7C3AED,stroke:#5B21B6,color:#FFFFFF
    classDef successNode fill:#16A34A,stroke:#15803D,color:#FFFFFF
    classDef failNode fill:#DC2626,stroke:#991B1B,color:#FFFFFF

    class Start,Done,ParallelIn,ParallelOut terminal
    class Ingest,Ref,Stats,DQ lambda
    class Wait waitNode
    class Choice choiceNode
    class Gold glueNode
    class Success successNode
    class FailIngest,FailTransform,FailDQ,FailGold,Failed failNode
```

### 1. Data Sources & Bronze Layer (Raw Data)

- **Historical Backfill (`scripts/aws_copy.sh`):** Uploads regional Kaggle YouTube CSVs (`*videos.csv`) and category JSONs (`*_category_id.json`) into the Bronze S3 bucket using Hive-style `region=<code>` partitioning.
- **Automated Live Ingestion (`lambda/youtube_api_integstion/lambda_function.py`):**
  - Calls the **YouTube Data API v3** (`/videos?chart=mostPopular` and `/videoCategories`) across configured regions (`US,GB,CA,DE,FR,IN,JP,KR,MX,RU`).
  - Sends uppercase ISO `regionCode` values to the Google API while writing lowercase Hive-partitioned JSON files to S3 (`region=us/date=YYYY-MM-DD/hour=HH/<ingestion_id>.json`).
  - Redacts `YOUTUBE_API_KEY` from HTTP error messages before logging to CloudWatch or sending SNS failure alerts.
- **Bronze Glue Data Catalog (`yt_pipeline_bronze_dev`):**
  - `raw_statistics` (`OpenCSVSerde`, partitioned by `region`)
  - `raw_statistics_reference_data` (`JsonSerDe`, partitioned by `region`)

### 2. Silver Layer (Cleansed & Standardized Parquet)

Both parallel branches write **Snappy-compressed Apache Parquet** partitioned by `region` using `mode="overwrite_partitions"` for idempotent updates:

- **Reference Data (`lambda/json_to_parquet/lambda_function.py`):**
  - Reads raw category JSON files from Bronze using `boto3` + `json.loads()` (avoiding `awswrangler.s3.read_json()` errors on nested `items` arrays).
  - Validates required fields (`id`, `snippet.title`), strips whitespace, deduplicates by `id`, normalizes dotted column names (`snippet_channel_id`, `snippet_title`, `snippet_assignable`), adds ingestion metadata (`_ingestion_timestamp`, `_source_file`), and registers `yt-pipeline-silver-dev.clean_reference_data`.
  - Supports S3 event notifications, EventBridge S3 events, Step Functions (`{"triggered_by": "step_functions"}`), and full batch runs (`{"process_all": true}`).
- **Statistics Data (`lambda/csv_to_parquet/lambda_function.py` & `glue_jobs/bronze_to_silver_statistics.py`):**
  - Unifies both **Kaggle CSV** files (decoded with UTF-8 `errors="replace"` for international character safety) and **YouTube Data API v3 JSON** payloads.
  - Enforces explicit Silver types (`bigint`, `boolean`, `date`, `double`, `timestamp`), parses `trending_date` (`yy.dd.MM` / `yyyy-MM-dd`) into `trending_date_parsed`, coalesces null metrics to `0`, and derives `like_ratio` and `engagement_rate`.
  - Deduplicates deterministically per `(video_id, region, trending_date_parsed)` keeping the highest engagement record, computes single-pass Data Quality counts, and registers `yt-pipeline-silver-dev.clean_statistics`.
  - Both a **Lambda (`AWSSDKPandas`)** implementation and a **Glue PySpark** script are included.

### 3. Data Quality Gate

- **Validation Lambda (`data_quality/dq_lambda.py`):**
  - Queries `yt-pipeline-silver-dev.clean_statistics` and `yt-pipeline-silver-dev.clean_reference_data` via **Amazon Athena** (`wr.athena.read_sql_query` writing query output to `s3://yt-data-pipeline-silver-hraj/athena-results/`).
  - Executes 5 check categories (18 checks total across both tables):
    1. **Row count** (`>= DQ_MIN_ROW_COUNT`)
    2. **Null percentage** (`<= DQ_MAX_NULL_PERCENT` on critical columns)
    3. **Schema presence** (required columns exist)
    4. **Value range bounds** (non-negative `views`, `likes`, `dislikes`, `comment_count`, and upper-bound sanity check on `views`)
    5. **Freshness** (latest `_processed_at` / `_ingestion_timestamp` within `DQ_FRESHNESS_HOURS`)
  - Returns `quality_passed` to Step Functions and publishes detailed failure payloads to SNS if any check fails.

### 4. Gold Layer (Business Aggregations)

- **Glue 6.0 PySpark ETL (`glue_jobs/silver_to_gold_analytics.py`):**
  - Reads `clean_statistics` and broadcasts `clean_reference_data` joined on `(category_id, region)` to attach `category_name`.
  - Produces three analytics-ready Snappy Parquet tables in `yt-pipeline-gold-dev` (`s3://yt-data-pipeline-gold-hraj/youtube/`), partitioned by `region`:
    1. **`trending_analytics`** — Daily summaries per region (`total_videos`, `total_views`, `total_likes`, `total_dislikes`, `total_comments`, `avg_views_per_video`, `avg_like_ratio`, `avg_engagement_rate`, `max_views`, `unique_channels`, `unique_categories`).
    2. **`channel_analytics`** — Channel performance metrics (`total_videos`, `total_views`, `peak_views`, `times_trending`, `first_trending`, `last_trending`, `categories`, and `rank_in_region`).
    3. **`category_analytics`** — Daily category performance per region including `view_share_pct` (with zero-division protection).

### 5. Orchestration, Security & Alerting

- **Step Functions (`step_functions/pipeline_orchestation.json`):** Standard workflow coordinating ingestion, consistency wait, parallel Silver transforms, Athena-backed DQ checks, branching (`Choice`), synchronous Glue Gold ETL (`glue:startJobRun.sync`), and SNS notifications (`NotifySuccess` / `Notify*Failure` → `PipelineFailed`).
- **IAM Least-Privilege Roles:** Dedicated roles for Lambda (`yt-data-pipeline-lambda-role-dev`), Glue (`yt-data-pipeline-glue-role-dev`), and Step Functions (`yt-data-pipeline-stepfunctions-role-dev`).
- **Monitoring & Alerts:** CloudWatch Logs per Lambda/Glue job and Amazon SNS email alerts (`yt-data-pipeline-alerts-dev`).

---

## Repository Structure

```text
.
├── data/                                    # Category reference JSONs (*_category_id.json); Kaggle *.csv excluded via .gitignore
├── data_quality/
│   └── dq_lambda.py                         # Silver-layer Athena data quality gate Lambda
├── docs/
│   └── architecture.jpg                     # Pipeline architecture diagram
├── glue_jobs/
│   ├── bronze_to_silver_statistics.py       # PySpark Glue job: Bronze -> Silver statistics
│   └── silver_to_gold_analytics.py          # PySpark Glue job: Silver -> Gold aggregations
├── lambda/
│   ├── csv_to_parquet/
│   │   └── lambda_function.py               # Lambda (AWSSDKPandas): Bronze CSV/JSON -> Silver statistics Parquet
│   ├── json_to_parquet/
│   │   └── lambda_function.py               # Lambda (AWSSDKPandas): Bronze category JSON -> Silver reference Parquet
│   └── youtube_api_integstion/
│       └── lambda_function.py               # Lambda: YouTube Data API v3 ingestion -> Bronze S3
├── scripts/
│   ├── aws_copy.sh                          # CLI script to upload Kaggle CSVs and category JSONs to Bronze S3
│   └── information.md                       # Project bucket names and SNS Topic ARN reference
└── step_functions/
    └── pipeline_orchestation.json           # Step Functions Amazon States Language (ASL) definition
```

---

## AWS Resources & Region

Deployed in **`ap-southeast-2` (Asia Pacific — Sydney)**:

| Component | Resource Name / Identifier |
|---|---|
| **Bronze Bucket** | `yt-data-pipeline-bronze-hraj` |
| **Silver Bucket** | `yt-data-pipeline-silver-hraj` |
| **Gold Bucket** | `yt-data-pipeline-gold-hraj` |
| **Scripts Bucket** | `yt-data-pipeline-script-hraj` |
| **Glue Databases** | `yt_pipeline_bronze_dev`, `yt-pipeline-silver-dev`, `yt-pipeline-gold-dev` |
| **Ingestion Lambda** | `yt-data-pipeline-youtube-ingestion-dev` |
| **Reference Transform Lambda** | `yt-data-pipeline-json-to-parquet-dev` (`AWSSDKPandas-Python313`) |
| **Statistics Transform Lambda** | `yt-data-pipeline-bronze-to-silver-dev` (`AWSSDKPandas-Python313`) |
| **Data Quality Lambda** | `yt-data-pipeline-data-quality-dev` (`AWSSDKPandas-Python313`) |
| **Gold Glue Job** | `yt-data-pipeline-silver-to-gold-dev` (Glue 6.0, G.1X, 2 DPUs) |
| **State Machine** | `yt-pipeline-orchestation` (Standard) |
| **SNS Topic** | `yt-data-pipeline-alerts-dev` |

---

## Setup & Deployment

### Prerequisites
- **AWS CLI v2** configured (`ap-southeast-2`)
- **Python 3.13** (for local syntax checks and Lambda packaging)
- **YouTube Data API v3 Key** (from Google Cloud Console)
- **Kaggle Dataset (optional backfill):** [Trending YouTube Video Statistics](https://www.kaggle.com/datasets/datasnaek/youtube-new) — place the CSVs in `data/` and run `scripts/aws_copy.sh`.

### 1. Upload Kaggle Backfill Data (Optional)
```bash
cd data
bash ../scripts/aws_copy.sh
```

### 2. Package & Deploy Lambda Functions
Attach AWS's managed `AWSSDKPandas-Python313` layer (`arn:aws:lambda:ap-southeast-2:336392948345:layer:AWSSDKPandas-Python313:17`) to `json_to_parquet`, `csv_to_parquet`, and `dq_lambda`:

```bash
# Example: Package and update a Lambda function
zip -j function.zip lambda/json_to_parquet/lambda_function.py
aws lambda update-function-code \
  --function-name yt-data-pipeline-json-to-parquet-dev \
  --zip-file fileb://function.zip \
  --region ap-southeast-2
```

Set `YOUTUBE_API_KEY` on `yt-data-pipeline-youtube-ingestion-dev` as an environment variable (or retrieve it from Secrets Manager / SSM Parameter Store).

### 3. Deploy Gold Glue Job & Step Functions State Machine
1. Upload `glue_jobs/silver_to_gold_analytics.py` to `s3://yt-data-pipeline-script-hraj/` and configure Glue job `yt-data-pipeline-silver-to-gold-dev` with `--silver_database=yt-pipeline-silver-dev`, `--gold_bucket=yt-data-pipeline-gold-hraj`, and `--gold_database=yt-pipeline-gold-dev`.
2. Create or update Step Functions state machine `yt-pipeline-orchestation` using `step_functions/pipeline_orchestation.json` with a role trusting `states.amazonaws.com` and allowing `lambda:InvokeFunction`, `glue:StartJobRun`/`GetJobRun`/`GetJobRuns`/`BatchStopJobRun`, and `sns:Publish`.

### 4. Query Results in Amazon Athena
Configure an Athena query result S3 path (e.g., `s3://yt-data-pipeline-silver-hraj/athena-results/`) and run analytics queries against `yt-pipeline-gold-dev`:

```sql
-- Top 10 channels in US by total views
SELECT channel_title, total_videos, total_views, rank_in_region
FROM "yt-pipeline-gold-dev"."channel_analytics"
WHERE region = 'us'
ORDER BY rank_in_region
LIMIT 10;

-- Category view share by region
SELECT region, category_name, SUM(total_views) AS views, AVG(view_share_pct) AS avg_share_pct
FROM "yt-pipeline-gold-dev"."category_analytics"
GROUP BY region, category_name
ORDER BY region, views DESC;
```

---

## Key Engineering Fixes & Design Decisions

- **Manual Glue Data Catalog Registration:** When `glue:CreateCrawler` was restricted on the project, Bronze tables (`raw_statistics`, `raw_statistics_reference_data`) and all 20 regional partitions were registered directly via `aws glue create-table` and `aws glue batch-create-partition`.
- **Serverless Bronze-to-Silver Option:** Implemented `lambda/csv_to_parquet/lambda_function.py` alongside `glue_jobs/bronze_to_silver_statistics.py` so Bronze-to-Silver statistics processing can run in Lambda (`AWSSDKPandas`) with deterministic deduplication and UTF-8 replacement decoding.
- **SNS Topic ARN vs. Subscription ARN:** IAM `sns:Publish` policies and Step Functions `TopicArn` parameters require the **Topic ARN** (`...:yt-data-pipeline-alerts-dev`), not the Subscription ARN suffix (`...:fcfd9017-...`).
- **Explicit Athena Output Path:** `dq_lambda.py` passes `s3_output` explicitly so Athena queries succeed even when the `primary` workgroup has no default output location.
- **Region-Aware Category Joins:** `silver_to_gold_analytics.py` joins `clean_statistics` and `clean_reference_data` on `(category_id, region)` instead of `category_id` alone, preserving region-specific category lists.

---

## Reference

Inspired by Darshil Parmar's AWS YouTube Data Engineering project ([`youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction`](https://github.com/darshilparmar/youtube-data-piepline-aws-s3-lambda-glue-athena-stepfunction)), adapted and extended with YouTube Data API v3 ingestion, an Athena-backed Data Quality Gate, Step Functions orchestration, and project-specific fixes.
