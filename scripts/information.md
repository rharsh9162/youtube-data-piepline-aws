Bronze Bucket Name - yt-data-pipeline-bronze-hraj
Silver Bucket Name - yt-data-pipeline-silver-hraj
Gold Bucket Name - yt-data-pipeline-gold-hraj

Script Bucket Name - yt-data-pipeline-script-hraj

SNS ARN - arn:aws:sns:ap-southeast-2:083032719789:yt-data-pipeline-alerts-dev

Glue Bronze - yt_pipeline_bronze_dev
Glue Silver - yt-pipeline-silver-dev
Glue Gold - yt-pipeline-gold-dev

    --bronze_database  yt_pipeline_bronze_dev
    --bronze_table     raw_statistics
    --silver_bucket    yt-data-pipeline-silver-hraj
    --silver_database  yt-pipeline-silver-dev
    --silver_table     clean_statistics



    --silver_database  yt-pipeline-silver-dev
    --gold_bucket      yt-data-pipeline-gold-hraj
    --gold_database    yt-pipeline-gold-dev 