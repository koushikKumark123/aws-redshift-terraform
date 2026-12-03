import sys
import json
import logging
import boto3
from botocore.exceptions import ClientError
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("Job3_HistoricalMaster")


def get_config(secret_name):
    try:
        logger.info("Fetching configuration from Secrets Manager: %s", secret_name)
        client = boto3.client("secretsmanager")
        response = client.get_secret_value(SecretId=secret_name)
        return json.loads(response["SecretString"])
    except (ClientError, json.JSONDecodeError) as e:
        logger.exception("Failed to retrieve or parse secret '%s': %s", secret_name, e)
        raise


def find_col(df, candidates):
    for col_name in candidates:
        if col_name in df.columns:
            return col_name
    error_msg = f"None of {candidates} found in columns: {df.columns}"
    logger.error(error_msg)
    raise ValueError(error_msg)


def main():
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "SECRET_NAME"])
    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(args["JOB_NAME"], args)

    try:
        logger.info("Starting Glue job: %s", args["JOB_NAME"])
        config = get_config(args["SECRET_NAME"])
        bucket = config["bucket_name"]

        sub_stage_path = f"s3://{bucket}/curated/staging/subscriber_360/"
        comp_stage_path = f"s3://{bucket}/curated/staging/complaint_staff/"
        final_out = f"s3://{bucket}/curated/final/customer_complaints_master/"

        logger.info("Reading staging Parquet datasets from %s and %s", sub_stage_path, comp_stage_path)
        sub_stage = spark.read.parquet(sub_stage_path)
        comp_stage = spark.read.parquet(comp_stage_path)

        sub_key = find_col(comp_stage, ["subscriber_id", "sub_id"])

        overlap_cols = [c for c in sub_stage.columns if c in comp_stage.columns and c != sub_key]
        if overlap_cols:
            logger.info("Dropping overlapping non-key columns from subscriber_360: %s", overlap_cols)
        sub_stage_clean = sub_stage.drop(*overlap_cols)

        logger.info("Joining complaint_staff with subscriber_360 and adding SCD Type 2 audit columns")
        master_df = (
            comp_stage.join(sub_stage_clean, on=sub_key, how="left")
            .withColumn("created_date", F.current_timestamp())
            .withColumn("updated_date", F.lit(None).cast("timestamp"))
            .withColumn("status", F.lit("ACTIVE"))
        )

        baseline_count = master_df.count()
        logger.info("Writing %d ACTIVE baseline records to %s", baseline_count, final_out)
        master_df.write.mode("overwrite").parquet(final_out)

        job.commit()
        logger.info("Successfully completed %s", args["JOB_NAME"])

    except Exception as e:
        logger.exception("Job %s failed with error: %s", args["JOB_NAME"], e)
        raise


if __name__ == "__main__":
    main()