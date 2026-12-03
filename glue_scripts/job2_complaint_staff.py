import sys
import json
import logging
import boto3
from botocore.exceptions import ClientError
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("Job2_ComplaintStaff")


def get_config(secret_name):
    try:
        logger.info("Fetching configuration from Secrets Manager: %s", secret_name)
        client = boto3.client("secretsmanager")
        response = client.get_secret_value(SecretId=secret_name)
        return json.loads(response["SecretString"])
    except (ClientError, json.JSONDecodeError) as e:
        logger.exception("Failed to retrieve or parse secret '%s': %s", secret_name, e)
        raise


def read_clean_csv(spark, path):
    try:
        logger.info("Reading CSV dataset from: %s", path)
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(path)
        cleaned_df = df.toDF(*[c.lower().strip() for c in df.columns])
        logger.info("Loaded %d rows from %s with columns: %s", cleaned_df.count(), path, cleaned_df.columns)
        return cleaned_df
    except Exception as e:
        logger.exception("Error reading CSV from %s: %s", path, e)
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
        raw_base = f"s3://{bucket}/raw/historical"
        staging_out = f"s3://{bucket}/curated/staging/complaint_staff/"

        complaint_df = read_clean_csv(spark, f"{raw_base}/complaint.csv/")
        staff_df = read_clean_csv(spark, f"{raw_base}/staff.csv/")

        staff_key = find_col(complaint_df, ["staff_id", "assigned_staff_id"])
        comp_pk = find_col(complaint_df, ["complaint_id", "comp_id"])

        logger.info("Joining complaint records with staff details on key '%s'", staff_key)
        complaint_staff_df = complaint_df.join(staff_df, on=staff_key, how="left").dropDuplicates([comp_pk])

        final_count = complaint_staff_df.count()
        logger.info("Writing %d complaint_staff records to %s", final_count, staging_out)
        complaint_staff_df.write.mode("overwrite").parquet(staging_out)

        job.commit()
        logger.info("Successfully completed %s", args["JOB_NAME"])

    except Exception as e:
        logger.exception("Job %s failed with error: %s", args["JOB_NAME"], e)
        raise


if __name__ == "__main__":
    main()