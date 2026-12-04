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
logger = logging.getLogger("Job1_SubscriberDim")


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
        staging_out = f"s3://{bucket}/curated/staging/subscriber_360/"

        subscriber_df = read_clean_csv(spark, f"{raw_base}/subscriber.csv/")
        address_df = read_clean_csv(spark, f"{raw_base}/address.csv/")
        city_df = read_clean_csv(spark, f"{raw_base}/city.csv/")
        country_df = read_clean_csv(spark, f"{raw_base}/country.csv/")
        postpaid_df = read_clean_csv(spark, f"{raw_base}/postpaid_plan.csv/").withColumn(
            "plan_category", F.lit("POSTPAID")
        )
        prepaid_df = read_clean_csv(spark, f"{raw_base}/prepaid_plan.csv/").withColumn(
            "plan_category", F.lit("PREPAID")
        )

        logger.info("Combining postpaid and prepaid plan tables")
        plans_df = postpaid_df.unionByName(prepaid_df, allowMissingColumns=True)

        if "ct_id" in address_df.columns and "city_id" not in address_df.columns:
            address_df = address_df.withColumnRenamed("ct_id", "city_id")
        city_key = find_col(address_df, ["city_id", "city_code", "ct_id"])
        country_key = find_col(city_df, ["country_id", "country_code"])

        logger.info("Joining address -> city -> country hierarchy")
        location_df = address_df.join(city_df, on=city_key, how="left").join(
            country_df, on=country_key, how="left"
        )

        addr_key = find_col(subscriber_df, ["address_id", "addr_id", "subscriber_address_id"])
        _ra = find_col(location_df, ["address_id", "addr_id", "add_id", "subscriber_address_id"])
        if _ra != addr_key: location_df = location_df.withColumnRenamed(_ra, addr_key)
        from pyspark.sql.functions import coalesce, col
        if "plan_id" not in plans_df.columns and "postpaid_plan_id" in plans_df.columns:
            plans_df = plans_df.withColumn("plan_id", coalesce(col("postpaid_plan_id"), col("prepaid_plan_id")))
        _pc = find_col(plans_df, ["plan_id", "tariff_id"])
        if _pc not in subscriber_df.columns and "subscriber_prepaid_plan_id" in subscriber_df.columns:
            subscriber_df = subscriber_df.withColumn(_pc, coalesce(col("subscriber_prepaid_plan_id"), col("subscriber_postpaid_plan_id")))
        plan_key = find_col(subscriber_df, ["plan_id", "tariff_id"])
        sub_pk = find_col(subscriber_df, ["subscriber_id", "sub_id"])

        logger.info("Enriching subscribers with location and plan dimensions")
        subscriber_360_df = (
            subscriber_df.join(location_df, on=addr_key, how="left")
            .join(plans_df, on=plan_key, how="left")
            .dropDuplicates([sub_pk])
        )

        final_count = subscriber_360_df.count()
        logger.info("Writing %d subscriber_360 records to %s", final_count, staging_out)
        subscriber_360_df.write.mode("overwrite").parquet(staging_out)

        job.commit()
        logger.info("Successfully completed %s", args["JOB_NAME"])

    except Exception as e:
        logger.exception("Job %s failed with error: %s", args["JOB_NAME"], e)
        raise


if __name__ == "__main__":
    main()