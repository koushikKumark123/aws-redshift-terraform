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
logger = logging.getLogger("Job4_DeltaSCD2")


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
        logger.info("Loaded %d rows from %s", cleaned_df.count(), path)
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
        hist_base = f"s3://{bucket}/raw/historical"
        delta_base = f"s3://{bucket}/raw/delta"
        final_path = f"s3://{bucket}/curated/final/customer_complaints_master/"

        logger.info("Reading incremental delta files and reference lookup tables")
        delta_comp = read_clean_csv(spark, f"{delta_base}/complaint/")
        delta_sub = read_clean_csv(spark, f"{delta_base}/subscriber/")
        delta_addr = read_clean_csv(spark, f"{delta_base}/address/")
        delta_staff = read_clean_csv(spark, f"{delta_base}/staff/")

        city_df = read_clean_csv(spark, f"{hist_base}/city.csv/")
        country_df = read_clean_csv(spark, f"{hist_base}/country.csv/")
        postpaid_df = read_clean_csv(spark, f"{hist_base}/postpaid_plan.csv/").withColumn(
            "plan_category", F.lit("POSTPAID")
        )
        prepaid_df = read_clean_csv(spark, f"{hist_base}/prepaid_plan.csv/").withColumn(
            "plan_category", F.lit("PREPAID")
        )
        plans_df = postpaid_df.unionByName(prepaid_df, allowMissingColumns=True)

        if "ct_id" in delta_addr.columns and "city_id" not in delta_addr.columns:
            delta_addr = delta_addr.withColumnRenamed("ct_id", "city_id")
        city_key = find_col(delta_addr, ["city_id", "city_code", "ct_id"])
        country_key = find_col(city_df, ["country_id", "country_code"])
        _m = {"sid":"subscriber_id","name":"subscriber_name","mob":"subscriber_mob","email":"subscriber_email","add_id":"subscriber_address_id","sys_cre_date":"subscriber_sys_cre_date","sys_upd_date":"subscriber_sys_upd_date","active_flag":"subscriber_active_flag","prepaid_plan_id":"subscriber_prepaid_plan_id","postpaid_plan_id":"subscriber_postpaid_plan_id"}
        for _o, _n in _m.items():
            if _o in delta_sub.columns and _n not in delta_sub.columns: delta_sub = delta_sub.withColumnRenamed(_o, _n)
        addr_key = find_col(delta_sub, ["address_id", "addr_id", "subscriber_address_id"])
        _ra = find_col(delta_addr, ["address_id", "addr_id", "add_id", "subscriber_address_id"])
        if _ra != addr_key: delta_addr = delta_addr.withColumnRenamed(_ra, addr_key)
        from pyspark.sql.functions import coalesce, col
        if "plan_id" not in plans_df.columns and "postpaid_plan_id" in plans_df.columns:
            plans_df = plans_df.withColumn("plan_id", coalesce(col("postpaid_plan_id"), col("prepaid_plan_id")))
        _pc = find_col(plans_df, ["plan_id", "tariff_id"])
        if _pc not in delta_sub.columns and "subscriber_prepaid_plan_id" in delta_sub.columns:
            delta_sub = delta_sub.withColumn(_pc, coalesce(col("subscriber_prepaid_plan_id"), col("subscriber_postpaid_plan_id")))
        plan_key = find_col(delta_sub, ["plan_id", "tariff_id"])
        for _o, _n in {"cmp_id":"complaint_id","sid":"subscriber_id"}.items():
            if _o in delta_comp.columns and _n not in delta_comp.columns: delta_comp = delta_comp.withColumnRenamed(_o, _n)
        staff_key = find_col(delta_comp, ["staff_id", "assigned_staff_id"])
        sub_key = find_col(delta_comp, ["subscriber_id", "sub_id"])
        comp_pk = find_col(delta_comp, ["complaint_id", "comp_id"])

        logger.info("Enriching incoming delta complaints with subscriber, location, plan, and staff dimensions")
        loc_df = delta_addr.join(city_df, on=city_key, how="left").join(country_df, on=country_key, how="left")
        sub_enriched = delta_sub.join(loc_df, on=addr_key, how="left").join(plans_df, on=plan_key, how="left")
        comp_enriched = delta_comp.join(delta_staff, on=staff_key, how="left")

        overlap_cols = [c for c in sub_enriched.columns if c in comp_enriched.columns and c != sub_key]
        incoming_df = comp_enriched.join(sub_enriched.drop(*overlap_cols), on=sub_key, how="left").dropDuplicates([comp_pk])
        logger.info("Prepared %d deduplicated incoming delta complaint records", incoming_df.count())

        logger.info("Reading existing master table from %s", final_path)
        target_df = spark.read.parquet(final_path)
        inactive_df = target_df.filter(F.col("status") == "INACTIVE")
        active_df = target_df.filter(F.col("status") == "ACTIVE")
        logger.info("Existing master state -> ACTIVE: %d | INACTIVE: %d", active_df.count(), inactive_df.count())

        business_cols = [c for c in active_df.columns if c not in ["created_date", "updated_date", "status"]]
        for col_name in business_cols:
            if col_name not in incoming_df.columns:
                incoming_df = incoming_df.withColumn(col_name, F.lit(None))
        incoming_aligned = incoming_df.select(*business_cols)

        tracked_cols = [c for c in business_cols if c != comp_pk]
        active_hashed = active_df.withColumn(
            "target_hash",
            F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("NULL")) for c in tracked_cols]), 256),
        )
        incoming_hashed = incoming_aligned.withColumn(
            "source_hash",
            F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("NULL")) for c in tracked_cols]), 256),
        )

        logger.info("Comparing SHA-256 hashes to classify unchanged, expired, and new/updated records")
        joined = active_hashed.alias("t").join(incoming_hashed.alias("s"), on=comp_pk, how="full_outer")

        unchanged_active_df = (
            joined.filter(F.col("s.source_hash").isNull() | (F.col("t.target_hash") == F.col("s.source_hash")))
            .select("t.*")
            .drop("target_hash")
        )

        now_ts = F.current_timestamp()
        expired_df = (
            joined.filter(
                F.col("t.target_hash").isNotNull()
                & F.col("s.source_hash").isNotNull()
                & (F.col("t.target_hash") != F.col("s.source_hash"))
            )
            .select("t.*")
            .drop("target_hash")
            .withColumn("updated_date", now_ts)
            .withColumn("status", F.lit("INACTIVE"))
        )

        new_or_updated_active_df = (
            joined.filter(
                F.col("s.source_hash").isNotNull()
                & (F.col("t.target_hash").isNull() | (F.col("t.target_hash") != F.col("s.source_hash")))
            )
            .select("s.*")
            .drop("source_hash")
            .withColumn("created_date", now_ts)
            .withColumn("updated_date", F.lit(None).cast("timestamp"))
            .withColumn("status", F.lit("ACTIVE"))
        )

        final_scd2_df = (
            inactive_df.select(target_df.columns)
            .unionByName(unchanged_active_df.select(target_df.columns))
            .unionByName(expired_df.select(target_df.columns))
            .unionByName(new_or_updated_active_df.select(target_df.columns))
        )

        final_scd2_df.cache()
        total_final_rows = final_scd2_df.count()
        logger.info(
            "SCD2 merge breakdown -> Prior INACTIVE: %d | Unchanged ACTIVE: %d | Expired to INACTIVE: %d | New/Updated ACTIVE: %d | Total Written: %d",
            inactive_df.count(),
            unchanged_active_df.count(),
            expired_df.count(),
            new_or_updated_active_df.count(),
            total_final_rows,
        )

        final_scd2_df.write.mode("overwrite").parquet(final_path)
        final_scd2_df.unpersist()

        job.commit()
        logger.info("Successfully completed %s", args["JOB_NAME"])

    except Exception as e:
        logger.exception("Job %s failed with error: %s", args["JOB_NAME"], e)
        raise


if __name__ == "__main__":
    main()