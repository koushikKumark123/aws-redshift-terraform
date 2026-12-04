resource "aws_glue_catalog_database" "curated_db" {
  name        = "customer_complaints_curated_db"
  description = "Catalog database for curated SCD Type 2 customer complaints Parquet data"
}

resource "aws_glue_crawler" "complaints_master_crawler" {
  name          = "cc-curated-master-crawler"
  database_name = aws_glue_catalog_database.curated_db.name
  role          = "customer-complaints-glue-role"

  s3_target {
    path = "s3://red-sdc/curated/final/customer_complaints_master/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }
}
