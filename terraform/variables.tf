variable "aws_region" {
  description = "AWS region where all resources are deployed"
  type        = string
  default     = "us-east-1"
}

variable "s3_bucket_name" {
  description = "Existing S3 bucket for raw, curated, scripts, and temp folders"
  type        = string
  default     = "red-sdc"
}

variable "secret_name" {
  description = "AWS Secrets Manager secret name storing pipeline configuration/credentials"
  type        = string
  default     = "customer-complaints/config"
}

variable "glue_database_name" {
  description = "AWS Glue Data Catalog database name"
  type        = string
  default     = "customer_complaints_db"
}

variable "historical_glue_job_name" {
  description = "AWS Glue job name for initial historical load"
  type        = string
  default     = "customer-complaints-historical-load"
}

variable "delta_glue_job_name" {
  description = "AWS Glue job name for incremental SCD Type 2 load"
  type        = string
  default     = "customer-complaints-delta-scd2-load"
}

variable "state_machine_name" {
  description = "AWS Step Functions state machine name"
  type        = string
  default     = "customer-complaints-etl-pipeline"
}