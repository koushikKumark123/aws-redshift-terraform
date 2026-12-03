resource "aws_glue_catalog_database" "complaints_db" {
  name = var.glue_database_name
}

locals {
  glue_jobs = {
    job1_subscriber_dim = {
      name   = "cc-job1-subscriber-dim"
      script = "job1_subscriber_dim.py"
    }
    job2_complaint_staff = {
      name   = "cc-job2-complaint-staff"
      script = "job2_complaint_staff.py"
    }
    job3_historical_master = {
      name   = var.historical_glue_job_name
      script = "job3_historical_master.py"
    }
    job4_delta_scd2 = {
      name   = var.delta_glue_job_name
      script = "job4_delta_scd2.py"
    }
  }
}

resource "aws_glue_job" "etl_jobs" {
  for_each = local.glue_jobs

  name                    = each.value.name
  role_arn                = aws_iam_role.glue_role.arn
  glue_version            = "4.0"
  worker_type             = "G.1X"
  number_of_workers       = 2
  timeout                 = 60
  job_run_queuing_enabled = true

  execution_property {
    max_concurrent_runs = 3
  }

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${var.s3_bucket_name}/scripts/${each.value.script}"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--TempDir"                          = "s3://${var.s3_bucket_name}/temp/"
    "--SECRET_NAME"                      = var.secret_name
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"                   = "true"
  }
}