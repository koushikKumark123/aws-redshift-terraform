resource "aws_sfn_state_machine" "etl_pipeline" {
  name     = var.state_machine_name
  role_arn = aws_iam_role.step_functions_role.arn

  definition = templatefile("${path.module}/../step_functions/state_machine.json", {
    job1_name = aws_glue_job.etl_jobs["job1_subscriber_dim"].name
    job2_name = aws_glue_job.etl_jobs["job2_complaint_staff"].name
    job3_name = aws_glue_job.etl_jobs["job3_historical_master"].name
    job4_name = aws_glue_job.etl_jobs["job4_delta_scd2"].name
  })
}