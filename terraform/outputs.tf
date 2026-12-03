output "secret_arn" {
  value = aws_secretsmanager_secret.project_secret.arn
}

output "glue_job_names" {
  value = [for k, job in aws_glue_job.etl_jobs : job.name]
}

output "state_machine_arn" {
  value = aws_sfn_state_machine.etl_pipeline.arn
}