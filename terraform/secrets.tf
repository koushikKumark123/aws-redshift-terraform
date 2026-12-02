resource "aws_secretsmanager_secret" "project_secret" {
  name                    = var.secret_name
  description             = "Configuration and database credentials for Customer Complaints ETL pipeline"
  recovery_window_in_days = 0
}