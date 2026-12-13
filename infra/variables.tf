variable "project_prefix" {
  description = "Prefix applied to all Data Lake resource names."
  type        = string
  default     = "audit-datalake"
}

variable "environment" {
  description = "Deployment environment name (e.g. dev, staging, prod)."
  type        = string
  default     = "dev"
}

variable "aws_region" {
  description = "AWS region for Data Lake resources."
  type        = string
  default     = "us-east-1"
}

variable "use_localstack" {
  description = "Toggle LocalStack custom service endpoints instead of real AWS."
  type        = bool
  default     = true
}

variable "localstack_endpoint" {
  description = "LocalStack gateway URL when use_localstack is true."
  type        = string
  default     = "http://localhost:4566"
}

variable "localstack_access_key" {
  description = "Dummy AWS access key used for LocalStack."
  type        = string
  default     = "test"
}

variable "localstack_secret_key" {
  description = "Dummy AWS secret key used for LocalStack."
  type        = string
  default     = "test"
}

variable "s3_force_destroy" {
  description = "Allow destroying non-empty Data Lake buckets (recommended true for local dev)."
  type        = bool
  default     = true
}

variable "raw_expiration_days" {
  description = "Lifecycle expiration in days for raw JSON audit logs."
  type        = number
  default     = 90
}

variable "analytical_expiration_days" {
  description = "Lifecycle expiration in days for Athena analytical query results."
  type        = number
  default     = 30
}

variable "enable_glue" {
  description = "Provision AWS Glue Data Catalog database and Crawler (set false on LocalStack Community where Glue is Pro-only)."
  type        = bool
  default     = true
}

variable "enable_athena" {
  description = "Provision AWS Athena workgroup (set false on LocalStack Community where Athena is Pro-only)."
  type        = bool
  default     = true
}

variable "glue_database_name" {
  description = "Name of the AWS Glue Data Catalog database."
  type        = string
  default     = "audit_analytics_db"
}

variable "glue_crawler_schedule" {
  description = "Cron schedule expression for the Glue Crawler scanning raw audit logs."
  type        = string
  default     = "cron(0 * * * ? *)"
}

variable "lambda_jar_path" {
  description = "Path to the shaded Lambda deployment JAR relative to infra/."
  type        = string
  default     = "../lambda/target/json-to-parquet-lambda-0.1.0.jar"
}
