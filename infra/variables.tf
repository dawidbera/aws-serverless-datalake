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
