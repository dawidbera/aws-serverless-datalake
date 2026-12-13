output "raw_bucket_name" {
  description = "Name of the Raw Data Lake S3 bucket."
  value       = aws_s3_bucket.data_lake["raw"].bucket
}

output "raw_bucket_arn" {
  description = "ARN of the Raw Data Lake S3 bucket."
  value       = aws_s3_bucket.data_lake["raw"].arn
}

output "processed_bucket_name" {
  description = "Name of the Processed Data Lake S3 bucket."
  value       = aws_s3_bucket.data_lake["processed"].bucket
}

output "processed_bucket_arn" {
  description = "ARN of the Processed Data Lake S3 bucket."
  value       = aws_s3_bucket.data_lake["processed"].arn
}

output "analytical_bucket_name" {
  description = "Name of the Analytical Data Lake S3 bucket."
  value       = aws_s3_bucket.data_lake["analytical"].bucket
}

output "analytical_bucket_arn" {
  description = "ARN of the Analytical Data Lake S3 bucket."
  value       = aws_s3_bucket.data_lake["analytical"].arn
}

output "glue_role_arn" {
  description = "ARN of the IAM role assumed by the AWS Glue Crawler."
  value       = aws_iam_role.glue_crawler.arn
}

output "glue_database_name" {
  description = "Name of the AWS Glue Data Catalog database."
  value       = var.enable_glue ? aws_glue_catalog_database.analytics[0].name : "${var.glue_database_name} (disabled on LocalStack Community)"
}

output "glue_crawler_name" {
  description = "Name of the AWS Glue Crawler for raw audit logs."
  value       = var.enable_glue ? aws_glue_crawler.raw_audit_logs[0].name : "${local.name_prefix}-raw-crawler (disabled on LocalStack Community)"
}

output "athena_workgroup_name" {
  description = "Name of the AWS Athena workgroup."
  value       = var.enable_athena ? aws_athena_workgroup.analytics[0].name : "${local.name_prefix}-workgroup (disabled on LocalStack Community)"
}

output "athena_output_location" {
  description = "S3 URI where Athena stores analytical query results."
  value       = "s3://${aws_s3_bucket.data_lake["analytical"].bucket}/query-results/"
}

output "lambda_function_name" {
  description = "Name of the JSON-to-Parquet ETL Lambda function."
  value       = aws_lambda_function.json_to_parquet.function_name
}

output "processed_crawler_name" {
  description = "Name of the AWS Glue Crawler for processed Parquet audit logs."
  value       = var.enable_glue ? aws_glue_crawler.processed_audit_logs[0].name : "${local.name_prefix}-processed-crawler (disabled on LocalStack Community)"
}
