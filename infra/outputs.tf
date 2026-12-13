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
