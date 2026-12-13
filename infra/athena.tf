resource "aws_athena_workgroup" "analytics" {
  count = var.enable_athena ? 1 : 0

  name          = "${local.name_prefix}-workgroup"
  description   = "Athena workgroup for serverless SQL analytics on the audit Data Lake."
  force_destroy = var.s3_force_destroy

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true

    result_configuration {
      output_location = "s3://${aws_s3_bucket.data_lake["analytical"].bucket}/query-results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
