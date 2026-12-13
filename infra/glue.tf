resource "aws_glue_catalog_database" "analytics" {
  count = var.enable_glue ? 1 : 0

  name        = var.glue_database_name
  description = "Data Lake catalog database for raw JSON and processed Parquet audit logs."
}

resource "aws_glue_crawler" "raw_audit_logs" {
  count = var.enable_glue ? 1 : 0

  name          = "${local.name_prefix}-raw-crawler"
  database_name = aws_glue_catalog_database.analytics[0].name
  role          = aws_iam_role.glue_crawler.arn
  description   = "Discovers and updates schema for partitioned raw JSON audit logs in S3."
  schedule      = var.glue_crawler_schedule

  s3_target {
    path = "s3://${aws_s3_bucket.data_lake["raw"].bucket}/audit-logs/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  configuration = jsonencode({
    Version = 1.0
    Grouping = {
      TableGroupingPolicy = "CombineCompatibleSchemas"
    }
    CrawlerOutput = {
      Partitions = {
        AddOrUpdateBehavior = "InheritFromTable"
      }
    }
  })
}
