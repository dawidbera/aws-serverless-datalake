locals {
  lambda_jar_full_path = "${path.module}/${var.lambda_jar_path}"
  lambda_function_name = "${local.name_prefix}-json-to-parquet"
}

data "aws_iam_policy_document" "lambda_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "lambda_etl" {
  name               = "${local.name_prefix}-lambda-etl-role"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume_role.json
}

data "aws_iam_policy_document" "lambda_etl_permissions" {
  statement {
    sid    = "ReadRawAuditLogs"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:ListBucket",
    ]
    resources = [
      aws_s3_bucket.data_lake["raw"].arn,
      "${aws_s3_bucket.data_lake["raw"].arn}/audit-logs/*",
    ]
  }

  statement {
    sid    = "WriteProcessedParquet"
    effect = "Allow"
    actions = [
      "s3:PutObject",
      "s3:AbortMultipartUpload",
    ]
    resources = [
      "${aws_s3_bucket.data_lake["processed"].arn}/audit-logs/*",
    ]
  }

  statement {
    sid    = "LambdaCloudWatchLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogGroup",
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = ["arn:aws:logs:*:*:*"]
  }
}

resource "aws_iam_role_policy" "lambda_etl" {
  name   = "${local.name_prefix}-lambda-etl-policy"
  role   = aws_iam_role.lambda_etl.id
  policy = data.aws_iam_policy_document.lambda_etl_permissions.json
}

resource "aws_lambda_function" "json_to_parquet" {
  function_name    = local.lambda_function_name
  role             = aws_iam_role.lambda_etl.arn
  handler          = "com.datalake.etl.JsonToParquetHandler::handleRequest"
  runtime          = "java21"
  timeout          = 60
  memory_size      = 512
  filename         = local.lambda_jar_full_path
  source_code_hash = fileexists(local.lambda_jar_full_path) ? filebase64sha256(local.lambda_jar_full_path) : null

  environment {
    variables = {
      PROCESSED_BUCKET     = aws_s3_bucket.data_lake["processed"].bucket
      S3_PATH_STYLE_ACCESS = tostring(var.use_localstack)
    }
  }
}

resource "aws_lambda_permission" "allow_s3_raw" {
  statement_id  = "AllowExecutionFromRawS3Bucket"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.json_to_parquet.function_name
  principal     = "s3.amazonaws.com"
  source_arn    = aws_s3_bucket.data_lake["raw"].arn
}

resource "aws_s3_bucket_notification" "raw_json_trigger" {
  bucket = aws_s3_bucket.data_lake["raw"].id

  lambda_function {
    lambda_function_arn = aws_lambda_function.json_to_parquet.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "audit-logs/"
    filter_suffix       = ".json"
  }

  depends_on = [aws_lambda_permission.allow_s3_raw]
}

resource "aws_glue_crawler" "processed_audit_logs" {
  count = var.enable_glue ? 1 : 0

  name          = "${local.name_prefix}-processed-crawler"
  database_name = aws_glue_catalog_database.analytics[0].name
  role          = aws_iam_role.glue_crawler.arn
  description   = "Discovers and updates schema for processed SNAPPY Parquet audit logs."
  schedule      = var.glue_crawler_schedule

  s3_target {
    path = "s3://${aws_s3_bucket.data_lake["processed"].bucket}/audit-logs/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }
}

resource "aws_glue_catalog_table" "processed_audit_logs" {
  count = var.enable_glue ? 1 : 0

  name          = "processed_audit_logs"
  database_name = aws_glue_catalog_database.analytics[0].name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL              = "TRUE"
    classification        = "parquet"
    "parquet.compression" = "SNAPPY"
  }

  partition_keys {
    name = "year"
    type = "string"
  }
  partition_keys {
    name = "month"
    type = "string"
  }
  partition_keys {
    name = "day"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.data_lake["processed"].bucket}/audit-logs/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
      parameters = {
        "serialization.format" = "1"
      }
    }

    columns {
      name = "event_id"
      type = "string"
    }
    columns {
      name = "timestamp"
      type = "string"
    }
    columns {
      name = "user_id"
      type = "string"
    }
    columns {
      name = "action"
      type = "string"
    }
    columns {
      name = "resource"
      type = "string"
    }
    columns {
      name = "status"
      type = "string"
    }
    columns {
      name = "schema_version"
      type = "string"
    }
    columns {
      name = "correlation_id"
      type = "string"
    }
    columns {
      name = "source_ip"
      type = "string"
    }
    columns {
      name = "duration_ms"
      type = "bigint"
    }
    columns {
      name = "metadata"
      type = "map<string,string>"
    }
  }
}
