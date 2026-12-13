locals {
  name_prefix = "${var.project_prefix}-${var.environment}"

  data_lake_tiers = {
    raw = {
      name            = "${local.name_prefix}-data-lake-raw"
      expiration_days = var.raw_expiration_days
      transition_days = 30
    }
    processed = {
      name            = "${local.name_prefix}-data-lake-processed"
      expiration_days = 365
      transition_days = 60
    }
    analytical = {
      name            = "${local.name_prefix}-data-lake-analytical"
      expiration_days = var.analytical_expiration_days
      transition_days = 0
    }
  }
}

resource "aws_s3_bucket" "data_lake" {
  for_each = local.data_lake_tiers

  bucket        = each.value.name
  force_destroy = var.s3_force_destroy

  tags = {
    DataTier = each.key
  }
}

resource "aws_s3_bucket_versioning" "data_lake" {
  for_each = aws_s3_bucket.data_lake

  bucket = each.value.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data_lake" {
  for_each = aws_s3_bucket.data_lake

  bucket = each.value.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "data_lake" {
  for_each = aws_s3_bucket.data_lake

  bucket = each.value.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "data_lake" {
  for_each = local.data_lake_tiers

  bucket = aws_s3_bucket.data_lake[each.key].id

  rule {
    id     = "${each.key}-tier-lifecycle"
    status = "Enabled"

    filter {}

    dynamic "transition" {
      for_each = each.value.transition_days > 0 ? [each.value.transition_days] : []
      content {
        days          = transition.value
        storage_class = "STANDARD_IA"
      }
    }

    expiration {
      days = each.value.expiration_days
    }
  }
}
