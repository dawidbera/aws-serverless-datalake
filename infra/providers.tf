provider "aws" {
  region                      = var.aws_region
  access_key                  = var.use_localstack ? var.localstack_access_key : null
  secret_key                  = var.use_localstack ? var.localstack_secret_key : null
  s3_use_path_style           = var.use_localstack
  skip_credentials_validation = var.use_localstack
  skip_metadata_api_check     = var.use_localstack
  skip_requesting_account_id  = var.use_localstack

  endpoints {
    s3             = var.use_localstack ? var.localstack_endpoint : null
    glue           = var.use_localstack ? var.localstack_endpoint : null
    iam            = var.use_localstack ? var.localstack_endpoint : null
    lambda         = var.use_localstack ? var.localstack_endpoint : null
    sts            = var.use_localstack ? var.localstack_endpoint : null
    athena         = var.use_localstack ? var.localstack_endpoint : null
    cloudwatchlogs = var.use_localstack ? var.localstack_endpoint : null
  }

  default_tags {
    tags = {
      Project     = var.project_prefix
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  }
}
