# --------------------------------------------------------------------------- #
# The AWS lakehouse for one pipeline run. Created at the start of the AWS workflow and
# destroyed at the end, so nothing is left running between runs:
#   S3 bucket (Iceberg data + Athena results), Glue database (Iceberg catalog),
#   Athena workgroup (queries capped at 1 GB scanned).
# Costs cents per run. Every resource can be deleted with its contents (force_destroy).
# --------------------------------------------------------------------------- #
terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.70"
    }
  }
  # State in the bootstrap bucket:  terraform init -backend-config="bucket=<state_bucket>"
  backend "s3" {
    key          = "grid-telemetry/aws/terraform.tfstate"
    region       = "us-east-1"
    encrypt      = true
    use_lockfile = true
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
}

provider "aws" {
  region = var.region
  default_tags {
    tags = {
      Project   = "grid-telemetry-streaming"
      ManagedBy = "terraform"
      Lifetime  = "one-workflow-run"
    }
  }
}

data "aws_caller_identity" "current" {}

locals {
  prefix = "grid-telemetry"
}

resource "aws_s3_bucket" "lake" {
  bucket        = "${local.prefix}-lake-${data.aws_caller_identity.current.account_id}"
  force_destroy = true
}

# Safety net: if a run ever fails to destroy the stack, its objects expire after 3 days.
resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "expire-everything"
    status = "Enabled"
    filter {}
    expiration {
      days = 3
    }
    noncurrent_version_expiration {
      noncurrent_days = 1
    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_glue_catalog_database" "grid" {
  name         = "grid_telemetry"
  description  = "Iceberg tables written by the Spark streaming job (one run, then destroyed)"
  location_uri = "s3://${aws_s3_bucket.lake.id}/warehouse/grid_telemetry.db"
}

resource "aws_athena_workgroup" "grid" {
  name          = local.prefix
  force_destroy = true
  configuration {
    enforce_workgroup_configuration    = true
    bytes_scanned_cutoff_per_query     = 1073741824 # 1 GB: at most USD 0.005 per query
    publish_cloudwatch_metrics_enabled = false
    engine_version {
      selected_engine_version = "Athena engine version 3"
    }
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.id}/athena-results/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

output "lake_bucket" {
  value = aws_s3_bucket.lake.id
}

output "warehouse" {
  value = "s3://${aws_s3_bucket.lake.id}/warehouse"
}

output "glue_database" {
  value = aws_glue_catalog_database.grid.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.grid.name
}
