# --------------------------------------------------------------------------- #
# Bootstrap: what must exist before GitHub Actions can deploy the AWS stack.
#   1. An S3 bucket for the main stack's Terraform state.
#   2. One IAM role GitHub Actions assumes through OIDC (temporary credentials, no keys),
#      only from the protected environment "aws" (manual approval), with permissions
#      limited to this project's bucket, Glue database and Athena workgroup.
# The GitHub OIDC provider already exists in the account (one per account), so it is
# looked up, not created.
#
# Applied by the account owner (CloudShell or a local admin profile). Its state lives in
# the bucket it creates, under its own key, so it does not depend on one machine:
#   terraform init -backend-config="bucket=grid-telemetry-tfstate-<account>"
#   terraform apply
# On a new account the bucket does not exist yet: the first apply runs with the backend
# block commented out, then `terraform init -migrate-state` moves the state into it.
# --------------------------------------------------------------------------- #
terraform {
  required_version = ">= 1.10"
  backend "s3" {
    key          = "grid-telemetry/bootstrap/terraform.tfstate"
    region       = "us-east-1"
    use_lockfile = true
  }
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.70"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = {
      Project   = "grid-telemetry-streaming"
      Component = "bootstrap"
      ManagedBy = "terraform"
    }
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "github_repo" {
  description = "Repository allowed to assume the role, owner/repo"
  type        = string
  default     = "ferserna95/grid-telemetry-streaming"
}

variable "github_owner_id" {
  description = "Immutable numeric ID of the repository owner (part of the OIDC sub claim)"
  type        = string
  default     = "144298024"
}

variable "github_repo_id" {
  description = "Immutable numeric ID of the repository (part of the OIDC sub claim)"
  type        = string
  default     = "1493201840"
}

variable "environment" {
  description = "GitHub environment (with required reviewers) allowed to deploy"
  type        = string
  default     = "aws"
}

data "aws_caller_identity" "current" {}

data "aws_iam_openid_connect_provider" "github" {
  url = "https://token.actions.githubusercontent.com"
}

locals {
  account  = data.aws_caller_identity.current.account_id
  prefix   = "grid-telemetry"
  state    = "${local.prefix}-tfstate-${local.account}"
  oidc     = "token.actions.githubusercontent.com"
  arn_glue = "arn:aws:glue:${var.region}:${local.account}"
  owner    = split("/", var.github_repo)[0]
  repo     = split("/", var.github_repo)[1]
  # GitHub may send the sub claim with names or with immutable IDs; accept both, only for the environment.
  subjects = [
    "repo:${var.github_repo}:environment:${var.environment}",
    "repo:${local.owner}@${var.github_owner_id}/${local.repo}@${var.github_repo_id}:environment:${var.environment}",
  ]
}

# --------------------------------------------------------------------------- #
# Remote state
# --------------------------------------------------------------------------- #
resource "aws_s3_bucket" "state" {
  bucket = local.state
  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_versioning" "state" {
  bucket = aws_s3_bucket.state.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "state" {
  bucket = aws_s3_bucket.state.id
  rule {
    id     = "old-state-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "state" {
  bucket = aws_s3_bucket.state.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "state" {
  bucket                  = aws_s3_bucket.state.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# --------------------------------------------------------------------------- #
# Deploy role: GitHub OIDC, environment "aws" only, least privilege
# --------------------------------------------------------------------------- #
data "aws_iam_policy_document" "trust" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [data.aws_iam_openid_connect_provider.github.arn]
    }
    condition {
      test     = "StringEquals"
      variable = "${local.oidc}:aud"
      values   = ["sts.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "${local.oidc}:sub"
      values   = local.subjects
    }
  }
}

resource "aws_iam_role" "deploy" {
  name                 = "${local.prefix}-github-deploy"
  assume_role_policy   = data.aws_iam_policy_document.trust.json
  max_session_duration = 3600
}

data "aws_iam_policy_document" "deploy" {
  statement {
    sid       = "TerraformState"
    actions   = ["s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = [aws_s3_bucket.state.arn, "${aws_s3_bucket.state.arn}/*"]
  }
  statement {
    sid       = "LakeBucket"
    actions   = ["s3:*"]
    resources = ["arn:aws:s3:::${local.prefix}-lake-*", "arn:aws:s3:::${local.prefix}-lake-*/*"]
  }
  statement {
    sid     = "GlueCatalog"
    actions = ["glue:*Database*", "glue:*Table*", "glue:*Partition*", "glue:GetCatalogImportStatus", "glue:GetTags", "glue:TagResource", "glue:UntagResource"]
    # DeleteDatabase is also checked against the database's functions, even when it has none
    resources = [
      "${local.arn_glue}:catalog",
      "${local.arn_glue}:database/grid_telemetry",
      "${local.arn_glue}:table/grid_telemetry/*",
      "${local.arn_glue}:userDefinedFunction/grid_telemetry/*",
    ]
  }
  statement {
    sid       = "GlueReadDefault" # Athena looks up the default database when it starts a query
    actions   = ["glue:GetDatabase", "glue:GetDatabases"]
    resources = ["${local.arn_glue}:catalog", "${local.arn_glue}:database/default"]
  }
  statement {
    sid       = "Athena"
    actions   = ["athena:*"]
    resources = ["arn:aws:athena:${var.region}:${local.account}:workgroup/${local.prefix}", "arn:aws:athena:${var.region}:${local.account}:datacatalog/AwsDataCatalog"]
  }
  statement {
    sid       = "AthenaCreateWorkgroup"
    actions   = ["athena:CreateWorkGroup", "athena:ListWorkGroups", "athena:TagResource"]
    resources = ["*"]
  }
  statement {
    sid       = "Identity"
    actions   = ["sts:GetCallerIdentity"]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "deploy" {
  name   = "grid-telemetry-lake"
  role   = aws_iam_role.deploy.id
  policy = data.aws_iam_policy_document.deploy.json
}

output "state_bucket" {
  value = aws_s3_bucket.state.id
}

output "deploy_role_arn" {
  value = aws_iam_role.deploy.arn
}
