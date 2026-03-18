# =============================================================================
# Medallion Data Lake -- AWS Infrastructure
# =============================================================================
#
# Provisions:
#   - S3 buckets for Bronze / Silver / Gold layers
#   - AWS Glue Data Catalog databases
#   - IAM roles and policies for pipeline access
#   - S3 lifecycle rules and encryption
#
# Usage:
#   cd terraform/aws
#   terraform init
#   terraform plan -var="environment=dev"
#   terraform apply -var="environment=dev"
# =============================================================================

terraform {
  required_version = ">= 1.5"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  backend "s3" {
    bucket         = "my-org-terraform-state"
    key            = "medallion-data-lake/aws/terraform.tfstate"
    region         = "us-east-1"
    dynamodb_table = "terraform-lock"
    encrypt        = true
  }
}

# ---------------------------------------------------------------------------
# Variables
# ---------------------------------------------------------------------------

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of: dev, staging, prod"
  }
}

variable "aws_region" {
  description = "AWS region for all resources"
  type        = string
  default     = "us-east-1"
}

variable "project_name" {
  description = "Project name used for resource naming"
  type        = string
  default     = "medallion-lake"
}

variable "data_retention_days" {
  description = "Number of days to retain data in Bronze before transitioning to IA"
  type        = number
  default     = 90
}

variable "tags" {
  description = "Common tags applied to all resources"
  type        = map(string)
  default     = {}
}

# ---------------------------------------------------------------------------
# Provider
# ---------------------------------------------------------------------------

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = merge(
      {
        Project     = var.project_name
        Environment = var.environment
        ManagedBy   = "terraform"
      },
      var.tags,
    )
  }
}

# ---------------------------------------------------------------------------
# Locals
# ---------------------------------------------------------------------------

locals {
  prefix = "${var.project_name}-${var.environment}"
  layers = ["bronze", "silver", "gold"]
}

# ---------------------------------------------------------------------------
# KMS Key for encryption at rest
# ---------------------------------------------------------------------------

resource "aws_kms_key" "data_lake" {
  description             = "KMS key for ${local.prefix} data lake encryption"
  deletion_window_in_days = 14
  enable_key_rotation     = true
}

resource "aws_kms_alias" "data_lake" {
  name          = "alias/${local.prefix}-data-lake"
  target_key_id = aws_kms_key.data_lake.key_id
}

# ---------------------------------------------------------------------------
# S3 Buckets -- one per layer
# ---------------------------------------------------------------------------

resource "aws_s3_bucket" "layers" {
  for_each = toset(local.layers)

  bucket        = "${local.prefix}-${each.value}"
  force_destroy = var.environment != "prod"
}

resource "aws_s3_bucket_versioning" "layers" {
  for_each = aws_s3_bucket.layers

  bucket = each.value.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "layers" {
  for_each = aws_s3_bucket.layers

  bucket = each.value.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.data_lake.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "layers" {
  for_each = aws_s3_bucket.layers

  bucket = each.value.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "bronze" {
  bucket = aws_s3_bucket.layers["bronze"].id

  rule {
    id     = "transition-to-ia"
    status = "Enabled"

    transition {
      days          = var.data_retention_days
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = var.data_retention_days * 3
      storage_class = "GLACIER"
    }
  }
}

# ---------------------------------------------------------------------------
# Glue Data Catalog
# ---------------------------------------------------------------------------

resource "aws_glue_catalog_database" "layers" {
  for_each = toset(local.layers)

  name = "${replace(local.prefix, "-", "_")}_${each.value}"

  description = "${title(each.value)} layer database for ${var.project_name}"
}

resource "aws_glue_crawler" "layers" {
  for_each = toset(local.layers)

  name          = "${local.prefix}-${each.value}-crawler"
  role          = aws_iam_role.glue_crawler.arn
  database_name = aws_glue_catalog_database.layers[each.value].name

  s3_target {
    path = "s3://${aws_s3_bucket.layers[each.value].id}/"
  }

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "LOG"
  }

  schedule = var.environment == "prod" ? "cron(0 7 * * ? *)" : null
}

# ---------------------------------------------------------------------------
# IAM -- Glue Crawler Role
# ---------------------------------------------------------------------------

resource "aws_iam_role" "glue_crawler" {
  name = "${local.prefix}-glue-crawler"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "glue.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue_crawler.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_s3_access" {
  name = "${local.prefix}-glue-s3-access"
  role = aws_iam_role.glue_crawler.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:ListBucket",
        ]
        Resource = flatten([
          for bucket in aws_s3_bucket.layers : [
            bucket.arn,
            "${bucket.arn}/*",
          ]
        ])
      },
      {
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:GenerateDataKey",
        ]
        Resource = [aws_kms_key.data_lake.arn]
      }
    ]
  })
}

# ---------------------------------------------------------------------------
# IAM -- Pipeline Execution Role
# ---------------------------------------------------------------------------

resource "aws_iam_role" "pipeline" {
  name = "${local.prefix}-pipeline"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = [
            "ecs-tasks.amazonaws.com",
            "lambda.amazonaws.com",
          ]
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "pipeline_s3" {
  name = "${local.prefix}-pipeline-s3"
  role = aws_iam_role.pipeline.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:ListBucket",
        ]
        Resource = flatten([
          for bucket in aws_s3_bucket.layers : [
            bucket.arn,
            "${bucket.arn}/*",
          ]
        ])
      },
      {
        Effect = "Allow"
        Action = [
          "glue:GetDatabase",
          "glue:GetTable",
          "glue:GetPartitions",
          "glue:CreateTable",
          "glue:UpdateTable",
          "glue:BatchCreatePartition",
        ]
        Resource = ["*"]
      },
      {
        Effect = "Allow"
        Action = [
          "athena:StartQueryExecution",
          "athena:GetQueryExecution",
          "athena:GetQueryResults",
        ]
        Resource = ["*"]
      },
      {
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:GenerateDataKey",
        ]
        Resource = [aws_kms_key.data_lake.arn]
      }
    ]
  })
}

# ---------------------------------------------------------------------------
# Athena Workgroup
# ---------------------------------------------------------------------------

resource "aws_athena_workgroup" "main" {
  name = "${local.prefix}-workgroup"

  configuration {
    enforce_workgroup_configuration = true

    result_configuration {
      output_location = "s3://${aws_s3_bucket.layers["gold"].id}/athena-results/"

      encryption_configuration {
        encryption_option = "SSE_KMS"
        kms_key_arn       = aws_kms_key.data_lake.arn
      }
    }
  }
}

# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------

output "bucket_arns" {
  description = "ARNs of the data lake S3 buckets"
  value       = { for k, v in aws_s3_bucket.layers : k => v.arn }
}

output "bucket_names" {
  description = "Names of the data lake S3 buckets"
  value       = { for k, v in aws_s3_bucket.layers : k => v.id }
}

output "glue_databases" {
  description = "Glue catalog database names"
  value       = { for k, v in aws_glue_catalog_database.layers : k => v.name }
}

output "pipeline_role_arn" {
  description = "ARN of the pipeline execution IAM role"
  value       = aws_iam_role.pipeline.arn
}

output "kms_key_arn" {
  description = "ARN of the data lake KMS key"
  value       = aws_kms_key.data_lake.arn
}
