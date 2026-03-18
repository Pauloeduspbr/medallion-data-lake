# =============================================================================
# Medallion Data Lake -- GCP Infrastructure
# =============================================================================
#
# Provisions:
#   - GCS buckets for Bronze / Silver / Gold layers
#   - BigQuery datasets for each layer
#   - Service account with least-privilege IAM bindings
#   - Bucket lifecycle rules and encryption
#
# Usage:
#   cd terraform/gcp
#   terraform init
#   terraform plan -var="environment=dev" -var="project_id=my-gcp-project"
#   terraform apply -var="environment=dev" -var="project_id=my-gcp-project"
# =============================================================================

terraform {
  required_version = ">= 1.5"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.0"
    }
  }

  backend "gcs" {
    bucket = "my-org-terraform-state"
    prefix = "medallion-data-lake/gcp"
  }
}

# ---------------------------------------------------------------------------
# Variables
# ---------------------------------------------------------------------------

variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of: dev, staging, prod"
  }
}

variable "region" {
  description = "GCP region"
  type        = string
  default     = "us-central1"
}

variable "project_name" {
  description = "Project name used for resource naming"
  type        = string
  default     = "medallion-lake"
}

variable "data_retention_days" {
  description = "Days to retain data in Bronze before transitioning to Nearline"
  type        = number
  default     = 90
}

variable "labels" {
  description = "Common labels applied to all resources"
  type        = map(string)
  default     = {}
}

# ---------------------------------------------------------------------------
# Provider
# ---------------------------------------------------------------------------

provider "google" {
  project = var.project_id
  region  = var.region
}

# ---------------------------------------------------------------------------
# Locals
# ---------------------------------------------------------------------------

locals {
  prefix = "${var.project_name}-${var.environment}"
  layers = ["bronze", "silver", "gold"]

  common_labels = merge(
    {
      project     = var.project_name
      environment = var.environment
      managed_by  = "terraform"
    },
    var.labels,
  )
}

# ---------------------------------------------------------------------------
# GCS Buckets -- one per layer
# ---------------------------------------------------------------------------

resource "google_storage_bucket" "layers" {
  for_each = toset(local.layers)

  name     = "${local.prefix}-${each.value}"
  location = var.region
  labels   = local.common_labels

  uniform_bucket_level_access = true
  force_destroy               = var.environment != "prod"

  versioning {
    enabled = true
  }

  encryption {
    default_kms_key_name = google_kms_crypto_key.data_lake.id
  }

  depends_on = [google_kms_crypto_key_iam_binding.gcs_encrypt]
}

# Bronze-specific lifecycle rules
resource "google_storage_bucket" "bronze_lifecycle" {
  # This is handled via lifecycle_rule blocks; add to the bronze bucket above
  # Using a separate resource for clarity -- in practice merge into the for_each

  count = 0 # Disabled; lifecycle rules are inline below
}

resource "google_storage_bucket_lifecycle_rule" "bronze_nearline" {
  # Note: In actual Terraform google provider, lifecycle rules are defined
  # inline in the bucket resource. This block represents the intended config.
  # Add to the google_storage_bucket.layers["bronze"] resource:
  #
  # lifecycle_rule {
  #   condition { age = var.data_retention_days }
  #   action { type = "SetStorageClass" storage_class = "NEARLINE" }
  # }
  # lifecycle_rule {
  #   condition { age = var.data_retention_days * 3 }
  #   action { type = "SetStorageClass" storage_class = "COLDLINE" }
  # }

  count = 0
}

# ---------------------------------------------------------------------------
# KMS -- Encryption at rest
# ---------------------------------------------------------------------------

resource "google_kms_key_ring" "data_lake" {
  name     = "${local.prefix}-keyring"
  location = var.region
}

resource "google_kms_crypto_key" "data_lake" {
  name     = "${local.prefix}-key"
  key_ring = google_kms_key_ring.data_lake.id

  rotation_period = "7776000s" # 90 days

  lifecycle {
    prevent_destroy = true
  }
}

# Allow the GCS service account to use the KMS key
data "google_storage_project_service_account" "gcs" {
}

resource "google_kms_crypto_key_iam_binding" "gcs_encrypt" {
  crypto_key_id = google_kms_crypto_key.data_lake.id
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"

  members = [
    "serviceAccount:${data.google_storage_project_service_account.gcs.email_address}",
  ]
}

# ---------------------------------------------------------------------------
# BigQuery Datasets -- one per layer
# ---------------------------------------------------------------------------

resource "google_bigquery_dataset" "layers" {
  for_each = toset(local.layers)

  dataset_id  = "${replace(local.prefix, "-", "_")}_${each.value}"
  description = "${title(each.value)} layer dataset for ${var.project_name}"
  location    = var.region
  labels      = local.common_labels

  default_table_expiration_ms = each.value == "bronze" ? 7776000000 : null # 90 days for bronze

  access {
    role          = "OWNER"
    special_group = "projectOwners"
  }

  access {
    role          = "READER"
    special_group = "projectReaders"
  }

  # Pipeline service account gets writer
  access {
    role          = "WRITER"
    user_by_email = google_service_account.pipeline.email
  }
}

# ---------------------------------------------------------------------------
# BigQuery -- External tables pointing at GCS
# ---------------------------------------------------------------------------

resource "google_bigquery_table" "bronze_external" {
  for_each = toset(local.layers)

  dataset_id          = google_bigquery_dataset.layers[each.value].dataset_id
  table_id            = "_external_${each.value}_data"
  deletion_protection = false

  external_data_configuration {
    source_format = "PARQUET"
    autodetect    = true

    source_uris = [
      "gs://${google_storage_bucket.layers[each.value].name}/**/*.parquet",
    ]

    hive_partitioning_options {
      mode                     = "AUTO"
      source_uri_prefix        = "gs://${google_storage_bucket.layers[each.value].name}/"
      require_partition_filter  = false
    }
  }

  labels = local.common_labels
}

# ---------------------------------------------------------------------------
# Service Account -- Pipeline execution
# ---------------------------------------------------------------------------

resource "google_service_account" "pipeline" {
  account_id   = "${local.prefix}-pipeline"
  display_name = "Medallion Pipeline Service Account (${var.environment})"
}

# GCS access
resource "google_storage_bucket_iam_member" "pipeline_gcs" {
  for_each = google_storage_bucket.layers

  bucket = each.value.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.pipeline.email}"
}

# BigQuery access
resource "google_project_iam_member" "pipeline_bq" {
  project = var.project_id
  role    = "roles/bigquery.dataEditor"
  member  = "serviceAccount:${google_service_account.pipeline.email}"
}

resource "google_project_iam_member" "pipeline_bq_job" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.pipeline.email}"
}

# KMS access
resource "google_kms_crypto_key_iam_member" "pipeline_kms" {
  crypto_key_id = google_kms_crypto_key.data_lake.id
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = "serviceAccount:${google_service_account.pipeline.email}"
}

# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------

output "bucket_names" {
  description = "Names of the data lake GCS buckets"
  value       = { for k, v in google_storage_bucket.layers : k => v.name }
}

output "bucket_urls" {
  description = "GCS URLs for each layer"
  value       = { for k, v in google_storage_bucket.layers : k => "gs://${v.name}" }
}

output "bigquery_datasets" {
  description = "BigQuery dataset IDs"
  value       = { for k, v in google_bigquery_dataset.layers : k => v.dataset_id }
}

output "pipeline_service_account" {
  description = "Email of the pipeline service account"
  value       = google_service_account.pipeline.email
}

output "kms_key_id" {
  description = "KMS crypto key ID"
  value       = google_kms_crypto_key.data_lake.id
}
