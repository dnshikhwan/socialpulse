variable "project_id" {
  description = "GCP project ID that hosts the lake."
  type        = string
}

variable "region" {
  description = "Default region (Singapore, nearest to Malaysia). Keep the Phase 4 VM in the same region."
  type        = string
  default     = "asia-southeast1"
}

variable "github_repository" {
  description = "GitHub repository (owner/name) allowed to impersonate the ingestion service account."
  type        = string
  default     = "dnshikhwan/socialpulse"
}

variable "lake_bucket_name" {
  description = "Globally unique name of the GCS data-lake bucket."
  type        = string
}
