output "lake_bucket_name" {
  description = "Set as the GitHub repo variable LAKE_BUCKET."
  value       = google_storage_bucket.lake.name
}

output "ingest_service_account_email" {
  description = "Set as the GitHub repo variable GCP_INGEST_SA."
  value       = google_service_account.ingest.email
}

output "wif_provider" {
  description = "Set as the GitHub repo variable GCP_WIF_PROVIDER."
  value       = google_iam_workload_identity_pool_provider.github.name
}
