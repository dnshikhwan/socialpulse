resource "google_service_account" "ingest" {
  account_id   = "sp-ingest"
  display_name = "SocialPulse ingestion"
  description  = "Writes bronze Parquet to the lake bucket. Used by GitHub Actions via WIF."

  depends_on = [google_project_service.required]
}

# Least privilege: object admin on the lake bucket only, not project-wide.
resource "google_storage_bucket_iam_member" "ingest_lake_admin" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.ingest.email}"
}
