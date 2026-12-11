resource "google_storage_bucket" "lake" {
  name     = var.lake_bucket_name
  location = var.region

  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false

  labels = {
    app = "socialpulse"
  }

  depends_on = [google_project_service.required]
}
