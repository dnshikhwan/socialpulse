terraform {
  required_version = ">= 1.6"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }

  # Remote state lives in a GCS bucket created once by hand (see README.md).
  # The bucket name is NOT hard-coded: pass it at init time with
  #   terraform init -backend-config="bucket=<project>-tfstate"
  backend "gcs" {
    prefix = "socialpulse"
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}
