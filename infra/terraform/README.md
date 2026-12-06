# Terraform — SocialPulse GCP infrastructure

Phase 1 scope: the data-lake bucket, the `sp-ingest` service account, and keyless
GitHub Actions access via Workload Identity Federation (WIF). The VM, Artifact
Registry, Secret Manager, budget alert and DNS come in Phase 4.

## Prerequisites

- A GCP project with billing enabled
- `gcloud` and `terraform` installed
- `gcloud auth login` and `gcloud auth application-default login`
- `gcloud config set project <PROJECT_ID>` and
  `gcloud auth application-default set-quota-project <PROJECT_ID>`

## One-time: bootstrap the remote-state bucket

Terraform can't create the bucket that stores its own state, so create it by hand:

```bash
gcloud storage buckets create gs://<PROJECT_ID>-tfstate \
  --project=<PROJECT_ID> --location=<REGION> --uniform-bucket-level-access
gcloud storage buckets update gs://<PROJECT_ID>-tfstate --versioning
```

## Apply

```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars   # git-ignored; fill in real values
terraform init -backend-config="bucket=<PROJECT_ID>-tfstate"
terraform plan
terraform apply
```

The state bucket name is passed at `init` (not committed) because backend blocks
can't use variables. Never commit `terraform.tfvars` or any `*.tfstate`.

## After apply: GitHub repository variables

Set these as **repository variables** (Settings → Secrets and variables → Actions →
Variables). They are identifiers, not secrets.

| Variable | Value |
|---|---|
| `GCP_WIF_PROVIDER` | `terraform output -raw wif_provider` |
| `GCP_INGEST_SA` | `terraform output -raw ingest_service_account_email` |
| `LAKE_BUCKET` | `terraform output -raw lake_bucket_name` |

## Verify

```bash
LAKE_URI=gs://<bucket> uv run python -m socialpulse.ingestion.run --sources youtube
gcloud storage ls gs://<bucket>/bronze/
```

## Validate without cloud access (what CI runs)

```bash
terraform fmt -check -recursive
terraform init -backend=false && terraform validate
```
