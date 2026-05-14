PROJECT = "your-gcp-project-id"            # [SCRUBBED] replace with your GCP project ID

GCP_SECRET_NAME = "your-secret-sa-key"    # [SCRUBBED] replace with your Secret Manager key name for service account JSON

STORAGE_SCOPES = ["https://www.googleapis.com/auth/devstorage.full_control"]
BIGQUERY_SCOPES = [
    "https://www.googleapis.com/auth/bigquery",
    "https://www.googleapis.com/auth/bigquery.insertdata",
]

BUCKET_LAKE = "your-datalake-bucket"       # [SCRUBBED] replace with your GCS data lake bucket name
BUCKET_PARQUET = "gcp-storage-parquet"
BUCKET_APPLICATION = "flowaccount"
