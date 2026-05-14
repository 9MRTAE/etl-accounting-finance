import os
import json
import gcsfs
from google.oauth2 import service_account
from google.cloud import secretmanager

APP_ENV = os.getenv("CI_COMMIT_BRANCH")

if APP_ENV == "main":
    from .production import *
else:
    from .development import *


def _load_sa_credentials(secret_name: str, scopes: list):
    """Fetch SA JSON from GCP Secret Manager and return Credentials."""
    client = secretmanager.SecretManagerServiceClient()
    secret_path = f"projects/{PROJECT}/secrets/{secret_name}/versions/latest"
    response = client.access_secret_version(request={"name": secret_path})
    sa_info = json.loads(response.payload.data.decode("utf-8"))
    return service_account.Credentials.from_service_account_info(sa_info, scopes=scopes)


# ── Credentials from Secret Manager ───────────────────────────────────────
GCS_CREDENTIAL = _load_sa_credentials(GCP_SECRET_NAME, STORAGE_SCOPES)
BQ_CREDENTIAL  = _load_sa_credentials(GCP_SECRET_NAME, BIGQUERY_SCOPES)

# ── GCS filesystem ─────────────────────────────────────────────────────────
GCSFS = gcsfs.GCSFileSystem(project=PROJECT, token=GCS_CREDENTIAL)
