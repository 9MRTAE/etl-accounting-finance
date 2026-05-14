import os

APP_ENV = os.getenv("CI_COMMIT_BRANCH")
IMAGE_TAG = os.getenv("IMAGE_TAG")

APPLICATION_NAME = "etl_accounting_finance"
BUCKET_APPLICATION_API = "api"

JOB_YEAR = os.getenv("JOB_YEAR", "None")
JOB_MONTH = os.getenv("JOB_MONTH", "None")
JOB_DAY = os.getenv("JOB_DAY", "None")
JOB_FULL_DATA = os.getenv("JOB_FULL_DATA", "1")

# ── Prefect v3 schedules (cron strings, not Schedule objects) ──────────────
if APP_ENV == "main":
    PREFECT_SCHEDULER_INGEST = "0 19 * * *"       # daily 19:00
    PREFECT_SCHEDULER_2019_SUNDAY = "20 19 * * 0"  # weekly Sunday 19:20
else:
    PREFECT_SCHEDULER_INGEST = None
    PREFECT_SCHEDULER_2019_SUNDAY = None

# ── Kubernetes work-pool name (v3 replaces run_config) ────────────────────
PREFECT_WORK_POOL = "kubernetes-pool"
