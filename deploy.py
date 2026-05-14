"""
deploy.py — Prefect v3 deployment registration for etl-flowaccount.

Run inside the built Docker container:
    python deploy.py

Requires:
    PREFECT_API_URL   pointing at self-hosted Prefect Server
    CI_COMMIT_BRANCH  (main → schedules active; develop → paused)
    IMAGE_TAG         full GAR image path with tag
"""

import os
import sys
import asyncio

sys.path.append("./")

from config_flows import (
    APPLICATION_NAME,
    APP_ENV,
    IMAGE_TAG,
    PREFECT_WORK_POOL,
    PREFECT_SCHEDULER_INGEST,
    PREFECT_SCHEDULER_2019_SUNDAY,
)

# ── Import all flows ───────────────────────────────────────────────────────
from flows.etl_flowaccount_dwh_fact_fabillingnotesinvoice import etl_flowaccount_dwh_fact_fabillingnotesinvoice
from flows.etl_flowaccount_dwh_fact_fabillingnotesinvoiceitem import etl_flowaccount_dwh_fact_fabillingnotesinvoiceitem
from flows.etl_flowaccount_dwh_fact_facashinvoice import etl_flowaccount_dwh_fact_facashinvoice
from flows.etl_flowaccount_dwh_fact_facashinvoiceitem import etl_flowaccount_dwh_fact_facashinvoiceitem
from flows.etl_flowaccount_dwh_fact_facontact import etl_flowaccount_dwh_fact_facontact
from flows.etl_flowaccount_dwh_fact_facreditnotesinvoice import etl_flowaccount_dwh_fact_facreditnotesinvoice
from flows.etl_flowaccount_dwh_fact_facreditnotesinvoiceitem import etl_flowaccount_dwh_fact_facreditnotesinvoiceitem
from flows.etl_flowaccount_dwh_fact_faproduct import etl_flowaccount_dwh_fact_faproduct
from flows.etl_flowaccount_dwh_fact_faquotation import etl_flowaccount_dwh_fact_faquotation
from flows.etl_flowaccount_dwh_fact_faquotationdocrefs import etl_flowaccount_dwh_fact_faquotationdocrefs
from flows.etl_flowaccount_dwh_fact_faquotationitem import etl_flowaccount_dwh_fact_faquotationitem
from flows.etl_flowaccount_dwh_fact_fataxinvoice import etl_flowaccount_dwh_fact_fataxinvoice
from flows.etl_flowaccount_dwh_fact_fataxinvoiceitem import etl_flowaccount_dwh_fact_fataxinvoiceitem
from flows.etl_flowaccount_dwh_map_flowaccount_saleorder import etl_flowaccount_dwh_map_flowaccount_saleorder

# schedule active only on main branch
is_active = APP_ENV == "main"

# ── Deployment specs ───────────────────────────────────────────────────────
# (flow_fn, schedule_cron_or_None)
DEPLOYMENTS = [
    (etl_flowaccount_dwh_fact_fabillingnotesinvoice,     PREFECT_SCHEDULER_INGEST),
    (etl_flowaccount_dwh_fact_fabillingnotesinvoiceitem, PREFECT_SCHEDULER_INGEST),
    (etl_flowaccount_dwh_fact_facashinvoice,             PREFECT_SCHEDULER_INGEST),
    (etl_flowaccount_dwh_fact_facashinvoiceitem,         PREFECT_SCHEDULER_INGEST),
    (etl_flowaccount_dwh_fact_facontact,                 PREFECT_SCHEDULER_INGEST),
    (etl_flowaccount_dwh_fact_facreditnotesinvoice,      PREFECT_SCHEDULER_INGEST),
    (etl_flowaccount_dwh_fact_facreditnotesinvoiceitem,  PREFECT_SCHEDULER_INGEST),
    (etl_flowaccount_dwh_fact_faproduct,                 PREFECT_SCHEDULER_INGEST),
    (etl_flowaccount_dwh_fact_faquotation,               PREFECT_SCHEDULER_INGEST),
    (etl_flowaccount_dwh_fact_faquotationdocrefs,        PREFECT_SCHEDULER_INGEST),
    (etl_flowaccount_dwh_fact_faquotationitem,           PREFECT_SCHEDULER_INGEST),
    (etl_flowaccount_dwh_fact_fataxinvoice,              PREFECT_SCHEDULER_INGEST),
    (etl_flowaccount_dwh_fact_fataxinvoiceitem,          PREFECT_SCHEDULER_INGEST),
    (etl_flowaccount_dwh_map_flowaccount_saleorder,      PREFECT_SCHEDULER_2019_SUNDAY),
]

ENV_VARS = {
    "CI_COMMIT_BRANCH": APP_ENV or "",
    "JOB_YEAR": os.getenv("JOB_YEAR", "None"),
    "JOB_MONTH": os.getenv("JOB_MONTH", "None"),
    "JOB_DAY": os.getenv("JOB_DAY", "None"),
    "JOB_FULL_DATA": os.getenv("JOB_FULL_DATA", "1"),
}


async def deploy_all():
    for flow_fn, cron in DEPLOYMENTS:
        name = flow_fn.__name__

        kwargs = dict(
            name=name,
            work_pool_name=PREFECT_WORK_POOL,
            image=IMAGE_TAG,
            build=False,
            push=False,
            job_variables={"env": ENV_VARS},
            tags=[APPLICATION_NAME, APP_ENV or "develop"],
        )

        if cron and is_active:
            kwargs["cron"] = cron
            kwargs["paused"] = False
        else:
            kwargs["paused"] = True

        print(f"Deploying: {name}  cron={cron}  active={is_active and bool(cron)}")
        await flow_fn.deploy(**kwargs)
        print(f"  ✓ {name}")


if __name__ == "__main__":
    asyncio.run(deploy_all())
