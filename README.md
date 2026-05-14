# etl-accounting-finance

ETL pipeline — **GCS Data Lake → BigQuery DWH · Accounting & Finance domain**

Reads Parquet from GCS Data Lake, transforms, and upserts into BigQuery
Covers FlowAccount (accounting system) data: quotation, invoice, billing notes, credit notes, tax invoice, contact, and product

**Stack:** Python · pandas · BigQuery Client · gcsfs · GCP Secret Manager · Prefect v3 · Docker · Jenkins

---

## TL;DR

| | |
|---|---|
| **Source** | GCS Data Lake — Parquet from FlowAccount API (`flowaccount/api/{table}/`) |
| **Sink** | BigQuery schema `fac` — 14 flows → fact tables |
| **Pattern** | Per-flow function — each flow file is a self-contained unit |
| **Load mode** | Upsert by PK (default) or append |
| **Auth** | GCP Secret Manager — no credentials hardcoded in the repo |

> **Context:** this repo uses a per-flow pattern (unlike [`etl-pms-customer`](../etl-pms-customer)
> which uses FlowConfig + factory) because each flow has complex, unique transform logic
> with no shared pattern. See [Design Decisions](#design-decisions)

---

## Architecture Overview

```
GCS Data Lake
  gs://{bucket}/gcp-storage-parquet/flowaccount/api/{table}/
      calendar_year=YYYY/month_no=M/day_of_month=D/
  │
  │  gcsfs + pandas · read_parquet()
  ▼
[Extract]
  extract_lake()       — reads Parquet incrementally or as a full scan
  extract_dwh_famisc() — queries BigQuery to pull misc/reference data
  │
  ▼
[Transform]
  transform() per flow — document-type-specific pandas transform logic
  output: pd.DataFrame ready for upsert
  │
  ▼
[Load]
  load_to_dwh() — upsert into BigQuery (MERGE by PK)
  target: your-gcp-project-id.fac.{dwh_table}
```

**Credentials flow:**
- `config/__init__.py` calls `_load_sa_credentials()` at import time (unlike etl-pms-customer)
- Secret Manager returns SA key JSON → separate credentials for GCS and BigQuery
- **Note:** this repo has no `PREFECT_DEPLOY_MODE` guard → credentials are materialized
  immediately on config import. See [Design Decisions #3](#3-no-prefect_deploy_mode-guard--known-limitationlimitation)

---

## Design Decisions

### 1. Per-flow function — why not use FlowConfig + factory like etl-pms-customer

etl-pms-customer works well with a factory because most flows share the same structure:
1 source → transform → upsert

etl-accounting-finance has characteristics that make the factory pattern unsuitable:

- **Multiple extract + load in one flow:** `fact_faproduct` loads 2 tables in a single flow
  (`fact_faproduct` + a misc table) in a single run
- **Cross-flow DWH query:** several flows need `extract_dwh_famisc()` to pull
  reference data from BQ tables produced by other flows — making source dependencies
  too complex to express in a `SourceConfig`
- **Distinct document types:** quotation, invoice, credit notes, billing notes
  each has bespoke transformation logic that shares no common pattern

**Decision:** per-flow function — each `flows/etl_flowaccount_dwh_{table}.py` is a
self-contained unit that is easy to read without understanding any abstraction layer

```python
# flows/etl_flowaccount_dwh_fact_faquotation.py — self-documenting
@flow(name="etl_flowaccount_dwh_fact_faquotation")
def etl_flowaccount_dwh_fact_faquotation():
    data_quotations = extract_lake(BUCKET_APPLICATION_API, 'quotations', BUCKET_APPLICATION, ...)
    data_famisc     = extract_dwh_famisc("'fact_faquotation','fact_facontact'")
    df_transformed  = transform([data_quotations, data_famisc])
    load_to_dwh(df_transformed, 'fact_faquotation', ['date_id', 'record_id'], p_schema='fac')
```

---

### 2. BQ schema = `fac` — separate from `los` (PMS domain)

PMS customer ETL loads into schema `los`; accounting loads into `fac`
This reflects the domain boundary in BigQuery so downstream BI queries can isolate each domain cleanly

---

### 3. No `PREFECT_DEPLOY_MODE` guard — known limitation

`config/__init__.py` in this repo calls `_load_sa_credentials()` directly at import time
unlike etl-pms-customer which has a guard:

```python
# etl-accounting-finance (no guard)
GCS_CREDENTIAL = _load_sa_credentials(GCP_SECRET_NAME, STORAGE_SCOPES)  # ← called immediately at import time
BQ_CREDENTIAL  = _load_sa_credentials(GCP_SECRET_NAME, BIGQUERY_SCOPES)

# etl-pms-customer (has guard)
if not DEPLOY_MODE:
    STORAGE_CREDENTIAL = get_sa_credentials(STORAGE_SCOPES)
    BIGQUERY_CREDENTIAL = get_sa_credentials(BIGQUERY_SCOPES)
else:
    STORAGE_CREDENTIAL = None  # safe for deploy step
    BIGQUERY_CREDENTIAL = None
```

As a result the deploy step requires real GCP credentials, meaning the CI/CD pipeline needs the SA key
mounted during the deploy stage as well — this is a known trade-off and can be refactored
following the etl-pms-customer pattern

---

### 4. `extract_dwh_famisc()` — cross-flow dependency

Several fact tables require reference data from `fac.fa_misc`, which is populated
by another flow that must run first:

```python
# flows/etl_flowaccount_dwh_fact_faquotation.py
data_famisc = extract_dwh_famisc("'fact_faquotation','fact_facontact'")
# pulls misc reference data for quotation and contact directly from BQ
```

Querying BQ instead of reading from GCS indicates this data has already been curated
(already ETL'd into BigQuery) rather than raw source data

**Schedule dependency** that must be maintained:
- `fact_facontact` and `fact_faproduct` must run before any flow that calls `extract_dwh_famisc()`

---

## Project Structure

```
etl-accounting-finance/
├── flows/
│   ├── __init__.py
│   ├── etl_flowaccount_dwh_fact_fabillingnotesinvoice.py
│   ├── etl_flowaccount_dwh_fact_fabillingnotesinvoiceitem.py
│   ├── etl_flowaccount_dwh_fact_facashinvoice.py
│   ├── etl_flowaccount_dwh_fact_facashinvoiceitem.py
│   ├── etl_flowaccount_dwh_fact_facontact.py
│   ├── etl_flowaccount_dwh_fact_facreditnotesinvoice.py
│   ├── etl_flowaccount_dwh_fact_facreditnotesinvoiceitem.py
│   ├── etl_flowaccount_dwh_fact_faproduct.py          # loads 2 tables in a single flow
│   ├── etl_flowaccount_dwh_fact_faquotation.py
│   ├── etl_flowaccount_dwh_fact_faquotationdocrefs.py
│   ├── etl_flowaccount_dwh_fact_faquotationitem.py
│   ├── etl_flowaccount_dwh_fact_fataxinvoice.py
│   ├── etl_flowaccount_dwh_fact_fataxinvoiceitem.py
│   └── etl_flowaccount_dwh_map_flowaccount_saleorder.py
│
├── tasks/
│   ├── tasks.py              # Prefect @task: extract_lake, extract_dwh_famisc, load_to_dwh
│   ├── main_components.py    # ETL core: GCS reader, BigQuery upsert
│   └── tasks_flowaccount_dwh_{table}.py   # per-table transform function (14 files)
│
├── config/
│   ├── __init__.py           # env dispatcher + Secret Manager
│   ├── production.py         # production constants
│   └── development.py        # development constants
│
├── config_flows/
│   └── __init__.py           # APPLICATION_NAME, cron schedules, job date params
│
├── scripts/
│   ├── build.sh              # Build Docker image
│   └── register.sh           # Register Prefect deployments
│
├── deploy.py                 # Registers all flows as Prefect deployments
├── run_local.py              # CLI: run a flow locally
├── prefect.yaml              # Prefect deployment definitions
├── pom.xml                   # Maven descriptor for SonarQube
├── Dockerfile
└── requirements.txt
```

---

## Registered Flows (14 flows)

| Flow | BQ Table | Schema | PK | Notes |
|---|---|---|---|---|
| `etl_flowaccount_dwh_fact_fabillingnotesinvoice` | `fact_fabillingnotesinvoice` | `fac` | date_id, record_id | |
| `etl_flowaccount_dwh_fact_fabillingnotesinvoiceitem` | `fact_fabillingnotesinvoiceitem` | `fac` | date_id, record_id | |
| `etl_flowaccount_dwh_fact_facashinvoice` | `fact_facashinvoice` | `fac` | date_id, record_id | |
| `etl_flowaccount_dwh_fact_facashinvoiceitem` | `fact_facashinvoiceitem` | `fac` | date_id, record_id | |
| `etl_flowaccount_dwh_fact_facontact` | `fact_facontact` | `fac` | date_id, contacts_id | must run first |
| `etl_flowaccount_dwh_fact_facreditnotesinvoice` | `fact_facreditnotesinvoice` | `fac` | date_id, record_id | |
| `etl_flowaccount_dwh_fact_facreditnotesinvoiceitem` | `fact_facreditnotesinvoiceitem` | `fac` | date_id, record_id | |
| `etl_flowaccount_dwh_fact_faproduct` | `fact_faproduct` + misc | `los`/`fac` | date_id, product_id | load 2 tables |
| `etl_flowaccount_dwh_fact_faquotation` | `fact_faquotation` | `fac` | date_id, record_id | uses famisc |
| `etl_flowaccount_dwh_fact_faquotationdocrefs` | `fact_faquotationdocrefs` | `fac` | date_id, record_id | |
| `etl_flowaccount_dwh_fact_faquotationitem` | `fact_faquotationitem` | `fac` | date_id, record_id | |
| `etl_flowaccount_dwh_fact_fataxinvoice` | `fact_fataxinvoice` | `fac` | date_id, record_id | uses famisc |
| `etl_flowaccount_dwh_fact_fataxinvoiceitem` | `fact_fataxinvoiceitem` | `fac` | date_id, record_id | |
| `etl_flowaccount_dwh_map_flowaccount_saleorder` | `map_flowaccount_saleorder` | `fac` | date_id, record_id | mapping table |

---

## Configuration

### Environment Variables

| Variable | Default | Description |
|---|---|---|
| `CI_COMMIT_BRANCH` | *(unset)* | `main` → production config |
| `IMAGE_TAG` | *(unset)* | Docker image tag |
| `PREFECT_WORK_POOL` | `kubernetes-pool` | Prefect work pool |
| `JOB_YEAR` / `JOB_MONTH` / `JOB_DAY` | `None` | Run date |
| `JOB_FULL_DATA` | `1` | default = full scan (unlike etl-pms-customer where default = incremental) |

### GCP Secret Manager Keys

| Secret key | Used for |
|---|---|
| `your-secret-sa-key` | GCS + BigQuery credentials (service account JSON) |

### Scheduling

```
daily: "0 19 * * *"        → 02:00 ICT
weekly: "20 19 * * 0"       → 02:20 ICT every Sunday (flows requiring weekly refresh)
active: branch main only
```

---

## Local Development

```bash
pip install -r requirements.txt
cp .env.example .env

export CI_COMMIT_BRANCH=develop

# run a single flow
python run_local.py --flow etl_flowaccount_dwh_fact_faquotation

# or run the flow file directly
python flows/etl_flowaccount_dwh_fact_faquotation.py
```

---

## Adding a New Flow

1. Create a transform function in `tasks/tasks_flowaccount_dwh_{table}.py`
2. Create a flow file at `flows/etl_flowaccount_dwh_{table}.py`
   ```python
   @flow(name="etl_flowaccount_dwh_{table}")
   def etl_flowaccount_dwh_{table}():
       data = extract_lake(BUCKET_APPLICATION_API, '{source_table}', BUCKET_APPLICATION, ...)
       df   = transform([data])
       load_to_dwh(df, '{bq_table}', ['date_id', ...], p_schema='fac')
   ```
3. Add the import to `deploy.py` and append to `FLOW_OBJECTS`
4. Add a deployment block to `prefect.yaml`
5. Update this README