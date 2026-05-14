import sys
sys.path.append('./')

from prefect import flow
from config_flows import (
    APPLICATION_NAME, BUCKET_APPLICATION_API,
    JOB_YEAR, JOB_MONTH, JOB_DAY, JOB_FULL_DATA,
    PREFECT_SCHEDULER_INGEST, PREFECT_WORK_POOL,
)
from config import BUCKET_APPLICATION
from tasks.tasks import (load_to_dwh,
    extract_dwh_famisc,
    extract_lake)
from tasks.tasks_flowaccount_dwh_fact_facashinvoice import (transform)


@flow(name="etl_flowaccount_dwh_fact_facashinvoice")
def etl_flowaccount_dwh_fact_facashinvoice():
    v_dwh_table_name = 'fact_facashinvoice'
    v_pk_list = ['date_id', 'record_id']

    data_product = extract_lake(BUCKET_APPLICATION_API, 'cash-invoices', BUCKET_APPLICATION,
                                p_year=JOB_YEAR, p_month=JOB_MONTH, p_day=JOB_DAY, p_full_data=JOB_FULL_DATA)
    data_famisc = extract_dwh_famisc("'fact_facashinvoice','fact_facontact'")
    df_transformed = transform([data_product, data_famisc])
    load_to_dwh(df_transformed, v_dwh_table_name, v_pk_list, p_schema='fac')


if __name__ == "__main__":
    etl_flowaccount_dwh_fact_facashinvoice()
