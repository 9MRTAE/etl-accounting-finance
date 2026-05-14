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
    extract_dwh_faproduct_fix,
    extract_lake)
from tasks.tasks_flowaccount_dwh_fact_facashinvoiceitem import (transform)


@flow(name="etl_flowaccount_dwh_fact_facashinvoiceitem")
def etl_flowaccount_dwh_fact_facashinvoiceitem():
    v_dwh_table_name = 'fact_facashinvoiceitem'
    v_pk_list = ['date_id', 'record_id']

    data_cash_invoices_items = extract_lake(BUCKET_APPLICATION_API, 'cash-invoices-items', BUCKET_APPLICATION,
                                             p_year=JOB_YEAR, p_month=JOB_MONTH, p_day=JOB_DAY, p_full_data=JOB_FULL_DATA)
    data_dim_product = extract_dwh_faproduct_fix()
    df_transformed = transform([data_cash_invoices_items, data_dim_product])
    load_to_dwh(df_transformed, v_dwh_table_name, v_pk_list, p_schema='fac')


if __name__ == "__main__":
    etl_flowaccount_dwh_fact_facashinvoiceitem()
