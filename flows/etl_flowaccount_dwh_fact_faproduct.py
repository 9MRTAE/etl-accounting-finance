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
    extract_dwh_faproduct_fix,
    extract_lake)
from tasks.tasks_flowaccount_dwh_fact_faproduct import (transform)


@flow(name="etl_flowaccount_dwh_fact_faproduct")
def etl_flowaccount_dwh_fact_faproduct():
    v_dwh_table_name = 'fact_faproduct'
    v_pk_list = ['date_id', 'product_id']

    v_dwh_table_misc_name = 'dim_famisc'
    v_pk_misc_list = ['val_id', 'table_name', 'field_name']

    data_product = extract_lake(BUCKET_APPLICATION_API, 'products', BUCKET_APPLICATION,
                                p_year=JOB_YEAR, p_month=JOB_MONTH, p_day=JOB_DAY, p_full_data=JOB_FULL_DATA)
    data_famisc = extract_dwh_famisc("'fact_faproduct'")
    data_dim_product = extract_dwh_faproduct_fix()
    df_transformed = transform([data_product, data_famisc, data_dim_product])
    load_to_dwh(df_transformed[0], v_dwh_table_name, v_pk_list)
    load_to_dwh(df_transformed[1], v_dwh_table_misc_name, v_pk_misc_list, p_schema='fac')


if __name__ == "__main__":
    etl_flowaccount_dwh_fact_faproduct()
