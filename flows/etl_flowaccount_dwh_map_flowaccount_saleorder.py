import sys
sys.path.append('./')

from prefect import flow
from config_flows import (
    APPLICATION_NAME, BUCKET_APPLICATION_API,
    JOB_YEAR, JOB_MONTH, JOB_DAY, JOB_FULL_DATA,
    PREFECT_SCHEDULER_2019_SUNDAY, PREFECT_WORK_POOL,
)
from config import BUCKET_APPLICATION
from tasks.tasks import (load_to_dwh,
    extract_dwh_fabillingnotesinvoice,
    extract_dwh_fabillingnotesinvoice_item,
    extract_dwh_transaction,
    extract_dwh_so,
    extract_dwh_facashinvoice,
    extract_dwh_facashinvoice_item,
    extract_dwh_revenue)
from tasks.tasks_flowaccount_dwh_map_flowaccount_saleorder import (transform_bl, transform_ca)


@flow(name="etl_flowaccount_dwh_map_flowaccount_saleorder")
def etl_flowaccount_dwh_map_flowaccount_saleorder():
    v_dwh_table_name = 'map_flowaccount_saleorder'
    v_pk_list = ['date_id', 'acct_record_id', 'acct_item_id']

    # ── BL branch ──
    data_fact_BL = extract_dwh_fabillingnotesinvoice()
    data_fact_BLITEM = extract_dwh_fabillingnotesinvoice_item()
    data_fact_TRANSACTION = extract_dwh_transaction()
    data_fact_SO = extract_dwh_so()
    df_transformed_BL = transform_bl([data_fact_BL, data_fact_BLITEM, data_fact_TRANSACTION, data_fact_SO])
    load_to_dwh(df_transformed_BL, v_dwh_table_name, v_pk_list)

    # ── CA branch ──
    data_fact_CA = extract_dwh_facashinvoice()
    data_fact_CAITEM = extract_dwh_facashinvoice_item()
    data_fact_REVENUE = extract_dwh_revenue()
    df_transformed_CA = transform_ca([data_fact_CA, data_fact_CAITEM, data_fact_REVENUE])
    load_to_dwh(df_transformed_CA, v_dwh_table_name, v_pk_list)


if __name__ == "__main__":
    etl_flowaccount_dwh_map_flowaccount_saleorder()
