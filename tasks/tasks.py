import sys
import pandas as pd
from prefect import task, get_run_logger
from datetime import datetime

sys.path.append("./")
from tasks.main_components import (
    ExtractSourceData,
    LoadSourceData,
    PROJECT,
)
from config import BUCKET_APPLICATION


# ── Extract ────────────────────────────────────────────────────────────────

@task(name="extract_lake")
def extract_lake(
    p_source_type: str,
    p_tablename: str,
    p_bucket_app: str = BUCKET_APPLICATION,
    p_year: str = "None",
    p_month: str = "None",
    p_day: str = "None",
    p_full_data: str = "0",
) -> pd.DataFrame:
    logger = get_run_logger()
    try:
        src = ExtractSourceData()
        df = src.fn_Get_Source_Lake(
            p_source_type, p_tablename, p_bucket_app,
            p_year, p_month, p_day, p_full_data
        )
        logger.info(f"extract_lake: {p_tablename}")
        if not df.empty:
            logger.info(f"Rows: {len(df)}, Columns: {df.shape[1]}")
            logger.info(pd.concat([df.iloc[:1], df.tail(1)]))
    except Exception as e:
        logger.error(f"ERROR: {e}")
        raise
    return df


@task(name="extract_dwh")
def extract_dwh(p_query: str = "") -> pd.DataFrame:
    logger = get_run_logger()
    try:
        src = ExtractSourceData()
        df = src.fn_Get_DWH(p_query)
        logger.info("extract_dwh")
        if not df.empty:
            logger.info(f"Rows: {len(df)}, Columns: {df.shape[1]}")
            logger.info(pd.concat([df.iloc[:1], df.tail(1)]))
    except Exception as e:
        logger.error(f"ERROR: {e}")
        raise
    return df


@task(name="extract_dwh_famisc")
def extract_dwh_famisc(p_table_misc: str, p_schema: str = "fac") -> pd.DataFrame:
    logger = get_run_logger()
    try:
        query = f"""
            SELECT table_name, val_id, field_name, val_code, val_name_thai, val_name_eng
            FROM (
                SELECT table_name, val_id, field_name, val_code, val_name_thai, val_name_eng,
                    ROW_NUMBER() OVER(
                        PARTITION BY TABLE_NAME, FIELD_NAME, VAL_ID
                        ORDER BY DATE_ID DESC
                    ) AS ROWNUM
                FROM {PROJECT}.{p_schema}.dim_famisc AS DF
                WHERE DF.TABLE_NAME IN ({p_table_misc})
            ) AS T
            WHERE T.ROWNUM = 1
        """
        src = ExtractSourceData()
        df = src.fn_Get_DWH(query)
        if not df.empty:
            logger.info(f"extract_dwh_famisc - Rows: {len(df)}, Columns: {df.shape[1]}")
            logger.info(pd.concat([df.iloc[:1], df.tail(1)]))
    except Exception as e:
        logger.error(f"ERROR: {e}")
        raise
    return df


@task(name="extract_dwh_faproduct_fix")
def extract_dwh_faproduct_fix() -> pd.DataFrame:
    logger = get_run_logger()
    query = f"""
        SELECT * FROM (
            SELECT product_id, product_cd, product_nm_th, product_nm_en,
                   type_id, type_cd, type_nm_th, type_nm_en,
                   sell_vattype_id, sell_vattype_cd, sell_vattype_nm_th, sell_vattype_nm_en
            FROM (
                SELECT PRODUCT_ID, PRODUCT_CD, PRODUCT_NM_TH, PRODUCT_NM_EN,
                       TYPE_ID, TYPE_CD, TYPE_NM_TH, TYPE_NM_EN,
                       SELL_VATTYPE_ID, SELL_VATTYPE_CD, SELL_VATTYPE_NM_TH, SELL_VATTYPE_NM_EN,
                       ROW_NUMBER() OVER(PARTITION BY PRODUCT_CD, PRODUCT_NM_TH ORDER BY DATE_ID DESC) AS ROWNUM
                FROM {PROJECT}.fac.fact_faproduct
                WHERE PRODUCT_CD != ''
            ) AS T
            WHERE T.ROWNUM = 1
            UNION ALL
            SELECT PRODUCT_ID, PRODUCT_CD, TR_PRODUCT_NM_TH AS PRODUCT_NM_TH, PRODUCT_NM_EN,
                   TYPE_ID, TYPE_CD, TYPE_NM_TH, TYPE_NM_EN,
                   SELL_VATTYPE_ID, SELL_VATTYPE_CD, SELL_VATTYPE_NM_TH, SELL_VATTYPE_NM_EN
            FROM {PROJECT}.los.map_fact_faproduct AS MFF
        )
    """
    try:
        src = ExtractSourceData()
        df = src.fn_Get_DWH(query)
        if not df.empty:
            logger.info(f"extract_dwh_faproduct_fix - Rows: {len(df)}, Columns: {df.shape[1]}")
            logger.info(pd.concat([df.iloc[:1], df.tail(1)]))
    except Exception as e:
        logger.error(f"ERROR: {e}")
        raise
    return df


@task(name="extract_dwh_fabillingnotesinvoice")
def extract_dwh_fabillingnotesinvoice() -> pd.DataFrame:
    logger = get_run_logger()
    query = f"""
        SELECT * FROM (
            SELECT *, ROW_NUMBER() OVER(PARTITION BY record_id ORDER BY date_id DESC) AS ROWNUM
            FROM {PROJECT}.fac.fact_fabillingnotesinvoice
        ) T WHERE T.ROWNUM = 1
    """
    try:
        src = ExtractSourceData()
        df = src.fn_Get_DWH(query)
        if not df.empty:
            logger.info(f"extract_dwh_fabillingnotesinvoice - Rows: {len(df)}, Columns: {df.shape[1]}")
            logger.info(pd.concat([df.iloc[:1], df.tail(1)]))
    except Exception as e:
        logger.error(f"ERROR: {e}")
        raise
    return df


@task(name="extract_dwh_fabillingnotesinvoice_item")
def extract_dwh_fabillingnotesinvoice_item() -> pd.DataFrame:
    logger = get_run_logger()
    query = f"""
        SELECT * FROM (
            SELECT *, ROW_NUMBER() OVER(PARTITION BY record_id, item_id ORDER BY date_id DESC) AS ROWNUM
            FROM {PROJECT}.fac.fact_fabillingnotesinvoiceitem
        ) T WHERE T.ROWNUM = 1
    """
    try:
        src = ExtractSourceData()
        df = src.fn_Get_DWH(query)
        if not df.empty:
            logger.info(f"extract_dwh_fabillingnotesinvoice_item - Rows: {len(df)}, Columns: {df.shape[1]}")
            logger.info(pd.concat([df.iloc[:1], df.tail(1)]))
    except Exception as e:
        logger.error(f"ERROR: {e}")
        raise
    return df


@task(name="extract_dwh_facashinvoice")
def extract_dwh_facashinvoice() -> pd.DataFrame:
    logger = get_run_logger()
    query = f"""
        SELECT * FROM (
            SELECT *, ROW_NUMBER() OVER(PARTITION BY record_id ORDER BY date_id DESC) AS ROWNUM
            FROM {PROJECT}.fac.fact_facashinvoice
        ) T WHERE T.ROWNUM = 1
    """
    try:
        src = ExtractSourceData()
        df = src.fn_Get_DWH(query)
        if not df.empty:
            logger.info(f"extract_dwh_facashinvoice - Rows: {len(df)}, Columns: {df.shape[1]}")
            logger.info(pd.concat([df.iloc[:1], df.tail(1)]))
    except Exception as e:
        logger.error(f"ERROR: {e}")
        raise
    return df


@task(name="extract_dwh_facashinvoice_item")
def extract_dwh_facashinvoice_item() -> pd.DataFrame:
    logger = get_run_logger()
    query = f"""
        SELECT * FROM (
            SELECT *, ROW_NUMBER() OVER(PARTITION BY record_id, item_id ORDER BY date_id DESC) AS ROWNUM
            FROM {PROJECT}.fac.fact_facashinvoiceitem
        ) T WHERE T.ROWNUM = 1
    """
    try:
        src = ExtractSourceData()
        df = src.fn_Get_DWH(query)
        if not df.empty:
            logger.info(f"extract_dwh_facashinvoice_item - Rows: {len(df)}, Columns: {df.shape[1]}")
            logger.info(pd.concat([df.iloc[:1], df.tail(1)]))
    except Exception as e:
        logger.error(f"ERROR: {e}")
        raise
    return df


@task(name="extract_dwh_transaction")
def extract_dwh_transaction() -> pd.DataFrame:
    logger = get_run_logger()
    query = f"""
        SELECT 'IPROP-BILLING' AS tr_source, * FROM (
            SELECT tranh_id,
                   total_amt AS tr_total_amt,
                   IFNULL(dscnt_amt, 0) AS tr_dscnt_amt,
                   order_no AS tr_order_no,
                   dp.product_id AS tr_product_id,
                   dp.product_cd AS tr_product_cd,
                   dp.product_name_th AS tr_product_name_th,
                   dp.product_cd AS tr_product_cd_o,
                   ROW_NUMBER() OVER(PARTITION BY ft.tran_type, ft.tran_id ORDER BY ft.date_id DESC) AS tr_ROWNUM
            FROM {PROJECT}.los.fact_transaction ft
            INNER JOIN (
                SELECT * FROM (
                    SELECT product_id, product_cd, product_name_th,
                           ROW_NUMBER() OVER(PARTITION BY product_id ORDER BY date_id DESC) AS ROWNUM
                    FROM {PROJECT}.los.dim_product
                ) t WHERE t.ROWNUM = 1
            ) dp ON ft.product_id = dp.product_id
            WHERE ft.project_id = 'YOUR_PROJECT_ID_FILTER'  -- [SCRUBBED] replace with your project ID filter value
        ) T WHERE T.tr_ROWNUM = 1
    """
    try:
        src = ExtractSourceData()
        df = src.fn_Get_DWH(query)
        if not df.empty:
            logger.info(f"extract_dwh_transaction - Rows: {len(df)}, Columns: {df.shape[1]}")
            logger.info(pd.concat([df.iloc[:1], df.tail(1)]))
    except Exception as e:
        logger.error(f"ERROR: {e}")
        raise
    return df


@task(name="extract_dwh_so")
def extract_dwh_so() -> pd.DataFrame:
    logger = get_run_logger()
    query = f"""
        SELECT 'B2B-SALEORDER' AS tr_source, * FROM (
            SELECT ref_hubspot_id, ref_cus_id, ref_sale_id, ref_supervisor_id,
                   IFNULL(item_total_amt, 0) AS tr_total_amt,
                   IFNULL(item_dscnt_amt, 0) AS tr_dscnt_amt,
                   order_cd AS tr_order_no,
                   ref_product_id AS tr_product_id,
                   product_cd AS tr_product_cd,
                   product_nm_th AS tr_product_name_th,
                   product_cd AS tr_product_cd_o,
                   ROW_NUMBER() OVER(PARTITION BY order_cd, product_cd ORDER BY date_id DESC) AS tr_ROWNUM
            FROM {PROJECT}.cso.fact_soorder
        ) T WHERE T.tr_ROWNUM = 1
    """
    try:
        src = ExtractSourceData()
        df = src.fn_Get_DWH(query)
        if not df.empty:
            logger.info(f"extract_dwh_so - Rows: {len(df)}, Columns: {df.shape[1]}")
            logger.info(pd.concat([df.iloc[:1], df.tail(1)]))
    except Exception as e:
        logger.error(f"ERROR: {e}")
        raise
    return df


@task(name="extract_dwh_revenue")
def extract_dwh_revenue() -> pd.DataFrame:
    logger = get_run_logger()
    query = f"""
        SELECT 'IPROP-INV' AS tr_source, * FROM (
            SELECT ft.tranh_id AS ref_docid,
                   ft.total_amt AS tr_total_amt,
                   IFNULL(ft.dscnt_amt, 0) AS tr_dscnt_amt,
                   ft.order_no AS tr_order_no,
                   dp.product_id AS tr_product_id,
                   dp.product_cd AS tr_product_cd,
                   dp.product_name_th AS tr_product_name_th,
                   dp.product_cd AS tr_product_cd_o,
                   ft.dcb_code,
                   ROW_NUMBER() OVER(PARTITION BY ft.tranh_id ORDER BY ft.date_id DESC) AS tr_ROWNUM
            FROM (
                SELECT tranh_id, order_no, dcb_code, product_id, date_id,
                       SUM(total_amt) AS total_amt, SUM(dscnt_amt) AS dscnt_amt
                FROM (
                    SELECT *, ROW_NUMBER() OVER(PARTITION BY inv_id ORDER BY date_id DESC) AS rownum
                    FROM {PROJECT}.los.fact_revenue
                    WHERE project_id = 'YOUR_PROJECT_ID_FILTER'  -- [SCRUBBED] replace with your project ID filter value
                ) AS t
                WHERE t.rownum = 1
                GROUP BY tranh_id, order_no, dcb_code, product_id, date_id
                ORDER BY order_no
            ) ft
            INNER JOIN (
                SELECT product_id, product_cd, product_name_th
                FROM (
                    SELECT *, ROW_NUMBER() OVER(PARTITION BY product_id ORDER BY date_id DESC) AS rownum
                    FROM {PROJECT}.los.dim_product
                ) AS t
                WHERE t.rownum = 1
            ) dp ON ft.product_id = dp.product_id
        ) T WHERE T.tr_ROWNUM = 1
    """
    try:
        src = ExtractSourceData()
        df = src.fn_Get_DWH(query)
        if not df.empty:
            logger.info(f"extract_dwh_revenue - Rows: {len(df)}, Columns: {df.shape[1]}")
            logger.info(pd.concat([df.iloc[:1], df.tail(1)]))
    except Exception as e:
        logger.error(f"ERROR: {e}")
        raise
    return df


# ── Load ───────────────────────────────────────────────────────────────────

@task(name="load_to_dwh")
def load_to_dwh(
    p_dataframe: pd.DataFrame,
    p_table: str,
    p_primary_key: list,
    p_schema: str = "fac",
) -> str:
    logger = get_run_logger()
    try:
        logger.info(f"Load data: {p_table}")
        loaded = LoadSourceData()
        loaded.fn_Load_To_DWH(p_dataframe, p_table, p_primary_key, p_schema)
        return f"Loaded {len(p_dataframe)} rows into {p_schema}.{p_table}"
    except Exception as e:
        logger.error(f"ERROR: {e}")
        raise
