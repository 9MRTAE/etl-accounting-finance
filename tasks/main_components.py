import pandas as pd
import numpy as np
import pyarrow.parquet as pq
import pandas_gbq
import sys
from config import *
from datetime import timedelta, datetime
from prefect import get_run_logger

sys.path.append("./")


class ConnectorDB:
    def __init__(self):
        pass

    def fn_ConnectDWH(self):
        from google.cloud import bigquery
        from config import BQ_CREDENTIAL

        client = bigquery.Client(project=PROJECT, credentials=BQ_CREDENTIAL)
        return client


class ExtractSourceData:
    def __init__(self):
        self.connectdb = ConnectorDB()

    def fn_Get_DWH(self, p_query="", p_schema="fac"):
        logger = get_run_logger()
        client = self.connectdb.fn_ConnectDWH()
        df = client.query(p_query).to_arrow().to_pandas()
        return df

    def fn_Get_Source_Lake(
        self,
        p_source_type,
        p_tablename="None",
        p_bucket_app=None,
        p_year="None",
        p_month="None",
        p_day="None",
        p_full_data=0,
    ):
        logger = get_run_logger()

        if p_bucket_app is None:
            from config import BUCKET_APPLICATION
            p_bucket_app = BUCKET_APPLICATION

        v_Today = datetime.today()
        v_Yesterday = v_Today + timedelta(hours=7, days=-1)

        v_Year_Predicate = v_Yesterday.strftime("%Y") if p_year == "None" else p_year
        v_Month_Predicate = (
            v_Yesterday.strftime("%m").lstrip("0") if p_year == "None" else p_month
        )
        v_Day_Predicate = (
            v_Yesterday.strftime("%d").lstrip("0") if p_year == "None" else p_day
        )

        v_predicate = ""
        p_full_data = int(p_full_data)

        logger.info(f"today={v_Today} yesterday={v_Yesterday}")

        if p_year != "None" and p_month != "None" and p_day != "None":
            v_predicate = (
                f"/calendar_year={v_Year_Predicate}"
                f"/month_no={v_Month_Predicate}"
                f"/day_of_month={v_Day_Predicate}"
            )
        elif p_year != "None" and p_month != "None":
            v_predicate = (
                f"/calendar_year={v_Year_Predicate}/month_no={v_Month_Predicate}"
            )
        elif p_year != "None":
            v_predicate = f"/calendar_year={v_Year_Predicate}"
        else:
            if p_full_data == 0:
                v_predicate = (
                    f"/calendar_year={v_Year_Predicate}"
                    f"/month_no={v_Month_Predicate}"
                    f"/day_of_month={v_Day_Predicate}"
                )

        # ── GCS path — identical to v1 output (hard constraint) ──────────
        v_path = (
            f"{BUCKET_LAKE}/{BUCKET_PARQUET}/{p_bucket_app}"
            f"/{p_source_type}/{p_tablename}{v_predicate}"
        )
        logger.info(f"ETL path: {v_path}")

        df = pd.DataFrame()
        try:
            df = pq.read_table(
                source=v_path, partitioning="hive", filesystem=GCSFS
            ).to_pandas()

            # inject partition columns
            if p_year != "None" and p_month != "None" and p_day != "None":
                df["calendar_year"] = v_Year_Predicate
                df["month_no"] = v_Month_Predicate
                df["day_of_month"] = p_day
            elif p_year != "None" and p_month != "None":
                df["calendar_year"] = v_Year_Predicate
                df["month_no"] = v_Month_Predicate
            elif p_year != "None":
                df["calendar_year"] = v_Year_Predicate
            else:
                if p_full_data == 0:
                    df["calendar_year"] = v_Year_Predicate
                    df["month_no"] = v_Month_Predicate
                    df["day_of_month"] = v_Day_Predicate

        except Exception as e:
            if type(e).__name__ == "FileNotFoundError":
                logger.warning(f"FileNotFoundError: {v_path}")
                return df
            raise

        return df


class TransformData:
    def __init__(self):
        pass


class LoadSourceData:
    def __init__(self):
        self.connectdb = ConnectorDB()
        self.cnn = self.connectdb.fn_ConnectDWH()

    def fn_Upsert_To_DWH(self, p_dataframe: pd.DataFrame, p_table, p_primary_key, p_schema):
        logger = get_run_logger()
        if p_dataframe.empty:
            return

        client = self.cnn
        temp_table = "temp_" + p_table

        try:
            client.query(
                f"DROP TABLE IF EXISTS `{PROJECT}.temp_table.{temp_table}`"
            ).result()

            client.query(
                f"CREATE OR REPLACE TABLE `{PROJECT}.temp_table.{temp_table}`"
                f" LIKE `{PROJECT}.{p_schema}.{p_table}`"
            ).result()

            pandas_gbq.to_gbq(
                p_dataframe,
                destination_table=f"temp_table.{temp_table}",
                project_id=PROJECT,
                if_exists="append",
                progress_bar=False,
            )

            pk_conditions = " AND ".join(
                [f"SS.{col} = TT.{col}" for col in p_primary_key]
            )
            del_query = (
                f"DELETE FROM `{PROJECT}.{p_schema}.{p_table}` AS SS"
                f" WHERE EXISTS ("
                f"SELECT 1 FROM `{PROJECT}.temp_table.{temp_table}` AS TT"
                f" WHERE {pk_conditions});"
            )
            logger.info(del_query)
            client.query(del_query).result()

        except Exception as e:
            logger.error(f"ERROR: {e}")
            raise

    def fn_Load_To_DWH(
        self,
        p_dataframe: pd.DataFrame,
        p_table,
        p_primary_key,
        p_schema="fac",
        p_insert=0,
    ):
        logger = get_run_logger()
        if p_dataframe.empty:
            return

        client = self.cnn
        try:
            if p_insert == 0:
                self.fn_Upsert_To_DWH(p_dataframe, p_table, p_primary_key, p_schema)
                temp_table = "temp_" + p_table
                client.query(
                    f"INSERT INTO `{PROJECT}.{p_schema}.{p_table}`"
                    f" SELECT * FROM `{PROJECT}.temp_table.{temp_table}`"
                ).result()
                client.query(
                    f"TRUNCATE TABLE `{PROJECT}.temp_table.{temp_table}`"
                ).result()
            else:
                logger.info(f"destination_table: {PROJECT}.{p_schema}.{p_table}")
                pandas_gbq.to_gbq(
                    dataframe=p_dataframe,
                    destination_table=f"{p_schema}.{p_table}",
                    project_id=PROJECT,
                    if_exists="append",
                    progress_bar=False,
                )
        except Exception as e:
            logger.error(f"ERROR: {e}")
            raise
