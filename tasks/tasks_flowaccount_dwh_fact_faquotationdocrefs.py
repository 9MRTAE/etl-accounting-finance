from prefect import task, get_run_logger

import sys
sys.path.append('./')

import pandas as pd
from datetime import datetime,date

from tasks.main_components import *
#pd.set_option('display.max_columns', None)
# pd.set_option('display.max_rows', None)

datetime_start = str(datetime.today())[0:23]
import gc

@task(name="transform")
def transform(p_data):

    logger = get_run_logger()

    df_final= pd.DataFrame()
    try: 
        if not p_data[0].empty:

            df_final = p_data[0] 
            del p_data
            gc.collect()
            datetime_now = pd.Timestamp.utcnow().tz_convert('Asia/Bangkok').tz_localize(None)
 
            ### Transform Uppercase/Trim ###   

            ###join data### 
            df_final = df_final.replace('', np.nan).copy()

            ### Add columns ###
            df_final['dwh_crtd_dttm'] = datetime_now
            df_final['dwh_crtd_dttm'] = pd.to_datetime(df_final['dwh_crtd_dttm'])
            df_final['dwh_updt_dttm'] = datetime_now
            df_final['dwh_updt_dttm'] = pd.to_datetime(df_final['dwh_updt_dttm'])

            df_final['dwh_note'] = np.NaN
            df_final['dwh_note'] = df_final['dwh_note'].astype('Int64')

            date_id = df_final['calendar_year'].astype(str) + df_final['month_no'].astype(str).str.zfill(2) + df_final['day_of_month'].astype(str).str.zfill(2)
            df_final['date_id'] = date_id
            df_final['date_id'] = pd.to_datetime(df_final['date_id']).dt.date
 
            df_final.rename(columns = {'docrefs_referenceid':'record_id'}, inplace = True) 
            df_final.rename(columns = {'docrefs_referencedocumentserial':'doc_serial'}, inplace = True)

            df_final.rename(columns = {'docrefs_documentid':'ref_doc_id'}, inplace = True) 
            df_final.rename(columns = {'docrefs_documentserial':'ref_doc_serial'}, inplace = True)
             
            df_final['rec_actv_flag'] = '1' 
            df_final['crtd_dttm'] = datetime_now
            df_final['crtd_dttm'] = pd.to_datetime(df_final['crtd_dttm'])
            df_final['crtd_by'] = '' 
            df_final['updt_dttm'] = datetime_now
            df_final['updt_dttm'] = pd.to_datetime(df_final['updt_dttm'])
            df_final['updt_by'] = ''

            # ## select columns ##
            df_final = df_final[["dwh_crtd_dttm","dwh_updt_dttm","dwh_note","date_id",
                                 "record_id","doc_serial","ref_doc_id","ref_doc_serial",
                                 "rec_actv_flag","crtd_dttm","crtd_by","updt_dttm","updt_by"]]

            logger.info('Transform data ')
            if not df_final.empty:     
                logger.info('Rows : '+ str(len(df_final)) + ' , Columns : '+ str(df_final.shape[1]))  
                logger.info(pd.concat([df_final.iloc[:1],df_final.tail(1)])) 

    except Exception as e:
        logger.error(f'ERROR: {e}')
        logger.error(error_message)
        raise 
    
    return df_final