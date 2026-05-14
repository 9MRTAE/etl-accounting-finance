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
            df_product = p_data[1]
            del p_data
            gc.collect()

            datetime_now = pd.Timestamp.utcnow().tz_convert('Asia/Bangkok').tz_localize(None)

            df_product = df_product.add_suffix('_product')

            ### Transform Uppercase/Trim ###
            df_product['product_nm_th_product_join'] = df_product['product_nm_th_product'].str.strip()
            #df_product['product_nm_th_product_join'] = df_product['product_nm_th_product_join'].str.upper()
            df_product['product_nm_th_product_join'] = df_product['product_nm_th_product_join'].str.replace(' ','')
            df_final['item_name_join'] = df_final['item_name'].str.strip()
            #df_final['item_name_join'] = df_final['item_name_join'].str.upper()
            df_final['item_name_join'] = df_final['item_name_join'].str.replace(' ','')

            ###join data###
            df_final = pd.merge(df_final, df_product, how="left",left_on='item_name_join', right_on='product_nm_th_product_join') 
            df_final = df_final.replace('', np.nan).copy()

            del df_product
            gc.collect()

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

            #cumcount generate item_id
            df_final['item_id'] = df_final.groupby(['item_recordid']).cumcount()+1
            df_final['item_id'] = df_final['item_id'].astype('Int64')

            df_final.rename(columns = {'item_recordid':'record_id'}, inplace = True) 

            df_final.rename(columns = {'product_id_product':'product_id'}, inplace = True)
            df_final.rename(columns = {'product_cd_product':'product_cd'}, inplace = True)
            df_final.rename(columns = {'item_name':'product_nm_th'}, inplace = True)
            df_final.rename(columns = {'product_nm_en_product':'product_nm_en'}, inplace = True)

            df_final.rename(columns = {'item_type':'type_id'}, inplace = True)
            df_final['type_id'] = df_final['type_id'].astype('Int64')
            df_final.rename(columns = {'type_cd_product':'type_cd'}, inplace = True)
            df_final.rename(columns = {'type_nm_th_product':'type_nm_th'}, inplace = True)
            df_final.rename(columns = {'type_nm_en_product':'type_nm_en'}, inplace = True)

            df_final.rename(columns = {'item_description':'description'}, inplace = True)

            df_final.rename(columns = {'item_quantity':'quantity'}, inplace = True)
            df_final['quantity'] = df_final['quantity'].fillna(0)
            df_final['quantity'] = df_final['quantity'].astype('float')

            #df_final['unit_id'] = np.NaN
            #df_final['unit_id'] = df_final['unit_id'].astype('Int64')
            #df_final['unit_cd'] = ''
            df_final.rename(columns = {'item_unitname':'unit_nm_th'}, inplace = True)
            #df_final['unit_nm_en'] = ''

            df_final.rename(columns = {'item_priceperunit':'price_per_unit'}, inplace = True)
            df_final['price_per_unit'] = df_final['price_per_unit'].fillna(0)
            df_final['price_per_unit'] = df_final['price_per_unit'].astype('float')

            df_final.rename(columns = {'item_discountamount':'dscnt_amt'}, inplace = True)
            df_final['dscnt_amt'] = df_final['dscnt_amt'].fillna(0)
            df_final['dscnt_amt'] = df_final['dscnt_amt'].astype('float')

            #df_final['vatrate_id'] = np.NaN
            df_final.rename(columns = {'sell_vattype_id_product':'vatrate_id'}, inplace = True)
            df_final['vatrate_id'] = df_final['vatrate_id'].astype('Int64')
            df_final.rename(columns = {'sell_vattype_cd_product':'vatrate_cd'}, inplace = True)
            df_final.rename(columns = {'sell_vattype_nm_th_product':'vatrate_nm_th'}, inplace = True)
            df_final.rename(columns = {'sell_vattype_nm_en_product':'vatrate_nm_tn'}, inplace = True)
            # df_final['vatrate_cd'] = ''
            # df_final['vatrate_nm_th'] = ''
            # df_final['vatrate_nm_tn'] = ''
            df_final.rename(columns = {'item_vatrate':'vatrate_val'}, inplace = True)
            df_final['vatrate_val'] = df_final['vatrate_val'].astype('Int64')

            df_final.rename(columns = {'item_total':'total_amt'}, inplace = True)
            df_final['total_amt'] = df_final['total_amt'].fillna(0)
            df_final['total_amt'] = df_final['total_amt'].astype('float')

            df_final['rec_actv_flag'] = '1'

            df_final['crtd_dttm'] = datetime_now
            df_final['crtd_dttm'] = pd.to_datetime(df_final['crtd_dttm'])
            df_final['crtd_by'] = ''

            df_final['updt_dttm'] = datetime_now
            df_final['updt_dttm'] = pd.to_datetime(df_final['updt_dttm'])
            df_final['updt_by'] = ''

            # ## select columns ##
            df_final = df_final[['dwh_crtd_dttm','dwh_updt_dttm','dwh_note','date_id','item_id','record_id','product_id','product_cd','product_nm_th','product_nm_en',
            'type_id','type_cd','type_nm_th','type_nm_en','description','quantity','unit_nm_th','price_per_unit','dscnt_amt',
            'vatrate_id','vatrate_cd','vatrate_nm_th','vatrate_nm_tn','vatrate_val','total_amt','rec_actv_flag','crtd_dttm','crtd_by','updt_dttm','updt_by']]

            logger.info('Transform data ')
            if not df_final.empty:     
                logger.info('Rows : '+ str(len(df_final)) + ' , Columns : '+ str(df_final.shape[1]))  
                logger.info(pd.concat([df_final.iloc[:1],df_final.tail(1)])) 

    except Exception as e:
        logger.error(f'ERROR: {e}')
        logger.error(error_message)
        raise  
    
    return df_final