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
            #Data flow account misc
            df_famisc = p_data[1]
            del p_data
            gc.collect()

            ###df_final = df_final.head(100).copy()

            datetime_now = pd.Timestamp.utcnow().tz_convert('Asia/Bangkok').tz_localize(None)

            df_famisc_type = df_famisc.loc[(df_famisc['field_name']=='type_id')]
            df_famisc_group = df_famisc.loc[(df_famisc['field_name']=='group_id')]
            df_famisc_bank= df_famisc.loc[(df_famisc['field_name']=='bank_id')]
            df_famisc_account_type = df_famisc.loc[(df_famisc['field_name']=='account_type_id')]
            ###join data###
            df_famisc_type = df_famisc_type.add_suffix('_type')
            df_famisc_group = df_famisc_group.add_suffix('_group')
            df_famisc_bank = df_famisc_bank.add_suffix('_bank')
            df_famisc_account_type = df_famisc_account_type.add_suffix('_account_type')

            df_final = pd.merge(df_final, df_famisc_type, how="left",left_on='contacttype', right_on='val_id_type')
            df_final = pd.merge(df_final, df_famisc_group, how="left",left_on='contactgroup', right_on='val_id_group')
            df_final = pd.merge(df_final, df_famisc_bank, how="left",left_on='contactbankid', right_on='val_id_bank')
            df_final = pd.merge(df_final, df_famisc_account_type, how="left",left_on='contactbankaccounttype', right_on='val_id_account_type')
            df_final = df_final.replace('', np.nan).copy()

            del df_famisc_type
            del df_famisc_group
            del df_famisc_bank
            del df_famisc_account_type
            gc.collect()

            ### Add columns ###
            df_final['dwh_crtd_dttm'] = datetime_now
            df_final['dwh_crtd_dttm'] = pd.to_datetime(df_final['dwh_crtd_dttm'])
            df_final['dwh_updt_dttm'] = datetime_now
            df_final['dwh_updt_dttm'] = pd.to_datetime(df_final['dwh_updt_dttm'])

            df_final['dwh_note'] = np.NaN
            df_final['dwh_note'] = df_final['dwh_note'].astype('Int32')

            df_final['date_id'] = df_final['calendar_year'].astype(str) + df_final['month_no'].astype(str).str.zfill(2) + df_final['day_of_month'].astype(str).str.zfill(2)
            df_final['date_id'] = pd.to_datetime(df_final['date_id']).dt.date

            df_final.rename(columns = {'id':'contacts_id'}, inplace = True)

            df_final['ref_party_id'] = ''

            df_final['ref_party_type_id'] = np.NaN
            df_final['ref_party_type_id'] = df_final['ref_party_type_id'].astype('Int64')

            df_final.rename(columns={'contacttype': 'type_id'}, inplace=True)
            df_final['type_id'] = df_final['type_id'].astype('Int64')
            df_final.rename(columns = {'val_code_type':'type_cd'}, inplace = True)
            df_final.rename(columns = {'val_name_thai_type':'type_nm_th'}, inplace = True)
            df_final.rename(columns = {'val_name_eng_type':'type_nm_en'}, inplace = True)

            df_final.rename(columns={'contactgroup': 'group_id'}, inplace=True)
            df_final['group_id'] = df_final['group_id'].astype('int64')

            df_final.rename(columns = {'val_code_group':'group_cd'}, inplace = True)
            df_final.rename(columns = {'val_name_thai_group':'group_nm_th'}, inplace = True)
            df_final.rename(columns = {'val_name_eng_group':'group_nm_en'}, inplace = True)

            df_final.rename(columns={'contactcode': 'code'}, inplace=True)
            df_final.rename(columns={'contactname': 'name'}, inplace=True)
            df_final.rename(columns={'contactaddress': 'address'}, inplace=True)

            #แก้เมื่อวันที่ 16/11/2023
            #df_final.rename(columns={'contactZidCode': 'zipcode'}, inplace=True)
            # แก้เมื่อวันที่ 21/11/2023
            df_final.rename(columns={'contactzipcode': 'zipcode'}, inplace=True)
            
            df_final.rename(columns={'contacttaxid': 'taxid'}, inplace=True)
            df_final.rename(columns={'contactbranchcode': 'branch_cd'}, inplace=True)
            df_final.rename(columns={'contactbranch': 'branch'}, inplace=True)
            df_final.rename(columns={'contactperson': 'person'}, inplace=True)
            df_final.rename(columns={'contactemail': 'email'}, inplace=True)
            df_final.rename(columns={'contactmobile': 'mobile'}, inplace=True)

            df_final.rename(columns={'contactbankid': 'bank_id'}, inplace=True)
            df_final['bank_id'] = df_final['bank_id'].replace('', np.nan)
            df_final['bank_id'] = df_final['bank_id'].astype('Int64')

            df_final.rename(columns = {'val_code_bank':'bank_cd'}, inplace = True)
            df_final.rename(columns = {'val_name_thai_bank':'bank_nm_th'}, inplace = True)
            df_final.rename(columns = {'val_name_eng_bank':'bank_nm_en'}, inplace = True)

            df_final.rename(columns={'contactbankaccountnumber': 'bank_account_nm'}, inplace=True)
            df_final.rename(columns={'contactbankbranch': 'bank_branch'}, inplace=True)

            df_final.rename(columns={'contactbankaccounttype': 'account_type_id'}, inplace=True)
            df_final['account_type_id'] = df_final['account_type_id'].replace('', np.nan)
            df_final['account_type_id'] = df_final['account_type_id'].astype('Int64')

            df_final.rename(columns = {'val_code_account_type':'account_type_cd'}, inplace = True)
            df_final.rename(columns = {'val_name_thai_account_type':'account_type_nm_th'}, inplace = True)
            df_final.rename(columns = {'val_name_eng_account_type':'account_type_nm_en'}, inplace = True)

            df_final.rename(columns={'contactcreditdays': 'credit_days'}, inplace=True)
            df_final['credit_days'] = df_final['credit_days'].replace('', np.nan)
            df_final['credit_days'] = df_final['credit_days'].astype('Int64')

            df_final.rename(columns={'contactoffice': 'office'}, inplace=True)
            df_final.rename(columns={'contactfax': 'fax'}, inplace=True)
            df_final.rename(columns={'contactwebsite': 'website'}, inplace=True)

            #แก้เมื่อวันที่ 16/11/2023
            # df_final.rename(columns={'conatactShippingAddress': 'shipping_add'}, inplace=True)
            # แก้เมื่อวันที่ 21/11/2023
            df_final.rename(columns={'contactshippingaddress': 'shipping_add'}, inplace=True)

            df_final.rename(columns={'contactnote': 'note'}, inplace=True)

            df_final['rec_actv_flag'] = '1'

            df_final['crtd_dttm'] = datetime_now
            df_final['crtd_dttm'] = pd.to_datetime(df_final['crtd_dttm'])
            df_final['crtd_by'] = ''

            df_final['updt_dttm'] = datetime_now
            df_final['updt_dttm'] = pd.to_datetime(df_final['updt_dttm'])
            df_final['updt_by'] = ''

            ## select/sort columns ##
            df_final = df_final[['dwh_crtd_dttm','dwh_updt_dttm','dwh_note','date_id','contacts_id','ref_party_id','ref_party_type_id','type_id','type_cd','type_nm_th',
            'type_nm_en','group_id','group_cd','group_nm_th','group_nm_en','code','name','address','zipcode','taxid','branch_cd','branch','person','email','mobile','bank_id',
            'bank_cd','bank_nm_th','bank_nm_en','bank_account_nm','bank_branch','account_type_id','account_type_cd','account_type_nm_th','account_type_nm_en','credit_days',
            'office','fax','website','shipping_add','note','rec_actv_flag','crtd_dttm','crtd_by','updt_dttm','updt_by']]

            logger.info('Transform data ')
            if not df_final.empty:     
                logger.info('Rows : '+ str(len(df_final)) + ' , Columns : '+ str(df_final.shape[1]))  
                logger.info(pd.concat([df_final.iloc[:1],df_final.tail(1)]))  

    except Exception as e: 
        logger.error(f'ERROR: {e}')
        logger.error(error_message)
        raise

    return df_final