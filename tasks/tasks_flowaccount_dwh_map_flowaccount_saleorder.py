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

@task(name="transform_bl")
def transform_bl(p_data):

    logger = get_run_logger()

    df_final= pd.DataFrame()
    try: 
        if not p_data[0].empty:

            fact_fabillingnotesinvoice = p_data[0]
            fact_fabillingnotesinvoiceitem = p_data[1]
            fact_transaction = p_data[2]
            fact_soorder = p_data[3]
            del p_data
            gc.collect()

            datetime_now = pd.Timestamp.utcnow().tz_convert('Asia/Bangkok').tz_localize(None)

            ############### Billingnote ###############
            fact_fabillingnotesinvoice = fact_fabillingnotesinvoice.add_suffix('_h')
            fact_fabillingnotesinvoiceitem = fact_fabillingnotesinvoiceitem.add_suffix('_d')

            df_bl = pd.merge(fact_fabillingnotesinvoice, fact_fabillingnotesinvoiceitem, 
            left_on=['record_id_h', 'date_id_h'], 
            right_on=['record_id_d', 'date_id_d'])

            df_bl.rename(columns={'date_id_h': 'acct_hdate_id'}, inplace=True)
            df_bl.rename(columns={'date_id_d': 'acct_ddate_id'}, inplace=True)
            df_bl.rename(columns={'record_id_h': 'acct_record_id'}, inplace=True)
            df_bl.rename(columns={'doc_serial_h': 'acct_doc_serial'}, inplace=True)
            df_bl.rename(columns={'status_nm_th_h': 'acct_status_nm_th'}, inplace=True)
            df_bl['acct_reference_doc'] = df_bl['reference_doc_h']
            
            ### Replace acct_ref_type ###
            df_bl['acct_ref_type'] = df_bl['acct_reference_doc'].str.split('/').str[0] 
            df_bl.loc[df_bl['acct_ref_type'].str.contains('|'.join(["Bill","BILL","BIL","BI","B","SV","Ref","QT","LIV","GA","EX"]), na=False), 'acct_ref_type'] = 'BILL'
            df_bl.loc[df_bl['acct_ref_type'].str.contains("SO", na=False), 'acct_ref_type'] = 'SO'

            # df_bl.loc[df_bl['acct_ref_type'].str.contains("Bill", na=False), 'acct_ref_type'] = 'BILL'
            # df_bl.loc[df_bl['acct_ref_type'].str.contains("BILL", na=False), 'acct_ref_type'] = 'BILL'
            # df_bl.loc[df_bl['acct_ref_type'].str.contains("BIL", na=False), 'acct_ref_type'] = 'BILL' 
            # df_bl.loc[df_bl['acct_ref_type'].str.contains("BI", na=False), 'acct_ref_type'] = 'BILL'
            # df_bl.loc[df_bl['acct_ref_type'].str.contains("SO", na=False), 'acct_ref_type'] = 'SO'
            # df_bl.loc[df_bl['acct_ref_type'].str.contains("B", na=False), 'acct_ref_type'] = 'BILL'
            # df_bl.loc[df_bl['acct_ref_type'].str.contains("SV", na=False), 'acct_ref_type'] = 'BILL'
            # df_bl.loc[df_bl['acct_ref_type'].str.contains("Ref", na=False), 'acct_ref_type'] = 'BILL'
            # df_bl.loc[df_bl['acct_ref_type'].str.contains("QT", na=False), 'acct_ref_type'] = 'BILL'
            # df_bl.loc[df_bl['acct_ref_type'].str.contains("LIV", na=False), 'acct_ref_type'] = 'BILL'
            # df_bl.loc[df_bl['acct_ref_type'].str.contains("GA", na=False), 'acct_ref_type'] = 'BILL'
            # df_bl.loc[df_bl['acct_ref_type'].str.contains("EX", na=False), 'acct_ref_type'] = 'BILL' 
            
            ### Replace acct_ref_doc ###
            df_bl['acct_ref_doc'] = df_bl['acct_reference_doc'].str.split('/').str[-1]
            df_bl['acct_ref_doc'] = df_bl['acct_ref_doc'].str.replace('BILL','')
            df_bl['acct_ref_doc'] = df_bl['acct_ref_doc'].str.replace('Bill','')
            df_bl['acct_ref_doc'] = df_bl['acct_ref_doc'].str.replace('BIL','')
            df_bl['acct_ref_doc'] = df_bl['acct_ref_doc'].str.replace('BI','')
            # df_bl['acct_ref_doc'] = df_bl['acct_ref_doc'].str.replace('SO','')
            df_bl['acct_ref_doc'] = df_bl['acct_ref_doc'].str.replace('B','')
            df_bl['acct_ref_doc'] = df_bl['acct_ref_doc'].str.replace('SV','')
            df_bl['acct_ref_doc'] = df_bl['acct_ref_doc'].str.replace('Ref','')
            df_bl['acct_ref_doc'] = df_bl['acct_ref_doc'].str.replace('QT','')
            df_bl['acct_ref_doc'] = df_bl['acct_ref_doc'].str.replace('LIV','')
            df_bl['acct_ref_doc'] = df_bl['acct_ref_doc'].str.replace('GA','')
            df_bl['acct_ref_doc'] = df_bl['acct_ref_doc'].str.replace('EX','')
            
            df_bl.rename(columns={'item_id_d': 'acct_item_id'}, inplace=True)
            df_bl.rename(columns={'product_id_d': 'acct_product_id'}, inplace=True)
            df_bl.rename(columns={'product_cd_d': 'acct_product_cd'}, inplace=True)
            df_bl.rename(columns={'product_nm_th_d': 'acct_product_nm_th'}, inplace=True)
            df_bl.rename(columns={'quantity_d': 'acct_quantity'}, inplace=True)

            df_bl.rename(columns={'price_per_unit_d': 'acct_price_per_unit'}, inplace=True)
            df_bl['acct_price_per_unit'] = df_bl['acct_price_per_unit'].astype('float')

            df_bl.rename(columns={'dscnt_amt_d': 'acct_dscnt_amt'}, inplace=True)
            df_bl['acct_dscnt_amt'] = df_bl['acct_dscnt_amt'].astype('float')

            df_bl.rename(columns={'vatrate_val_d': 'acct_vatrate_val'}, inplace=True)
            df_bl.rename(columns={'total_amt_d': 'acct_total_amt'}, inplace=True)
            df_bl['acct_total_amt'] = df_bl['acct_total_amt'].astype('float')

            df_bl['acct_vat_amt'] = (df_bl['acct_vatrate_val'].values * df_bl['acct_total_amt']) / 100
            df_bl['acct_vat_amt'] = df_bl['acct_vat_amt'].astype('float')

            df_bl['acct_vat_amt_display'] = (df_bl['acct_vatrate_val'].values * df_bl['acct_total_amt']) / 100
            df_bl['acct_vat_amt_display'] = df_bl['acct_vat_amt_display'].round(2)
            df_bl['acct_vat_amt_display'] = df_bl['acct_vat_amt_display'].astype('float')

            df_bl.rename(columns={'grandtotal_amt_h': 'acct_grandtotal_amt'}, inplace=True)
            df_bl['acct_grandtotal_amt'] = df_bl['acct_grandtotal_amt'].astype('float')

            ############### Union Transaction - Soorder ###############
            df_mert = pd.concat([fact_transaction, fact_soorder]) 
            df_final = pd.merge(df_bl, df_mert, how='left', 
            left_on=['acct_ref_doc','acct_product_cd'], 
            right_on=['tr_order_no','tr_product_cd'])

            del fact_fabillingnotesinvoice
            del fact_fabillingnotesinvoiceitem
            del fact_transaction
            del fact_soorder
            del df_mert
            gc.collect()
    
            ############### Add Columns ###############
            df_final['dwh_crtd_dttm'] = datetime_now
            df_final['dwh_crtd_dttm'] = pd.to_datetime(df_final['dwh_crtd_dttm_h'])
            df_final['dwh_updt_dttm'] = datetime_now
            df_final['dwh_updt_dttm'] = pd.to_datetime(df_final['dwh_updt_dttm_h'])

            df_final['dwh_note'] = np.NaN
            df_final['dwh_note'] = df_final['dwh_note_h'].astype('Int32')

            df_final['date_id'] = df_final['acct_hdate_id']

            df_final['ref_facccontact_id'] = df_final['contacts_id_h']
            df_final['ref_project_id'] = df_final['project_id_h']
            df_final['ref_product_id'] = df_final['tr_product_id']
            df_final['ref_faccproduct_id'] = df_final['acct_product_id']

            df_final.rename(columns={'tranh_id': 'ref_docid'}, inplace=True)

            df_final['rec_actv_flag'] = "1"

            df_final['crtd_dttm'] = datetime_now
            df_final['crtd_dttm'] = pd.to_datetime(df_final['crtd_dttm'])
            df_final['crtd_by'] = ''

            df_final['updt_dttm'] = datetime_now
            df_final['updt_dttm'] = pd.to_datetime(df_final['updt_dttm'])
            df_final['updt_by'] = ''

            df_final = df_final.replace('', np.nan).copy()

            ############### select columns ###############
            df_final = df_final[['dwh_crtd_dttm','dwh_updt_dttm','dwh_note','date_id','acct_record_id','acct_doc_serial','acct_status_nm_th','acct_ref_type',
            'acct_ref_doc','ref_facccontact_id','ref_project_id','ref_hubspot_id','ref_product_id','ref_cus_id','ref_sale_id','ref_supervisor_id','acct_item_id',
            'ref_faccproduct_id','acct_product_id','acct_product_cd','acct_product_nm_th','acct_quantity','acct_price_per_unit','acct_dscnt_amt','acct_vatrate_val',
            'acct_vat_amt','acct_vat_amt_display','acct_total_amt','acct_grandtotal_amt','ref_docid','tr_source','tr_total_amt','tr_dscnt_amt','tr_order_no',
            'tr_product_id','tr_product_cd','tr_product_name_th','rec_actv_flag','crtd_dttm','crtd_by','updt_dttm','updt_by']]

            logger.info('Transform data ')
            if not df_final.empty:     
                logger.info('Rows : '+ str(len(df_final)) + ' , Columns : '+ str(df_final.shape[1]))  
                logger.info(pd.concat([df_final.iloc[:1],df_final.tail(1)])) 

    except Exception as e:
        logger.error(f'ERROR: {e}')
        logger.error(error_message)
        raise 
    
    return df_final

@task(name="transform_ca")
def transform_ca(p_data):

    logger = get_run_logger()

    df_final= pd.DataFrame()
    try: 
        if not p_data[0].empty:

            fact_facashinvoice = p_data[0]
            fact_facashinvoiceitem = p_data[1]
            fact_revenue = p_data[2] 
            del p_data
            gc.collect()

            datetime_now = pd.Timestamp.utcnow().tz_convert('Asia/Bangkok').tz_localize(None)
    
            ############### cashinvoice  ###############
            fact_facashinvoice = fact_facashinvoice.add_suffix('_h')
            fact_facashinvoiceitem = fact_facashinvoiceitem.add_suffix('_d')
            fact_revenue = fact_revenue.add_suffix('_r')

            df_ca = pd.merge(fact_facashinvoice, fact_facashinvoiceitem, left_on=['record_id_h', 'date_id_h'], right_on=['record_id_d', 'date_id_d'])

            df_ca.rename(columns={'date_id_h': 'acct_hdate_id'}, inplace=True)
            df_ca.rename(columns={'date_id_d': 'acct_ddate_id'}, inplace=True)
            df_ca.rename(columns={'record_id_h': 'acct_record_id'}, inplace=True)
            df_ca.rename(columns={'doc_serial_h': 'acct_doc_serial'}, inplace=True)
            df_ca.rename(columns={'status_nm_th_h': 'acct_status_nm_th'}, inplace=True)
    
            ### Replace acct_ref_type ###
            df_ca['acct_reference_doc'] = df_ca['reference_doc_h'] 
            df_ca['acct_reference_doc']= df_ca['acct_reference_doc'].str.replace('|','/')
            df_ca['acct_reference_doc']= df_ca['acct_reference_doc'].str.replace('\\','/')
            df_ca['acct_reference_doc']= df_ca['acct_reference_doc'].str.replace('ฅ','/')
            df_ca['acct_ref_type'] = df_ca['acct_reference_doc'].str.split('/').str[0] 
            #df_ca['acct_ref_doc'] = df_ca['acct_reference_doc'].str.split('/').str[-1]

            ############### Ref_doc  ############### 
            df_ca["acct_ref_doc"] = df_ca['acct_reference_doc'].str.split('/').str[1:] 
            df_ca = df_ca.explode(['acct_ref_doc'])  

            ### Replace acct_ref_type ###
            df_ca.loc[df_ca['project_nm_h'].str.contains("1stMile", na=False), 'acct_ref_type'] = 'INV'

            df_ca.rename(columns={'item_id_d': 'acct_item_id'}, inplace=True)
            df_ca.rename(columns={'product_id_d': 'acct_product_id'}, inplace=True)
            df_ca.rename(columns={'product_cd_d': 'acct_product_cd'}, inplace=True)
            df_ca.rename(columns={'product_nm_th_d': 'acct_product_nm_th'}, inplace=True)
            df_ca.rename(columns={'quantity_d': 'acct_quantity'}, inplace=True)
            df_ca.rename(columns={'price_per_unit_d': 'acct_price_per_unit'}, inplace=True)

            df_ca.rename(columns={'dscnt_amt_d': 'acct_dscnt_amt'}, inplace=True)
            df_ca['acct_dscnt_amt'] = df_ca['acct_dscnt_amt'].astype('float')

            df_ca.rename(columns={'vatrate_val_d': 'acct_vatrate_val'}, inplace=True)
            df_ca['acct_vatrate_val'] = df_ca['acct_vatrate_val'].astype('float')

            df_ca.rename(columns={'total_amt_d': 'acct_total_amt'}, inplace=True)
            df_ca['acct_total_amt'] = df_ca['acct_total_amt'].astype('float')

            df_ca['acct_vat_amt'] = (df_ca['acct_vatrate_val'].values * df_ca['acct_total_amt']) / 100
            df_ca['acct_vat_amt'] = df_ca['acct_vat_amt'].astype('float')
            
            df_ca['acct_vat_amt_display'] = (df_ca['acct_vatrate_val'].values * df_ca['acct_total_amt']) / 100
            df_ca['acct_vat_amt_display'] = df_ca['acct_vat_amt_display'].round(2)
            df_ca['acct_vat_amt_display'] = df_ca['acct_vat_amt_display'].astype('float')

            df_ca.rename(columns={'grandtotal_amt_h': 'acct_grandtotal_amt'}, inplace=True)
            df_ca['acct_grandtotal_amt'] = df_ca['acct_grandtotal_amt'].astype('float')
    
            ############### Merge & Left Join ###############  
            df_final = pd.merge(df_ca, fact_revenue, how='left', 
            left_on=['acct_ref_doc','acct_ref_type'], 
            right_on=['tr_order_no_r','dcb_code_r'])
            del df_ca
            del fact_revenue
            gc.collect()
            
            ############### Add Columns ###############
            df_final['dwh_crtd_dttm'] = datetime_now
            df_final['dwh_crtd_dttm'] = pd.to_datetime(df_final['dwh_crtd_dttm_h'])
            df_final['dwh_updt_dttm'] = datetime_now
            df_final['dwh_updt_dttm'] = pd.to_datetime(df_final['dwh_updt_dttm_h'])

            df_final['dwh_note'] = np.NaN
            df_final['dwh_note'] = df_final['dwh_note'].astype('Int32')

            df_final['date_id'] = df_final['acct_hdate_id']

            df_final['ref_facccontact_id'] = df_final['contacts_id_h']
            df_final['ref_project_id'] = df_final['project_id_h']
            df_final['ref_product_id'] = df_final['tr_product_id_r']
            df_final['ref_faccproduct_id'] = df_final['acct_product_id']

            #df_final.rename(columns={'tranh_id': 'ref_docid'}, inplace=True)

            ############### Defualt columns ###############
            df_final.rename(columns={'ref_docid_r': 'ref_docid'}, inplace=True)
            df_final.rename(columns={'tr_source_r': 'tr_source'}, inplace=True)
            df_final.rename(columns={'tr_order_no_r': 'tr_order_no'}, inplace=True)
            df_final.rename(columns={'tr_product_id_r': 'tr_product_id'}, inplace=True)
            df_final.rename(columns={'tr_product_cd_r': 'tr_product_cd'}, inplace=True)
            df_final.rename(columns={'tr_product_name_th_r': 'tr_product_name_th'}, inplace=True) 

            df_final.rename(columns={'tr_total_amt_r': 'tr_total_amt'}, inplace=True)
            df_final['tr_total_amt'] = df_final['tr_total_amt'].astype('float')
            df_final.rename(columns={'tr_dscnt_amt_r': 'tr_dscnt_amt'}, inplace=True)
            df_final['tr_dscnt_amt'] = df_final['tr_dscnt_amt'].astype('float')

            df_final[['ref_hubspot_id','ref_cus_id','ref_sale_id','ref_supervisor_id']] = None
            df_final[['ref_cus_id','ref_sale_id','ref_supervisor_id']]= df_final[['ref_cus_id','ref_sale_id','ref_supervisor_id']].astype('float')
            
            df_final['rec_actv_flag'] = "1" 

            df_final['crtd_dttm'] = datetime_now
            df_final['crtd_dttm'] = pd.to_datetime(df_final['crtd_dttm'])
            df_final['crtd_by'] = ''

            df_final['updt_dttm'] = datetime_now
            df_final['updt_dttm'] = pd.to_datetime(df_final['updt_dttm'])
            df_final['updt_by'] = ''

            df_final = df_final.replace('', np.nan).copy()

            ############### select columns ###############
            df_final = df_final[['dwh_crtd_dttm','dwh_updt_dttm','dwh_note','date_id','acct_record_id','acct_doc_serial','acct_status_nm_th','acct_ref_type',
            'acct_ref_doc','ref_facccontact_id','ref_project_id','ref_hubspot_id','ref_product_id','ref_cus_id','ref_sale_id','ref_supervisor_id','acct_item_id',
            'ref_faccproduct_id','acct_product_id','acct_product_cd','acct_product_nm_th','acct_quantity','acct_price_per_unit','acct_dscnt_amt','acct_vatrate_val',
            'acct_vat_amt','acct_vat_amt_display','acct_total_amt','acct_grandtotal_amt','ref_docid','tr_source','tr_total_amt','tr_dscnt_amt','tr_order_no',
            'tr_product_id','tr_product_cd','tr_product_name_th','rec_actv_flag','crtd_dttm','crtd_by','updt_dttm','updt_by']]
    
            logger.info('Transform data ')
            if not df_final.empty:     
                logger.info('Rows : '+ str(len(df_final)) + ' , Columns : '+ str(df_final.shape[1]))  
                logger.info(pd.concat([df_final.iloc[:1],df_final.tail(1)])) 

    except Exception as e:
        logger.error(f'ERROR: {e}')
        logger.error(error_message)
        raise 
    
    return df_final