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
            #logger.info(df_final.info())
            
            #Data flow account misc
            df_famisc = p_data[1]
            del p_data
            gc.collect()

            datetime_now = pd.Timestamp.utcnow().tz_convert('Asia/Bangkok').tz_localize(None)

            df_famisc_status = df_famisc.loc[(df_famisc['field_name']=='status_id') & (df_famisc['table_name']=='fact_fabillingnotesinvoice')]
            df_famisc_credittype = df_famisc.loc[(df_famisc['field_name']=='credittype_id') & (df_famisc['table_name']=='fact_fabillingnotesinvoice')]
            df_famisc_dscnttype= df_famisc.loc[(df_famisc['field_name']=='dscnt_type_id') & (df_famisc['table_name']=='fact_fabillingnotesinvoice')]
            df_famisc_doc_ddcttype= df_famisc.loc[(df_famisc['field_name']=='doc_ddct_type_id') & (df_famisc['table_name']=='fact_fabillingnotesinvoice')]
            df_famisc_pmnt_ddcttype = df_famisc.loc[(df_famisc['field_name']=='pmnt_ddct_type_id') & (df_famisc['table_name']=='fact_fabillingnotesinvoice')]
            df_famisc_remaining_colltype = df_famisc.loc[(df_famisc['field_name']=='remaining_coll_type_id') & (df_famisc['table_name']=='fact_fabillingnotesinvoice')]
            df_famisc_group = df_famisc.loc[(df_famisc['field_name']=='group_id') & (df_famisc['table_name']=='fact_facontact')]

            ### Add suffix ###
            df_famisc_status = df_famisc_status.add_suffix('_status')
            df_famisc_credittype = df_famisc_credittype.add_suffix('_credittype')
            df_famisc_dscnttype = df_famisc_dscnttype.add_suffix('_dscnttype')
            df_famisc_doc_ddcttype = df_famisc_doc_ddcttype.add_suffix('_doc_ddcttype')
            df_famisc_pmnt_ddcttype = df_famisc_pmnt_ddcttype.add_suffix('_pmnt_ddcttype')
            df_famisc_remaining_colltype = df_famisc_remaining_colltype.add_suffix('_remaining_colltype')
            df_famisc_group = df_famisc_group.add_suffix('_group')

            ###join data###
            df_final = pd.merge(df_final, df_famisc_status, how="left",left_on='status', right_on='val_id_status')
            df_final = pd.merge(df_final, df_famisc_credittype, how="left",left_on='credittype', right_on='val_id_credittype')
            df_final = pd.merge(df_final, df_famisc_dscnttype, how="left",left_on='discounttype', right_on='val_id_dscnttype')
            df_final = pd.merge(df_final, df_famisc_doc_ddcttype, how="left",left_on='documentdeductiontype', right_on='val_id_doc_ddcttype')
            df_final = pd.merge(df_final, df_famisc_pmnt_ddcttype, how="left",left_on='payments_paymentdeductiontype', right_on='val_id_pmnt_ddcttype')
            df_final = pd.merge(df_final, df_famisc_remaining_colltype, how="left",left_on='payments_remainingcollectedtype', right_on='val_id_remaining_colltype')
            df_final = pd.merge(df_final, df_famisc_group, how="left",left_on='contactgroup', right_on='val_id_group')

            df_final = df_final.replace('', np.nan).copy()
            del df_famisc_status
            del df_famisc_credittype
            del df_famisc_dscnttype
            del df_famisc_doc_ddcttype
            del df_famisc_pmnt_ddcttype
            del df_famisc_remaining_colltype
            del df_famisc_group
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

            df_final.rename(columns = {'recordid':'record_id'}, inplace = True)
            df_final.rename(columns = {'documentid':'doc_id'}, inplace = True)
            df_final.rename(columns = {'documentserial':'doc_serial'}, inplace = True)

            df_final.rename(columns = {'status':'status_id'}, inplace = True)
            df_final.rename(columns = {'val_code_status':'status_cd'}, inplace = True)
            df_final.rename(columns = {'val_name_thai_status':'status_nm_th'}, inplace = True)
            df_final.rename(columns = {'val_name_eng_status':'status_nm_en'}, inplace = True)

            df_final.rename(columns = {'documenttype':'doc_type_id'}, inplace = True)

            df_final['allowdelete_flag'] = np.where(df_final['allowdelete']=='false', '0', '1')

            df_final.rename(columns = {'reftome_documentid':'ref_doc_id'}, inplace = True)
            df_final.rename(columns = {'reftome_documentserial':'ref_doc_serial'}, inplace = True)
            df_final.rename(columns = {'reftome_type':'ref_type_id'}, inplace = True)

            df_final['contacts_id'] = ''
            df_final.rename(columns = {'contactcode':'contact_cd'}, inplace = True)
            df_final.rename(columns = {'contactname':'contact_nm'}, inplace = True)
            df_final.rename(columns = {'contactaddress':'contact_add'}, inplace = True)
            df_final.rename(columns = {'contacttaxid':'contact_taxid'}, inplace = True)
            df_final.rename(columns = {'contactbranch':'contact_branch'}, inplace = True)
            df_final.rename(columns = {'contactperson':'contact_person'}, inplace = True)
            df_final.rename(columns = {'contactemail':'contact_email'}, inplace = True)
            df_final.rename(columns = {'contactnumber':'contact_number'}, inplace = True)
            df_final.rename(columns = {'contactzipcode':'contact_zip_cd'}, inplace = True)
            df_final.rename(columns = {'contactgroup':'contact_group_id'}, inplace = True)

            df_final['project_id'] = ''
            df_final['project_cd'] = ''
            df_final.rename(columns = {'projectname':'project_nm'}, inplace = True)

            df_final.rename(columns = {'val_code_group':'group_cd'}, inplace = True)
            df_final.rename(columns = {'val_name_thai_group':'group_nm_th'}, inplace = True)
            df_final.rename(columns = {'val_name_eng_group':'group_nm_en'}, inplace = True)

            df_final.rename(columns = {'publishedon':'publishedon_dt'}, inplace = True)
            df_final['publishedon_dt'] = pd.to_datetime(df_final['publishedon_dt'],errors = 'coerce')

            df_final.rename(columns = {'credittype':'credittype_id'}, inplace = True)
            df_final.rename(columns = {'val_code_credittype':'credittype_cd'}, inplace = True)
            df_final.rename(columns = {'val_name_thai_credittype':'credittype_nm_th'}, inplace = True)
            df_final.rename(columns = {'val_name_eng_credittype':'credittype_nm_en'}, inplace = True)
            df_final.rename(columns = {'creditdays':'creditdays'}, inplace = True)
            df_final['creditdays'] = df_final['creditdays'].astype('Int64')

            df_final.rename(columns = {'duedate':'due_dt'}, inplace = True)
            df_final['due_dt'] = pd.to_datetime(df_final['due_dt'],errors = 'coerce')

            df_final['sale_id'] = np.NaN
            df_final['sale_id'] = df_final['sale_id'].astype('Int64')
            df_final['sale_cd'] = ''
            df_final.rename(columns = {'salesname':'sales_nm'}, inplace = True)
            df_final['sale_position_nm'] = ''

            df_final.rename(columns = {'reference':'reference_doc'}, inplace = True)
            df_final['vatinclusive_flag'] = np.where(df_final['isvatinclusive']=='false', '0', '1')

            df_final.rename(columns = {'discounttype':'dscnt_type_id'}, inplace = True)
            df_final.rename(columns = {'val_code_dscnttype':'dscnt_type_cd'}, inplace = True)
            df_final.rename(columns = {'val_name_thai_dscnttype':'dscnt_type_nm_th'}, inplace = True)
            df_final.rename(columns = {'val_name_eng_dscnttype':'dscnt_type_nm_en'}, inplace = True)

            df_final['useinline_dscnt_flag'] = np.where(df_final['useinlinediscount']=='false', '0', '1')
            df_final['useinlin_evat_flag'] = np.where(df_final['useinlinevat']=='false', '0', '1')
            df_final['usereceipt_deduction_flag'] = np.where(df_final['usereceiptdeduction']=='false', '0', '1')

            df_final.rename(columns = {'subtotal':'subtotal_amt'}, inplace = True)
            df_final['subtotal_amt'] = df_final['subtotal_amt'].fillna(0)
            df_final['subtotal_amt'] = df_final['subtotal_amt'].astype('float')

            df_final.rename(columns = {'discountpercentage':'dscnt_pct'}, inplace = True)
            df_final['dscnt_pct'] = df_final['dscnt_pct'].fillna(0)
            df_final['dscnt_pct'] = df_final['dscnt_pct'].astype('float')

            df_final.rename(columns = {'discountamount':'dscnt_amt'}, inplace = True)
            df_final['dscnt_amt'] = df_final['dscnt_amt'].fillna(0)
            df_final['dscnt_amt'] = df_final['dscnt_amt'].astype('float')

            df_final.rename(columns = {'totalafterdiscount':'total_after_dscnt'}, inplace = True)
            df_final['total_after_dscnt'] = df_final['total_after_dscnt'].fillna(0)
            df_final['total_after_dscnt'] = df_final['total_after_dscnt'].astype('float')

            df_final.rename(columns = {'totalwithoutvat':'total_without_vat'}, inplace = True)
            df_final['total_without_vat'] = df_final['total_without_vat'].fillna(0)
            df_final['total_without_vat'] = df_final['total_without_vat'].astype('float')

            df_final.rename(columns = {'exemptamount':'exempt_amt'}, inplace = True)
            df_final['exempt_amt'] = df_final['exempt_amt'].fillna(0)
            df_final['exempt_amt'] = df_final['exempt_amt'].astype('float')

            df_final.rename(columns = {'vatableamount':'vatable_amt'}, inplace = True)
            df_final['vatable_amt'] = df_final['vatable_amt'].fillna(0)
            df_final['vatable_amt'] = df_final['vatable_amt'].astype('float')

            df_final['isvat_flag'] = np.where(df_final['isvat']=='false', '0', '1')

            df_final.rename(columns = {'vatamount':'vat_amt'}, inplace = True)
            df_final['vat_amt'] = df_final['vat_amt'].fillna(0)
            df_final['vat_amt'] = df_final['vat_amt'].astype('float')

            df_final.rename(columns = {'grandtotal':'grandtotal_amt'}, inplace = True)
            df_final['grandtotal_amt'] = df_final['grandtotal_amt'].fillna(0)
            df_final['grandtotal_amt'] = df_final['grandtotal_amt'].astype('float')

            df_final['doc_show_wt_flag'] = np.where(df_final['documentshowwithholdingtax']=='false', '0', '1')

            df_final.rename(columns = {'documentwithholdingtaxpercentage':'doc_wt_pct'}, inplace = True)
            df_final['doc_wt_pct'] = df_final['doc_wt_pct'].fillna(0)
            df_final['doc_wt_pct'] = df_final['doc_wt_pct'].astype('float')

            df_final.rename(columns = {'documentdeductiontype':'doc_ddct_type_id'}, inplace = True)
            df_final.rename(columns = {'val_code_doc_ddcttype':'doc_ddct_type_cd'}, inplace = True)
            df_final.rename(columns = {'val_name_thai_doc_ddcttype':'doc_ddct_type_nm_th'}, inplace = True)
            df_final.rename(columns = {'val_name_eng_doc_ddcttype':'doc_ddct_type_nm_en'}, inplace = True)

            df_final.rename(columns = {'grandtotal':'doc_ddct_type_cd'}, inplace = True)
            df_final.rename(columns = {'grandtotal':'grandtotal_amt'}, inplace = True)
            df_final.rename(columns = {'grandtotal':'grandtotal_amt'}, inplace = True)

            df_final.rename(columns = {'documentdeductionamount':'doc_ddct_amt'}, inplace = True)
            df_final['doc_ddct_amt'] = df_final['doc_ddct_amt'].fillna(0)
            df_final['doc_ddct_amt'] = df_final['doc_ddct_amt'].astype('float')

            ###
            #df_final.rename(columns = {'remarks':'remarks'}, inplace = True)

            ############### field type
            df_final.rename(columns = {'internalnotes':'internal_notes'}, inplace = True)
            df_final['showsignatureor_flag'] = np.where(df_final['showsignatureorstamp']=='false', '0', '1')

            df_final['pmnt'] = ''
            df_final.rename(columns = {'payments_paymentdate':'pmnt_dt'}, inplace = True)
            df_final['pmnt_dt'] = pd.to_datetime(df_final['pmnt_dt'],errors = 'coerce')
            
            df_final.rename(columns = {'payments_collected':'collected_amt'}, inplace = True)
            df_final['collected_amt'] = df_final['collected_amt'].fillna(0)
            df_final['collected_amt'] = df_final['collected_amt'].astype('float')

            df_final.rename(columns = {'payments_paymentdeductiontype':'pmnt_ddct_type_id'}, inplace = True)
            df_final.rename(columns = {'val_code_pmnt_ddcttype':'pmnt_ddct_type_cd'}, inplace = True)
            df_final.rename(columns = {'val_name_thai_pmnt_ddcttype':'pmnt_ddct_type_nm_th'}, inplace = True)
            df_final.rename(columns = {'val_name_eng_pmnt_ddcttype':'pmnt_ddct_type_nm_en'}, inplace = True)

            df_final['pmnt_ddct_type_nm_en'] = ''
            df_final.rename(columns = {'payments_paymentdeductionamount':'pmnt_ddct_amt'}, inplace = True)
            df_final['pmnt_ddct_amt'] = df_final['pmnt_ddct_amt'].fillna(0)
            df_final['pmnt_ddct_amt'] = df_final['pmnt_ddct_amt'].astype('float')

            df_final.rename(columns = {'payments_withheldpercentage':'withheld_pct'}, inplace = True)
            df_final['withheld_pct'] = df_final['withheld_pct'].fillna(0)
            df_final['withheld_pct'] = df_final['withheld_pct'].astype('float')

            df_final.rename(columns = {'payments_withheldamount':'withheld_amt'}, inplace = True)
            df_final['withheld_amt'] = df_final['withheld_amt'].fillna(0)
            df_final['withheld_amt'] = df_final['withheld_amt'].astype('float')

            # df_final.rename(columns = {'payments_paymentCharge':'pmnt_charge'}, inplace = True)
            df_final['pmnt_charge'] = np.NaN
            df_final['pmnt_charge'] = df_final['pmnt_charge'].astype('float')

            df_final.rename(columns = {'payments_paymentmethod':'pmnt_mthd_id'}, inplace = True)
            df_final['pmnt_mthd_cd'] = ''
            df_final['pmnt_mthd_nam_th'] = ''
            df_final['pmnt_mthd_nam_en'] = ''

            df_final.rename(columns = {'payments_paymentchannel':'pmnt_chn'}, inplace = True)

            df_final.rename(columns = {'payments_bankaccounttype':'bank_account_type_id'}, inplace = True)
            df_final['bank_account_type_cd'] = ''
            df_final['bank_account_type_nm_th'] = ''
            df_final['bank_account_type_nm_en'] = ''

            #แก้ไขวันที่ 23/11/2023
            #df_final.rename(columns = {'payments_bankaccountname':'bank_account_nm'}, inplace = True)
            # df_final.rename(columns = {'payments_bankName':'bank_account_nm'}, inplace = True)
            #แก้ไขวันที่ 11/12/2023
            df_final.rename(columns = {'payments_bankaccountname':'bank_account_nm'}, inplace = True)

            df_final.rename(columns = {'payments_bankaccountnumber':'bank_account_number'}, inplace = True)

            df_final.rename(columns = {'payments_chequedate':'cheque_dt'}, inplace = True)
            df_final['cheque_dt'] = pd.to_datetime(df_final['cheque_dt'],errors = 'coerce')
            df_final.rename(columns = {'payments_chequenumber':'cheque_number'}, inplace = True)
            df_final.rename(columns = {'payments_creditcardbankaccountid':'creditcard_bank_accountid'}, inplace = True)
            df_final.rename(columns = {'payments_paymentremarks':'pmnt_remarks'}, inplace = True)
            df_final.rename(columns = {'payments_remainingcollectedtype':'remaining_coll_type_id'}, inplace = True)

            df_final.rename(columns = {'val_code_remaining_colltype':'remaining_coll_type_cd'}, inplace = True)
            df_final.rename(columns = {'val_name_thai_remaining_colltype':'remaining_coll_type_nm_th'}, inplace = True)
            df_final.rename(columns = {'val_name_eng_remaining_colltype':'remaining_coll_type_nm_en'}, inplace = True)

            df_final.rename(columns = {'payments_remainingcollected':'remaining_coll_amt'}, inplace = True)
            df_final['remaining_coll_amt'] = df_final['remaining_coll_amt'].fillna(0)
            df_final['remaining_coll_amt'] = df_final['remaining_coll_amt'].astype('float')

            df_final.rename(columns = {'payments_pettycashid':'pettycash_id'}, inplace = True)
            df_final.rename(columns = {'payments_pettycashname':'pettycash_nm'}, inplace = True)

            #แก้ไขวันที่ 23/11/2023
            #df_final.rename(columns = {'payments_bankChequeid':'bank_cheque_id'}, inplace = True)
            # df_final.rename(columns = {'payments_chequeid':'bank_cheque_id'}, inplace = True)
            #แก้ไขวันที่ 11/12/2023
            df_final.rename(columns = {'payments_bankchequeid':'bank_cheque_id'}, inplace = True)                

            df_final.rename(columns = {'payments_creditcardid':'creditcard_id'}, inplace = True)
            df_final.rename(columns = {'payments_creditcardnumber':'creditcard_number'}, inplace = True)

            df_final.rename(columns = {'payments_otherchannelid':'other_chn_id'}, inplace = True)
            df_final['other_chn_nm'] = ''

            df_final.rename(columns = {'payments_otherchannelpaymentchannel':'other_pmnt_chn_id'}, inplace = True)
            df_final['other_pmnt_chn_cd'] = ''
            df_final['other_pmnt_chn_nm_th'] = ''
            df_final['other_pmnt_chn_nm_en'] = ''

            df_final['rec_actv_flag'] = '1'

            df_final['crtd_dttm'] = datetime_now
            df_final['crtd_dttm'] = pd.to_datetime(df_final['crtd_dttm'])
            df_final['crtd_by'] = ''

            df_final['updt_dttm'] = datetime_now
            df_final['updt_dttm'] = pd.to_datetime(df_final['updt_dttm'])
            df_final['updt_by'] = ''

            # ## select columns ##
            df_final = df_final[[   'dwh_crtd_dttm',
                                    'dwh_updt_dttm',
                                    'dwh_note',
                                    'date_id',
                                    'record_id',
                                    'doc_id',
                                    'doc_serial',
                                    'status_id',
                                    'status_cd',
                                    'status_nm_th',
                                    'status_nm_en',
                                    'doc_type_id',
                                    'allowdelete_flag',
                                    'ref_doc_id',
                                    'ref_doc_serial',
                                    'ref_type_id',
                                    'contacts_id',
                                    'contact_cd',
                                    'contact_nm',
                                    'contact_add',
                                    'contact_taxid',
                                    'contact_branch',
                                    'project_id',
                                    'project_cd',
                                    'project_nm',
                                    'contact_person',
                                    'contact_email',
                                    'contact_number',
                                    'contact_zip_cd',
                                    'contact_group_id',
                                    'group_cd',
                                    'group_nm_th',
                                    'group_nm_en',
                                    'publishedon_dt',
                                    'credittype_id',
                                    'credittype_cd',
                                    'credittype_nm_th',
                                    'credittype_nm_en',
                                    'creditdays',
                                    'due_dt',
                                    'sale_id',
                                    'sale_cd',
                                    'sales_nm',
                                    'sale_position_nm',
                                    'reference_doc',
                                    'vatinclusive_flag',
                                    'dscnt_type_id',
                                    'dscnt_type_cd',
                                    'dscnt_type_nm_th',
                                    'dscnt_type_nm_en',
                                    'useinline_dscnt_flag',
                                    'useinlin_evat_flag',
                                    'usereceipt_deduction_flag',
                                    'subtotal_amt',
                                    'dscnt_pct',
                                    'dscnt_amt',
                                    'total_after_dscnt',
                                    'total_without_vat',
                                    'exempt_amt',
                                    'vatable_amt',
                                    'isvat_flag',
                                    'vat_amt',
                                    'grandtotal_amt',
                                    'doc_show_wt_flag',
                                    'doc_wt_pct',
                                    'doc_ddct_type_id',
                                    'doc_ddct_type_cd',
                                    'doc_ddct_type_nm_th',
                                    'doc_ddct_type_nm_en',
                                    'doc_ddct_amt',
                                    'remarks',
                                    'internal_notes',
                                    'showsignatureor_flag',
                                    'pmnt',
                                    'pmnt_dt',
                                    'collected_amt',
                                    'pmnt_ddct_type_id',
                                    'pmnt_ddct_type_cd',
                                    'pmnt_ddct_type_nm_th',
                                    'pmnt_ddct_type_nm_en',
                                    'pmnt_ddct_amt',
                                    'withheld_pct',
                                    'withheld_amt',
                                    'pmnt_charge',
                                    'pmnt_mthd_id',
                                    'pmnt_mthd_cd',
                                    'pmnt_mthd_nam_th',
                                    'pmnt_mthd_nam_en',
                                    'pmnt_chn',
                                    'bank_account_type_id',
                                    'bank_account_type_cd',
                                    'bank_account_type_nm_th',
                                    'bank_account_type_nm_en',
                                    'bank_account_nm',
                                    'bank_account_number',
                                    'cheque_dt',
                                    'cheque_number',
                                    'creditcard_bank_accountid',
                                    'pmnt_remarks',
                                    'remaining_coll_type_id',
                                    'remaining_coll_type_cd',
                                    'remaining_coll_type_nm_th',
                                    'remaining_coll_type_nm_en',
                                    'remaining_coll_amt',
                                    'pettycash_id',
                                    'pettycash_nm',
                                    'bank_cheque_id',
                                    'creditcard_id',
                                    'creditcard_number',
                                    'other_chn_id',
                                    'other_chn_nm',
                                    'other_pmnt_chn_id',
                                    'other_pmnt_chn_cd',
                                    'other_pmnt_chn_nm_th',
                                    'other_pmnt_chn_nm_en',
                                    'rec_actv_flag',
                                    'crtd_dttm',
                                    'crtd_by',
                                    'updt_dttm',
                                    'updt_by'
            ]]

            logger.info('Transform data ')
            if not df_final.empty:     
                logger.info('Rows : '+ str(len(df_final)) + ' , Columns : '+ str(df_final.shape[1]))  
                logger.info(pd.concat([df_final.iloc[:1],df_final.tail(1)])) 

    except Exception as e:
            logger.error(f'ERROR: {e}')
            logger.error(error_message)
            raise
    
    return df_final