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
            #Data dim product
            df_dim_product = p_data[2]
            del p_data
            gc.collect()

            datetime_now = pd.Timestamp.utcnow().tz_convert('Asia/Bangkok').tz_localize(None)

            df_famisc_type = df_famisc.loc[(df_famisc['field_name']=='type_id')]
            df_famisc_buy_vattype = df_famisc.loc[(df_famisc['field_name']=='buy_vattype_id')]
            df_famisc_category = df_famisc.loc[(df_famisc['field_name']=='category_id')]
            df_famisc_sell_vattype = df_famisc.loc[(df_famisc['field_name']=='sell_vattype_id')]

            ### Add suffix ###
            df_famisc_type = df_famisc_type.add_suffix('_type')
            df_famisc_buy_vattype = df_famisc_buy_vattype.add_suffix('_buy_vattype')
            df_famisc_sell_vattype = df_famisc_sell_vattype.add_suffix('_sell_vattype')
            df_famisc_category = df_famisc_category.add_suffix('_cate')
            df_product_old = df_dim_product.add_suffix('_product_old')
            df_product = df_dim_product.add_suffix('_product')

            ###join data###
            df_final = pd.merge(df_final, df_famisc_type, how="left",left_on='type', right_on='val_id_type')
            df_final = pd.merge(df_final, df_famisc_sell_vattype, how="left",left_on='sellvattype', right_on='val_id_sell_vattype')
            df_final = pd.merge(df_final, df_famisc_buy_vattype, how="left",left_on='buyvattype', right_on='val_id_buy_vattype')
            #df_final = pd.merge(df_final, df_famisc_unit, suffixes=['','_unit'], how="left",left_on='unitName', right_on='val_name_thai')
            df_final = pd.merge(df_final, df_famisc_category, how="left",left_on='categoryid', right_on='val_id_cate')

            df_final = pd.merge(df_final, df_product, how="left",left_on="code", right_on='product_cd_product')
            
            #df_final['old_product_code'] = (df_final["sellDescription"].str.split('DES:').str[0]).str.split('|').str[-1]
            df_final['old_product_code'] =  df_final["selldescription"].str.replace('REF:',"").str.split('/').str[-1]
            df_final['old_product_code'] = df_final['old_product_code'].str.strip()
            df_final = pd.merge(df_final, df_product_old,how="left",left_on="old_product_code", right_on='product_cd_product_old')

            df_final = df_final.replace('', np.nan)

            ### Add columns ###
            df_final['dwh_crtd_dttm'] = datetime_now
            df_final['dwh_crtd_dttm'] = pd.to_datetime(df_final['dwh_crtd_dttm'])
            df_final['dwh_updt_dttm'] = datetime_now
            df_final['dwh_updt_dttm'] = pd.to_datetime(df_final['dwh_updt_dttm'])
            df_final['dwh_note'] = np.NaN
            df_final['dwh_note'] = df_final['dwh_note'].astype('Int32')

            date_id = df_final['calendar_year'].astype(str) + df_final['month_no'].astype(str).str.zfill(2) + df_final['day_of_month'].astype(str).str.zfill(2)
            df_final['date_id'] = date_id
            df_final['date_id'] = pd.to_datetime(df_final['date_id']).dt.date

            df_final.rename(columns = {'id':'product_id'}, inplace = True)
            df_final.rename(columns = {'product_id_product':'ref_product_id'}, inplace = True)
            df_final.rename(columns = {'product_id_product_old':'old_product_id'}, inplace = True)
            df_final.rename(columns = {'code':'product_cd'}, inplace = True)
            df_final.rename(columns = {'name':'product_nm_th'}, inplace = True)
            df_final['product_nm_th'] = df_final['product_nm_th'].str.strip()
            df_final['product_nm_en'] = ''

            df_final.rename(columns = {'type':'type_id'}, inplace = True)
            df_final['type_id'] = df_final['type_id'].astype('Int64')

            df_final.rename(columns = {'val_code_type':'type_cd'}, inplace = True)
            df_final.rename(columns = {'val_name_thai_type':'type_nm_th'}, inplace = True)
            df_final.rename(columns = {'val_name_eng_type':'type_nm_en'}, inplace = True)

            df_final.rename(columns = {'selldescription':'sell_des'}, inplace = True)
            df_final['sell_des'] = df_final['sell_des'].str.strip()
            df_final.rename(columns = {'sellprice':'sell_price'}, inplace = True)
            df_final['sell_price'] = df_final['sell_price'].fillna(0)
            df_final['sell_price'] = df_final['sell_price'].astype('float')

            df_final.rename(columns = {'sellpricewithvat':'sell_pricewith_vat'}, inplace = True)
            df_final['sell_pricewith_vat'] = df_final['sell_pricewith_vat'].fillna(0)
            df_final['sell_pricewith_vat'] = df_final['sell_pricewith_vat'].astype('float')

            df_final.rename(columns = {'sellvattype':'sell_vattype_id'}, inplace = True)
            df_final['sell_vattype_id'] = df_final['sell_vattype_id'].astype('Int64')

            df_final.rename(columns = {'val_code_sell_vattype':'sell_vattype_cd'}, inplace = True)
            df_final.rename(columns = {'val_name_thai_sell_vattype':'sell_vattype_nm_th'}, inplace = True)
            df_final.rename(columns = {'val_name_eng_sell_vattype':'sell_vattype_nm_en'}, inplace = True)

            # df_final.rename(columns = {'val_id_unit':'unit_id'}, inplace = True)
            # df_final['unit_id'] = df_final['unit_id'].astype('Int32')

            # df_final.rename(columns = {'val_code_unit':'unit_cd'}, inplace = True)
            df_final.rename(columns = {'unitname':'unit_nm_th'}, inplace = True)
            # df_final.rename(columns = {'val_name_eng_unit':'unit_nm_en'}, inplace = True)

            df_final.rename(columns = {'categoryid':'category_id'}, inplace = True)
            df_final['category_id'] = df_final['category_id'].astype('Int32')

            df_final.rename(columns = {'val_code_cate':'category_cd'}, inplace = True)
            df_final.rename(columns = {'categoryname':'category_nm_th'}, inplace = True)
            df_final.rename(columns = {'val_name_eng_cate':'category_nm_en'}, inplace = True)

            # df_final['structuretype_id'] = ''
            # df_final['structuretype_cd'] = ''
            # df_final['structuretype_nm_th'] = ''
            # df_final['structuretype_nm_en'] = ''

            df_final.rename(columns = {'buydescription':'buy_des'}, inplace = True)
            df_final['buy_des'] = df_final['buy_des'].str.strip()
            df_final.rename(columns = {'buyprice':'buy_price'}, inplace = True)
            df_final['buy_price'] = df_final['buy_price'].fillna(0)
            df_final['buy_price'] = df_final['buy_price'].astype('float')

            df_final.rename(columns = {'buypricewithvat':'buy_pricewith_vat'}, inplace = True)
            df_final['buy_pricewith_vat'] = df_final['buy_pricewith_vat'].fillna(0)
            df_final['buy_pricewith_vat'] = df_final['buy_pricewith_vat'].astype('float')

            df_final.rename(columns = {'buyvattype':'buy_vattype_id'}, inplace = True)
            df_final['buy_vattype_id'] = df_final['buy_vattype_id'].astype('Int64')

            df_final.rename(columns = {'val_code_buy_vattype':'buy_vattype_cd'}, inplace = True)
            df_final.rename(columns = {'val_name_thai_buy_vattype':'buy_vattype_nm_th'}, inplace = True)
            df_final.rename(columns = {'val_name_eng_buy_vattype':'buy_vattype_nm_en'}, inplace = True)

            df_final.rename(columns = {'inventorypublishedon':'inventory_publishedon'}, inplace = True)
            df_final.rename(columns = {'inventoryquantity':'inventory_quantity'}, inplace = True)

            df_final['inventory_quantity'] = df_final['inventory_quantity'].fillna(0)
            df_final['inventory_quantity'] = df_final['inventory_quantity'].astype('float')

            df_final.rename(columns = {'inventoryprice':'inventory_price'}, inplace = True)
            df_final['inventory_price'] = df_final['inventory_price'].fillna(0)
            df_final['inventory_price'] = df_final['inventory_price'].astype('float')

            df_final.rename(columns = {'inventorytotal':'inventory_total'}, inplace = True)
            df_final['inventory_total'] = df_final['inventory_total'].fillna(0)
            df_final['inventory_total'] = df_final['inventory_total'].astype('float')

            df_final.rename(columns = {'averagebuyprice':'average_buy_price'}, inplace = True)
            df_final['average_buy_price'] = df_final['average_buy_price'].fillna(0)
            df_final['average_buy_price'] = df_final['average_buy_price'].astype('float')

            df_final.rename(columns = {'averagesellprice':'average_sell_price'}, inplace = True)
            df_final['average_sell_price'] = df_final['average_sell_price'].fillna(0)
            df_final['average_sell_price'] = df_final['average_sell_price'].astype('float')

            df_final.rename(columns = {'remainingstock':'remaining_stock'}, inplace = True)
            df_final['remaining_stock'] = df_final['remaining_stock'].fillna(0)
            df_final['remaining_stock'] = df_final['remaining_stock'].astype('float')

            df_final.rename(columns = {'totalvalueinhand':'totalvalue_inhand'}, inplace = True)
            df_final['totalvalue_inhand'] = df_final['totalvalue_inhand'].fillna(0)
            df_final['totalvalue_inhand'] = df_final['totalvalue_inhand'].astype('float')

            df_final['rec_actv_flag'] = '1'

            df_final['crtd_dttm'] = datetime_now
            df_final['crtd_dttm'] = pd.to_datetime(df_final['crtd_dttm'])
            df_final['crtd_by'] = ''

            df_final['updt_dttm'] = datetime_now
            df_final['updt_dttm'] = pd.to_datetime(df_final['updt_dttm'])
            df_final['updt_by'] = ''

            ## select columns ##
            df_final = df_final[['dwh_crtd_dttm','dwh_updt_dttm','dwh_note','date_id','product_id','ref_product_id','old_product_id','product_cd','product_nm_th',
            'product_nm_en','type_id','type_cd','type_nm_th','type_nm_en','sell_des','sell_price','sell_pricewith_vat','sell_vattype_id','sell_vattype_cd',
            'sell_vattype_nm_th','sell_vattype_nm_en','unit_nm_th','category_id','category_cd','category_nm_th','category_nm_en',
            'barcode','buy_des','buy_price','buy_pricewith_vat','buy_vattype_id',
            #,'structuretype_id','structuretype_cd','structuretype_nm_th','structuretype_nm_en'
            'buy_vattype_cd','buy_vattype_nm_th','buy_vattype_nm_en','inventory_publishedon','inventory_quantity','inventory_price','inventory_total','average_buy_price',
            'average_sell_price','remaining_stock','totalvalue_inhand','rec_actv_flag','crtd_dttm','crtd_by','updt_dttm','updt_by']]

            ######## Check data misc ########
            misc_table_name = 'fact_faproduct'

            ##### Type ##### 
            df_famisc_type_check_db = pd.DataFrame()
            df_famisc_type_check_db["val_id_type"] = df_famisc_type["val_id_type"].astype("Int64")
            df_famisc_type_check_db = df_famisc_type_check_db.drop_duplicates()

            df_famisc_type_check_trans = pd.DataFrame() 
            df_famisc_type_check_trans["val_id_type"]  = df_final[df_final['type_id'].notnull()]['type_id'].astype("Int64")
            df_famisc_type_check_trans = df_famisc_type_check_trans.drop_duplicates()

            ## Test difference data
            df_famisc_type_check_trans = pd.concat([df_famisc_type_check_trans,pd.DataFrame({"val_id_type":[7,8,9]})])

            # Compare 2 Data
            df_famisc_type_check = df_famisc_type_check_trans.merge(df_famisc_type_check_db,indicator = True, how='left').loc[lambda x : x['_merge']!='both']

            if not df_famisc_type_check.empty :

                ### Add columns product groups ###
                df_famisc_type_check['dwh_crtd_dttm'] = datetime_now
                df_famisc_type_check['dwh_crtd_dttm'] = pd.to_datetime(df_famisc_type_check['dwh_crtd_dttm'])
                df_famisc_type_check['dwh_updt_dttm'] = datetime_now
                df_famisc_type_check['dwh_updt_dttm'] = pd.to_datetime(df_famisc_type_check['dwh_updt_dttm'])

                df_famisc_type_check['dwh_note'] = np.NaN
                df_famisc_type_check['dwh_note'] = df_famisc_type_check['dwh_note'].astype('Int64')

                df_famisc_type_check['date_id'] = str(datetime.today() + timedelta(hours=7,days=-1))[0:23] 
                df_famisc_type_check['date_id'] = df_famisc_type_check['date_id'].str[0:4] + df_famisc_type_check['date_id'].str[5:7].str.zfill(2) + df_famisc_type_check['date_id'].str[8:11].str.zfill(2)
                # df_famisc_type_check['date_id'] = df_famisc_type_check['date_id'].astype('Int64') 
                df_famisc_type_check['date_id'] = (
                                                    pd.to_datetime(
                                                        df_famisc_type_check['date_id'].astype(str).str.strip(), 
                                                        format='%Y%m%d', 
                                                        errors='coerce'
                                                    ).dt.date
                                                )

                df_famisc_type_check.rename(columns = {'val_id_type':'val_id'}, inplace = True)
                df_famisc_type_check['table_name'] = misc_table_name
                df_famisc_type_check['field_name'] = 'type_id'
                df_famisc_type_check['val_code'] = df_famisc_type_check['val_id']

                df_famisc_type_check['val_name_thai'] = None
                df_famisc_type_check['val_name_eng'] = None
                df_famisc_type_check['val1_name_thai'] = None
                df_famisc_type_check['val1_name_eng'] = None
                df_famisc_type_check['val_isdefault'] = np.NaN
                df_famisc_type_check['val_isdefault'] = df_famisc_type_check['val_isdefault'].astype('Int64')

                df_famisc_type_check['rec_actv_flag'] = '1'
                df_famisc_type_check['crtd_dttm'] = pd.to_datetime(np.NaN)
                df_famisc_type_check['crtd_by'] = None
                df_famisc_type_check['updt_dttm'] = pd.to_datetime(np.NaN)
                df_famisc_type_check['updt_by'] = None

                df_famisc_type_check = df_famisc_type_check[['dwh_crtd_dttm','dwh_updt_dttm','dwh_note','date_id','val_id',
                'table_name','field_name','val_code','val_name_thai','val_name_eng','val1_name_thai','val1_name_eng',
                'val_isdefault','rec_actv_flag','crtd_dttm','crtd_by','updt_dttm','updt_by']]

                #display(df_famisc_type_check)

            ##### Sell Vat Type ##### 
            df_famisc_sell_vattype_check_db = pd.DataFrame()
            df_famisc_sell_vattype_check_db["val_id_sell_vattype"] = df_famisc_sell_vattype["val_id_sell_vattype"].astype("Int64")
            df_famisc_sell_vattype_check_db = df_famisc_sell_vattype_check_db.drop_duplicates()

            #display(df_famisc_sell_vattype_check_db)

            df_famisc_sell_vattype_check_trans = pd.DataFrame() 
            df_famisc_sell_vattype_check_trans["val_id_sell_vattype"]  = df_final[df_final['sell_vattype_id'].notnull()]['sell_vattype_id'].astype("Int64")
            df_famisc_sell_vattype_check_trans = df_famisc_sell_vattype_check_trans.drop_duplicates()

            ## Test difference data
            df_famisc_sell_vattype_check_trans = pd.concat([df_famisc_sell_vattype_check_trans,pd.DataFrame({"val_id_sell_vattype":[7,8,9]})])

            # Compare 2 Data
            df_famisc_sell_vattype_check = df_famisc_sell_vattype_check_trans.merge(df_famisc_sell_vattype_check_db,indicator = True, how='left').loc[lambda x : x['_merge']!='both']

            if not df_famisc_sell_vattype_check.empty :

                ### Add columns product groups ###
                df_famisc_sell_vattype_check['dwh_crtd_dttm'] = datetime_now
                df_famisc_sell_vattype_check['dwh_crtd_dttm'] = pd.to_datetime(df_famisc_sell_vattype_check['dwh_crtd_dttm'])
                df_famisc_sell_vattype_check['dwh_updt_dttm'] = datetime_now
                df_famisc_sell_vattype_check['dwh_updt_dttm'] = pd.to_datetime(df_famisc_sell_vattype_check['dwh_updt_dttm'])

                df_famisc_sell_vattype_check['dwh_note'] = np.NaN
                df_famisc_sell_vattype_check['dwh_note'] = df_famisc_sell_vattype_check['dwh_note'].astype('Int64')

                df_famisc_sell_vattype_check['date_id'] = str(datetime.today() + timedelta(hours=7,days=-1))[0:23] 
                df_famisc_sell_vattype_check['date_id'] = df_famisc_sell_vattype_check['date_id'].str[0:4] + df_famisc_sell_vattype_check['date_id'].str[5:7].str.zfill(2) + df_famisc_sell_vattype_check['date_id'].str[8:11].str.zfill(2)
                # df_famisc_sell_vattype_check['date_id'] = df_famisc_sell_vattype_check['date_id'].astype('Int64')  
                df_famisc_sell_vattype_check['date_id'] = (
                                                    pd.to_datetime(
                                                        df_famisc_sell_vattype_check['date_id'].astype(str).str.strip(), 
                                                        format='%Y%m%d', 
                                                        errors='coerce'
                                                    ).dt.date
                                                )

                df_famisc_sell_vattype_check.rename(columns = {'val_id_sell_vattype':'val_id'}, inplace = True)
                df_famisc_sell_vattype_check['val_id'] = df_famisc_sell_vattype_check['val_id'].astype('string')

                df_famisc_sell_vattype_check['table_name'] = misc_table_name
                df_famisc_sell_vattype_check['field_name'] = 'sell_vattype_id'
                df_famisc_sell_vattype_check['val_code'] = df_famisc_sell_vattype_check['val_id']

                df_famisc_sell_vattype_check['val_name_thai'] = None
                df_famisc_sell_vattype_check['val_name_eng'] = None
                df_famisc_sell_vattype_check['val1_name_thai'] = None
                df_famisc_sell_vattype_check['val1_name_eng'] = None
                df_famisc_sell_vattype_check['val_isdefault'] = np.NaN
                df_famisc_sell_vattype_check['val_isdefault'] = df_famisc_sell_vattype_check['val_isdefault'].astype('Int64')

                df_famisc_sell_vattype_check['rec_actv_flag'] = '1'
                df_famisc_sell_vattype_check['crtd_dttm'] = pd.to_datetime(np.NaN)
                df_famisc_sell_vattype_check['crtd_by'] = None
                df_famisc_sell_vattype_check['updt_dttm'] = pd.to_datetime(np.NaN)
                df_famisc_sell_vattype_check['updt_by'] = None

                df_famisc_sell_vattype_check = df_famisc_sell_vattype_check[['dwh_crtd_dttm','dwh_updt_dttm','dwh_note','date_id','val_id',
                'table_name','field_name','val_code','val_name_thai','val_name_eng','val1_name_thai','val1_name_eng',
                'val_isdefault','rec_actv_flag','crtd_dttm','crtd_by','updt_dttm','updt_by']]

                #display(df_famisc_sell_vattype_check)

            ##### Buy Vat Type #####
            df_famisc_buy_vattype_check_db = pd.DataFrame()
            df_famisc_buy_vattype_check_db["val_id_buy_vattype"] = df_famisc_buy_vattype["val_id_buy_vattype"].astype("Int64")
            df_famisc_buy_vattype_check_db = df_famisc_buy_vattype_check_db.drop_duplicates()

            #display(df_famisc_buy_vattype_check_db)

            df_famisc_buy_vattype_check_trans = pd.DataFrame() 
            df_famisc_buy_vattype_check_trans["val_id_buy_vattype"]  = df_final[df_final['buy_vattype_id'].notnull()]['buy_vattype_id'].astype("Int64")
            df_famisc_buy_vattype_check_trans = df_famisc_buy_vattype_check_trans.drop_duplicates()

            ## Test difference data
            df_famisc_buy_vattype_check_trans = pd.concat([df_famisc_buy_vattype_check_trans,pd.DataFrame({"val_id_buy_vattype":[7,8,9]})])

            # Compare 2 Data
            df_famisc_buy_vattype_check = df_famisc_buy_vattype_check_trans.merge(df_famisc_buy_vattype_check_db,indicator = True, how='left').loc[lambda x : x['_merge']!='both']

            if not df_famisc_buy_vattype_check.empty :

                ### Add columns product groups ###
                df_famisc_buy_vattype_check['dwh_crtd_dttm'] = datetime_now
                df_famisc_buy_vattype_check['dwh_crtd_dttm'] = pd.to_datetime(df_famisc_buy_vattype_check['dwh_crtd_dttm'])
                df_famisc_buy_vattype_check['dwh_updt_dttm'] = datetime_now
                df_famisc_buy_vattype_check['dwh_updt_dttm'] = pd.to_datetime(df_famisc_buy_vattype_check['dwh_updt_dttm'])

                df_famisc_buy_vattype_check['dwh_note'] = np.NaN
                df_famisc_buy_vattype_check['dwh_note'] = df_famisc_buy_vattype_check['dwh_note'].astype('Int64')

                df_famisc_buy_vattype_check['date_id'] = str(datetime.today() + timedelta(hours=7,days=-1))[0:23] 
                df_famisc_buy_vattype_check['date_id'] = df_famisc_buy_vattype_check['date_id'].str[0:4] + df_famisc_buy_vattype_check['date_id'].str[5:7].str.zfill(2) + df_famisc_buy_vattype_check['date_id'].str[8:11].str.zfill(2)
                # df_famisc_buy_vattype_check['date_id'] = df_famisc_buy_vattype_check['date_id'].astype('Int64') 
                df_famisc_buy_vattype_check['date_id'] = (
                                                    pd.to_datetime(
                                                        df_famisc_buy_vattype_check['date_id'].astype(str).str.strip(), 
                                                        format='%Y%m%d', 
                                                        errors='coerce'
                                                    ).dt.date
                                                )

                df_famisc_buy_vattype_check.rename(columns = {'val_id_buy_vattype':'val_id'}, inplace = True) 
                df_famisc_buy_vattype_check['val_id'] = df_famisc_buy_vattype_check['val_id'].astype('string')

                df_famisc_buy_vattype_check['table_name'] = misc_table_name
                df_famisc_buy_vattype_check['field_name'] = 'buy_vattype_id'
                df_famisc_buy_vattype_check['val_code'] = df_famisc_buy_vattype_check['val_id']

                df_famisc_buy_vattype_check['val_name_thai'] = None
                df_famisc_buy_vattype_check['val_name_eng'] = None
                df_famisc_buy_vattype_check['val1_name_thai'] = None
                df_famisc_buy_vattype_check['val1_name_eng'] = None
                df_famisc_buy_vattype_check['val_isdefault'] = np.NaN
                df_famisc_buy_vattype_check['val_isdefault'] = df_famisc_buy_vattype_check['val_isdefault'].astype('Int64')

                df_famisc_buy_vattype_check['rec_actv_flag'] = '1'
                df_famisc_buy_vattype_check['crtd_dttm'] = pd.to_datetime(np.NaN)
                df_famisc_buy_vattype_check['crtd_by'] = None
                df_famisc_buy_vattype_check['updt_dttm'] = pd.to_datetime(np.NaN)
                df_famisc_buy_vattype_check['updt_by'] = None

                df_famisc_buy_vattype_check = df_famisc_buy_vattype_check[['dwh_crtd_dttm','dwh_updt_dttm','dwh_note','date_id','val_id',
                'table_name','field_name','val_code','val_name_thai','val_name_eng','val1_name_thai','val1_name_eng',
                'val_isdefault','rec_actv_flag','crtd_dttm','crtd_by','updt_dttm','updt_by']]

                #display(df_famisc_buy_vattype_check)

            ##### Category ##### 
            df_famisc_cate_check_db = pd.DataFrame()
            df_famisc_cate_check_db["val_id_cate"] = df_famisc_category["val_id_cate"].astype("Int64")
            df_famisc_cate_check_db = df_famisc_cate_check_db.drop_duplicates()

            df_famisc_cate_check_trans = pd.DataFrame() 
            df_famisc_cate_check_trans["val_id_cate"]  =  df_final[df_final['category_id'].notnull()]['category_id'].astype("Int64")
            df_famisc_cate_check_trans["val_name_cate"]  = df_final['category_nm_th']
            df_famisc_cate_check_trans = df_famisc_cate_check_trans.drop_duplicates()

            ## Test difference data
            df_famisc_cate_check_trans = pd.concat([df_famisc_cate_check_trans,pd.DataFrame({"val_id_cate":[7,8,9] ,"val_name_cate":["AA","BB","CC"] })])

            # Compare 2 Data
            df_famisc_cate_check = df_famisc_cate_check_trans.merge(df_famisc_cate_check_db,indicator = True, how='left').loc[lambda x : x['_merge']!='both']

            if not df_famisc_cate_check.empty :

                ### Add columns product groups ###
                df_famisc_cate_check['dwh_crtd_dttm'] = datetime_now
                df_famisc_cate_check['dwh_crtd_dttm'] = pd.to_datetime(df_famisc_cate_check['dwh_crtd_dttm'])
                df_famisc_cate_check['dwh_updt_dttm'] = datetime_now
                df_famisc_cate_check['dwh_updt_dttm'] = pd.to_datetime(df_famisc_cate_check['dwh_updt_dttm'])

                df_famisc_cate_check['dwh_note'] = np.NaN
                df_famisc_cate_check['dwh_note'] = df_famisc_cate_check['dwh_note'].astype('Int64')

                df_famisc_cate_check['date_id'] = str(datetime.today() + timedelta(hours=7,days=-1))[0:23] 
                df_famisc_cate_check['date_id'] = df_famisc_cate_check['date_id'].str[0:4] + df_famisc_cate_check['date_id'].str[5:7].str.zfill(2) + df_famisc_cate_check['date_id'].str[8:11].str.zfill(2)
                # df_famisc_cate_check['date_id'] = df_famisc_cate_check['date_id'].astype('Int64') 
                df_famisc_cate_check['date_id'] = (
                                                    pd.to_datetime(
                                                        df_famisc_cate_check['date_id'].astype(str).str.strip(), 
                                                        format='%Y%m%d', 
                                                        errors='coerce'
                                                    ).dt.date
                                                )

                df_famisc_cate_check.rename(columns = {'val_id_cate':'val_id'}, inplace = True) 
                df_famisc_cate_check['val_id'] = df_famisc_cate_check['val_id'].astype('string')
                df_famisc_cate_check['table_name'] = misc_table_name
                df_famisc_cate_check['field_name'] = 'category_id'
                df_famisc_cate_check['val_code'] = df_famisc_cate_check['val_id']

                df_famisc_cate_check.rename(columns = {'val_name_cate':'val_name_thai'}, inplace = True)
                df_famisc_cate_check['val_name_eng'] = df_famisc_cate_check['val_name_thai']
                df_famisc_cate_check['val1_name_thai'] = None
                df_famisc_cate_check['val1_name_eng'] = None
                df_famisc_cate_check['val_isdefault'] = np.NaN
                df_famisc_cate_check['val_isdefault'] = df_famisc_cate_check['val_isdefault'].astype('Int64')

                df_famisc_cate_check['rec_actv_flag'] = '1'
                df_famisc_cate_check['crtd_dttm'] = pd.to_datetime(np.NaN)
                df_famisc_cate_check['crtd_by'] = None
                df_famisc_cate_check['updt_dttm'] = pd.to_datetime(np.NaN)
                df_famisc_cate_check['updt_by'] = None

                df_famisc_cate_check = df_famisc_cate_check[['dwh_crtd_dttm','dwh_updt_dttm','dwh_note','date_id','val_id',
                'table_name','field_name','val_code','val_name_thai','val_name_eng','val1_name_thai','val1_name_eng',
                'val_isdefault','rec_actv_flag','crtd_dttm','crtd_by','updt_dttm','updt_by']]

                #display(df_famisc_cate_check)

            df_famisc = pd.concat([df_famisc_type_check,df_famisc_buy_vattype_check,df_famisc_sell_vattype_check,df_famisc_cate_check])

            df_famisc = df_famisc.reset_index(drop=True)
            if not df_famisc.empty:
                df_famisc = df_famisc[['dwh_crtd_dttm','dwh_updt_dttm','dwh_note','date_id','val_id',
                'table_name','field_name','val_code','val_name_thai','val_name_eng','val1_name_thai','val1_name_eng',
                'val_isdefault','rec_actv_flag','crtd_dttm','crtd_by','updt_dttm','updt_by']]
                logger.info(df_famisc)
            else:
                logger.info("df_famisc no update")

            logger.info('Transform data ')
            if not df_final.empty:     
                logger.info('Rows : '+ str(len(df_final)) + ' , Columns : '+ str(df_final.shape[1]))  
                logger.info(pd.concat([df_final.iloc[:1],df_final.tail(1)])) 

    except Exception as e:
        logger.error(f'ERROR: {e}')
        logger.error(error_message)
        raise 
    
    return df_final,df_famisc