
import os
from datetime import datetime, timedelta
import time
import urllib
import requests

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow_clickhouse_plugin.hooks.clickhouse import ClickHouseHook

mail_recipient = ['analyst@analyst.ru']
TELEGRAM_TOKEN = "YOUR_TOKEN"
TELEGRAM_CHAT_ID = "YOUR_CHAT_ID"


ENV_ID = os.environ.get("SYSTEM_TESTS_ENV_ID")
DAG_ID = "OPT_LOAD_CSW_CH"

ch_hook = ClickHouseHook(clickhouse_conn_id="click")

def send_tg_allert(message: str):

    url = f"tg_chat_url_here"

    send_load = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message
    }

    requests.post(url, json=send_load)

def task_failure_allert(context):

    dag_id = context.get("dag").dag_id
    task_id = context.get("task_instance").task_id
    execution_date = context.get("execution_date")
    log_url = context.get("task_instance").log_url

    message = (
        f"Broo Task FAILED\n"
        f"DAG: {dag_id}\n"
        f"Task: {task_id}\n"
        f"Execution: {execution_date}\n"
        f"Log: {log_url}"
    )

    send_tg_allert(message)

def get_last_loaded_dt(table_name: str):

    result = ch_hook.get_first(f"""
        SELECT max(last_loaded_dt)
        FROM etl.etl_load_state
        WHERE table_name = '{table_name}'
    """)

    if result and result[0]:
        return result[0]

    return "1970-01-01 00:00:00"

def update_last_loaded_dt(table_name: str):

    ch_hook.run(f"""
        INSERT INTO etl.etl_load_state
        VALUES ('{table_name}', now())
    """)

# ====== Обновление справочников. Полная перезапись. SCD таблицы с историческими изменениями хранятся в clickhouse ===========
def extract_load_GOODS_GROUPS(**kwargs):

    # Справочник Группы товаров
    ch_hook.run("""TRUNCATE TABLE click.BI_GOODS_GROUPS""")
    ch_hook.run("""
        INSERT INTO click.BI_GOODS_GROUPS(
            GOODS_GROUPS,LETTERS
        )
        SELECT
            GOODS_GROUPS,LETTERS
        FROM jdbc('orcl','orcl','
            SELECT GOODS_GROUPS,LETTERS FROM orcl.BI_GOODS_GROUPS
        ')
    """)
    print('Task Done!')

def extract_load_DEPTS(**kwargs):
    # Справочник юр лиц
    ch_hook.run("""TRUNCATE TABLE click.BI_DEPTS""")
    ch_hook.run("""
        INSERT INTO click.BI_DEPTS(
            DEPTS,DEPT_NAME
        )
        SELECT
            DEPTS,DEPT_NAME
        FROM jdbc('orcl','orcl','
            SELECT DEPTS,DEPT_NAME FROM orcl.BI_DEPTS
        ')
    """)
    print('Task Done!')

def extract_load_MEDS(**kwargs):
    # Справочник товаров
    ch_hook.run("""TRUNCATE TABLE click.BI_MEDS""")
    ch_hook.run("""
        INSERT INTO click.BI_MEDS(
            SIMILARS_CODE,MEDS,MED_NAME,PRODUCER_NAME,REG_CERTIFICATE,
            VITAL_MED,EAN,QUANTITY_PACK,UNIT_MEASURE,NDS,MNN,OTC_RX,ATX1,ATX2,ATX3,ATX,
            MASS_NETTO,MASS_BRUTTO,VOLUME,NORMA,MED_DIRECTIONS,STATUS,DEFAULT_NAME,MED_TEMPERATURES,
            COUNTRY_NAME,COUNTRY_PREF_NAME,IMPORT_LOCAL,PRICE_CATEGORY,COM_PLAN_ZS,
            COM_PLAN_DATE_ZS,COM_PLAN_ZSU,COM_PLAN_DATE_ZSU,FULL_NAME,STM,IND_ORDER,RX_STORAGE,
            PRODUCT_CHK,MEZONIN_STORAGE,GOODS_GROUP,GOODS_CATEGORY,GOODS_SUBCATEGORY,CONCERN_NAME,
            SEASONALITY,MANAGER_OUTZ,CONCERNS,ABCXYZ,IRIS_CODE,GOODS_ROZN_CFO,GOODS_SITE_CFO,
            GOODS_COM_CFO,GOODS_COM_UFO,AVG_EXPIRY_DATE_MONTH,STRATEGIC_RESERVE,GOODS_TOP, CHANNEL_OWNER_CFO, CHANNEL_OWNER_UFO, 
            BRAND_NAME, MANAGER_CONCERN, CREATE_DATE,PROVIDERS,MAIN_CONCERN_NAME,MIX_LOGISTIC,CONTRACT_PLAN,VMT_SIGN,FIX_ROZN,FIX_IRIS,FIX_MP,
            GROUP_NAME, CONCERN_CURATOR,DOSE, FORM_NAME, SIGN_VIP, GROUP_I, ZS_AUTHORIZATION
        )
        SELECT
            SIMILARS_CODE,MEDS,MED_NAME,PRODUCER_NAME,REG_CERTIFICATE,VITAL_MED,EAN,QUANTITY_PACK,
            UNIT_MEASURE,NDS,MNN,OTC_RX,ATX1,ATX2,ATX3,ATX,MASS_NETTO,MASS_BRUTTO,VOLUME,NORMA,MED_DIRECTIONS,
            STATUS,DEFAULT_NAME,MED_TEMPERATURES,COUNTRY_NAME,COUNTRY_PREF_NAME,IMPORT_LOCAL,PRICE_CATEGORY,
            COM_PLAN_ZS,COM_PLAN_DATE_ZS,COM_PLAN_ZSU,COM_PLAN_DATE_ZSU,FULL_NAME,STM,IND_ORDER,RX_STORAGE,
            PRODUCT_CHK,MEZONIN_STORAGE,GOODS_GROUP,GOODS_CATEGORY,GOODS_SUBCATEGORY,CONCERN_NAME,SEASONALITY,
            MANAGER_OUTZ,CONCERNS,ABCXYZ,IRIS_CODE,GOODS_ROZN_CFO,GOODS_SITE_CFO,GOODS_COM_CFO,GOODS_COM_UFO,
            AVG_EXPIRY_DATE_MONTH,STRATEGIC_RESERVE,GOODS_TOP, CHANNEL_OWNER_CFO, CHANNEL_OWNER_UFO, 
            BRAND_NAME, MANAGER_CONCERN, CREATE_DATE,PROVIDERS,MAIN_CONCERN_NAME,MIX_LOGISTIC,CONTRACT_PLAN,ifNull(VMT_SIGN,0),FIX_ROZN,FIX_IRIS,FIX_MP,
            GROUP_NAME,CONCERN_CURATOR, DOSE, FORM_NAME, SIGN_VIP, GROUP_I, ZS_AUTHORIZATION
        FROM jdbc('orcl','orcl','
            SELECT
                SIMILARS_CODE,MEDS,MED_NAME,PRODUCER_NAME,REG_CERTIFICATE,
                VITAL_MED,EAN,QUANTITY_PACK,UNIT_MEASURE,NDS,MNN,OTC_RX,ATX1,ATX2,ATX3,ATX,MASS_NETTO,MASS_BRUTTO,
                VOLUME,NORMA,MED_DIRECTIONS,STATUS,DEFAULT_NAME,MED_TEMPERATURES,COUNTRY_NAME,COUNTRY_PREF_NAME,
                IMPORT_LOCAL,PRICE_CATEGORY,COM_PLAN_ZS,COM_PLAN_DATE_ZS,COM_PLAN_ZSU,COM_PLAN_DATE_ZSU,FULL_NAME,
                STM,IND_ORDER,RX_STORAGE,PRODUCT_CHK,MEZONIN_STORAGE,GOODS_GROUP,GOODS_CATEGORY,GOODS_SUBCATEGORY,
                CONCERN_NAME,SEASONALITY,MANAGER_OUTZ,CONCERNS,ABCXYZ,IRIS_CODE,GOODS_ROZN_CFO,GOODS_SITE_CFO,GOODS_COM_CFO,
                GOODS_COM_UFO,AVG_EXPIRY_DATE_MONTH,STRATEGIC_RESERVE,GOODS_TOP, CHANNEL_OWNER_CFO, CHANNEL_OWNER_UFO, 
				BRAND_NAME, MANAGER_CONCERN, CREATE_DATE,PROVIDERS,MAIN_CONCERN_NAME,MIX_LOGISTIC,CONTRACT_PLAN ,VMT_SIGN,FIX_ROZN,FIX_IRIS,FIX_MP,
				GROUP_NAME,CONCERN_CURATOR, DOSE, FORM_NAME, SIGN_VIP, GROUP_I, ZS_AUTHORIZATION
            FROM orcl.BI_MEDS
        ')
    """)
    print('Task Done!')

def extract_load_SERIES(**kwargs):
    # Справочник серий
    ch_hook.run("""TRUNCATE TABLE click.BI_SERIES""")
    ch_hook.run("""INSERT INTO click.BI_SERIES(
            SERIES,MEDS,SERNAME,SERDATE1,SERDATE2,STATUS
        )
        SELECT
            SERIES,MEDS,SERNAME,SERDATE1,SERDATE2,STATUS
        FROM jdbc('orcl','orcl','
            SELECT
                SERIES,MEDS,SERNAME,SERDATE1,SERDATE2,STATUS 
            FROM orcl.BI_SERIES
        ')
    """)
    print('Task Done!')

def extract_load_STORAGES(**kwargs):
    # Справочник складов
    ch_hook.run("""TRUNCATE TABLE click.BI_STORAGES""")
    ch_hook.run("""
        INSERT INTO click.BI_STORAGES(
            STORAGE,STORAGE_NAME
        )
        SELECT
            STORAGE,STORAGE_NAME
        FROM jdbc('orcl','orcl','
            SELECT STORAGE,STORAGE_NAME FROM orcl.BI_STORAGES
        ')
    """)
    print('Task Done!')

def extract_load_CUSTOMERS(**kwargs):
    # Справочник контрагентов
    ch_hook.run("""
        INSERT INTO click.BI_CUSTOMERS(
            CUSTOMERS,FULL_NAME,PHONE,ADDRES,STORAGE_ADDR,FACT_ADDRESS,DIRECTOR,STORAGES_GROUP,
            NUMBER_OF_ANALYTICAL_ACCOUNT,INN,CONTRACT,CONTRACT_DATE,PAYER_CODE,CORR_ACCOUNT,MAIN_ACCOUNT,BIK,KPP,LICENSE,
            LICENSE_PROVIDER,LICENSE_EXPIRATION,BANK_OF_KLIENT,MANAGER,DELAY_OF_PAYMENT,REGION_NAME,OWNER_FIRM,GOODS_GROUP,
            TRADE_CATEGORY,TRADE_CATEGORY_NUM,DIRECTION,DEPTS,STATUS,CLIENT_VMI,PHARMACY_CHAIN,MARK,CITY_NAME,TYPE_LIMIT,CREDIT_LIMIT,
            CONTRACTORS,CLIENTS_CATEGORIES,REGION_ID, CLIENT_CATEGORY, SOZ, TOP, PRODUCER,MTS_RENTGEN,REGIONAL_AGENTS,ROUTE_DIRECTIONS
        )
        SELECT
            CUSTOMERS,FULL_NAME,PHONE,ADDRES,STORAGE_ADDR,FACT_ADDRESS,DIRECTOR,STORAGES_GROUP,NUMBER_OF_ANALYTICAL_ACCOUNT,
            INN,CONTRACT,CONTRACT_DATE,PAYER_CODE,CORR_ACCOUNT,MAIN_ACCOUNT,BIK,KPP,LICENSE,LICENSE_PROVIDER,
            LICENSE_EXPIRATION,BANK_OF_KLIENT,MANAGER,DELAY_OF_PAYMENT,REGION_NAME,OWNER_FIRM,GOODS_GROUP,TRADE_CATEGORY,TRADE_CATEGORY_NUM,
            DIRECTION,DEPTS,STATUS,CLIENT_VMI,PHARMACY_CHAIN,MARK,CITY_NAME,TYPE_LIMIT,CREDIT_LIMIT,CONTRACTORS,
            CLIENTS_CATEGORIES,REGION_ID,CLIENT_CATEGORY,SOZ,TOP,PRODUCER,CLIENT_RENTGEN_SURGERY,REGIONAL_AGENTS,ROUTE_DIRECTIONS
        FROM jdbc('orcl','orcl','
            SELECT
                CUSTOMERS,FULL_NAME,PHONE,ADDRES,STORAGE_ADDR,FACT_ADDRESS,DIRECTOR,STORAGES_GROUP,
                NUMBER_OF_ANALYTICAL_ACCOUNT,INN,CONTRACT,CONTRACT_DATE,PAYER_CODE,CORR_ACCOUNT,MAIN_ACCOUNT,BIK,KPP,
                LICENSE,LICENSE_PROVIDER,LICENSE_EXPIRATION,BANK_OF_KLIENT,MANAGER,DELAY_OF_PAYMENT,REGION_NAME,
                OWNER_FIRM,GOODS_GROUP,TRADE_CATEGORY,TRADE_CATEGORY_NUM,DIRECTION,DEPTS,STATUS,CLIENT_VMI,PHARMACY_CHAIN,MARK,CITY_NAME,
                TYPE_LIMIT,CREDIT_LIMIT,CONTRACTORS,CLIENTS_CATEGORIES,REGION_ID,CLIENT_CATEGORY,SOZ,TOP,PRODUCER,CLIENT_RENTGEN_SURGERY,REGIONAL_AGENTS,ROUTE_DIRECTIONS
            FROM orcl.BI_CUSTOMERS
        ')
    """)
    ch_hook.run("""OPTIMIZE TABLE click.BI_CUSTOMERS FINAL""")
    print('Task Done!')

def extract_load_PROVIDERS(**kwargs):
    # Справочник поставщиков
    ch_hook.run("""TRUNCATE TABLE click.BI_PROVIDERS""")
    ch_hook.run("""
        INSERT INTO click.BI_PROVIDERS(
            PROVIDERS,FULL_NAME,PRODUCERS,DELAY_OF_PAYMENT,INN,OWNER_FIRM,OUTS_SIGN,PENALTY,DEPTS,CONTRACTORS,CONTRACT_PLAN,TYPE_PROVIDERS,INSURANCE_DAYS, 
            CONFIRM_ORDER_DAYS, DELIVERY_DAYS_TOTAL, FIRST_DELIVERY_DAYS, ROYALTY_STM, ED_FARMCOMPLECT, STM_SIGN, DELIVERY_DAYS, DIV_ORDER_BY_STORAGES, MANAGER
        )
        SELECT
            PROVIDERS,FULL_NAME,PRODUCERS,DELAY_OF_PAYMENT,INN,OWNER_FIRM,OUTS_SIGN,PENALTY,DEPTS,CONTRACTORS,CONTRACT_PLAN,TYPE_PROVIDERS,INSURANCE_DAYS, 
            CONFIRM_ORDER_DAYS, DELIVERY_DAYS_TOTAL, FIRST_DELIVERY_DAYS, ROYALTY_STM, ED_FARMCOMPLECT, STM_SIGN, DELIVERY_DAYS, DIV_ORDER_BY_STORAGES, MANAGER
        FROM jdbc('orcl','orcl','
            SELECT
                PROVIDERS,FULL_NAME,PRODUCERS,DELAY_OF_PAYMENT,INN,OWNER_FIRM,OUTS_SIGN,PENALTY,DEPTS,CONTRACTORS,CONTRACT_PLAN,TYPE_PROVIDERS,INSURANCE_DAYS, 
            CONFIRM_ORDER_DAYS, DELIVERY_DAYS_TOTAL, FIRST_DELIVERY_DAYS, ROYALTY_STM, ED_FARMCOMPLECT, STM_SIGN, DELIVERY_DAYS, DIV_ORDER_BY_STORAGES, MANAGER
            FROM orcl.BI_PROVIDERS
        ')
    """)
    print('Task Done!')

def extract_load_REG_IN_incremental(**kwargs):
    # 8 Партии прихода

    last_dt = get_last_loaded_dt("BI_REG_IN")

    ch_hook.run(f"""
        INSERT INTO click.BI_REG_IN(
            REG_IN,LST,PARENT_LST,PRIMARY_LST,MEDS,SERIES,RSTATE,AMOUNT,RFREE,RESERVE,DATE_CREATE,MARKER,KSP_BONUS,IN_DATE,
            DEPTS,STORAGE
        )
        SELECT
            REG_IN,LST,PARENT_LST,PRIMARY_LST,MEDS,SERIES,RSTATE,AMOUNT,RFREE,RESERVE,DATE_CREATE,MARKER,KSP_BONUS,IN_DATE,
            DEPTS,STORAGE
        FROM jdbc('zora1','prod','
            SELECT
                REG_IN,LST,PARENT_LST,PRIMARY_LST,MEDS,SERIES,RSTATE,AMOUNT,RFREE,RESERVE,DATE_CREATE,MARKER,KSP_BONUS,
                IN_DATE,DEPTS,STORAGE
            FROM 
                orcl.BI_REG_IN_CH
            WHERE
                DATE_CREATE > TO_DATE(''{last_dt}'',''YYYY-MM-DD HH24:MI:SS'')
        ')
    """)

    ch_hook.run(f"""
            ALTER TABLE opt_prod.BI_REG_IN DELETE
            WHERE REG_IN IN (
                SELECT REG_IN
                FROM jdbc('zora1','prod','
                    SELECT REG_IN
                    FROM CSW.BI_REMOVED_REGIN_CH
                    WHERE DEL_TIME >
                          TO_DATE(''{last_dt}'',''YYYY-MM-DD HH24:MI:SS'')
                ')
            )
        """)

    update_last_loaded_dt("BI_REG_IN")
    print('Task Done!')

def extract_load_RESTS_snapshot(**kwargs):
    # Остатки на дату

    # Остатки в прошлом не меняются, поэтому удаляем текущий снапшот и грузим новый
    ch_hook.run("""
            ALTER TABLE opt_prod.BI_RESTS
            DELETE WHERE TRUNC_ONDATE = today()
        """)

    ch_hook.run("""
            INSERT INTO opt_prod.BI_RESTS
            SELECT *
            FROM jdbc('zora1','prod','
                SELECT *
                FROM CSW.BI_RESTS
                WHERE TRUNC_ONDATE = TRUNC(SYSDATE)
            ')
        """)

    print('Task Done!')

def extract_load_DOC_incremental(**kwargs):

    # Инкрементальная загрузка док-ов

    last_dt = get_last_loaded_dt("BI_DOC")

    # Документы
    ch_hook.run(f"""
        INSERT INTO click.BI_DOC(
            DOC,DPARENT,DTYPE,DSTATE,DEPTS,STORAGE,DCODE,DDATE,CUSTOMERS,PAYER,BUH_SIGN,BUH_DATE,CREATE_DATE,DDATE1,DDATE2,DDATE3,
            DSUM1,DSUM2,DSUM3,DSUM4,DSUM5,DSUM6,DSUM7,DSUM8,DSUM9,DSUM10,AMN_PLACE,DSIGN1,DSIGN2,DSIGN3,DSIGN4,DSIGN5,
            TENDER_TYPE,FLAG_ONLS,UPD_TIME,DELIVERY_SIGNS
        ) 
        SELECT
            DOC,
            DPARENT,
            DTYPE,
            DSTATE,
            DEPTS,
            STORAGE,
            DCODE,
            greatest(DDATE, toDateTime('1970-01-01 00:00:00')) AS DDATE,
            CUSTOMERS,
            PAYER,
            BUH_SIGN,
            greatest(BUH_DATE,toDateTime('1970-01-01 00:00:00')) AS BUH_DATE,
            greatest(CREATE_DATE,toDateTime('1970-01-01 00:00:00')) AS CREATE_DATE,
            greatest(DDATE1,toDateTime('1970-01-01 00:00:00')) AS DDATE1,
            greatest(DDATE2,toDateTime('1970-01-01 00:00:00')) AS DDATE2,
            greatest(DDATE3,toDateTime('1970-01-01 00:00:00')) AS DDATE3,
            DSUM1,DSUM2,DSUM3,DSUM4,DSUM5,DSUM6,DSUM7,DSUM8,DSUM9,DSUM10,AMN_PLACE,DSIGN1,DSIGN2,DSIGN3,DSIGN4,DSIGN5,
            TENDER_TYPE,FLAG_ONLS,SYSDATE,DELIVERY_SIGNS
        FROM jdbc('orcl','orcl','
            SELECT
                DOC,DPARENT,DTYPE,DSTATE,DEPTS,STORAGE,DCODE,DDATE,CUSTOMERS,PAYER,BUH_SIGN,BUH_DATE,CREATE_DATE,DDATE1,
                DDATE2,DDATE3,DSUM1,DSUM2,DSUM3,DSUM4,DSUM5,DSUM6,DSUM7,DSUM8,DSUM9,DSUM10,AMN_PLACE,DSIGN1,DSIGN2,DSIGN3,DSIGN4,
                DSIGN5,TENDER_TYPE,FLAG_ONLS,SYSDATE,DELIVERY_SIGNS
            FROM
                orcl.BI_DOC_CH
            WHERE
                SYSDATE > TO_DATE(''{last_dt}'', ''YYYY-MM-DD HH24:MI:SS'')
            ')
        """)

    # Документы удаленные в orcl
    ch_hook.run(f"""
        INSERT INTO click.BI_DOC(
            DOC,DTYPE,UPD_TIME
        )
        SELECT
            DOC,DTYPE,DEL_TIME
        FROM jdbc('orcl','orcl','
            SELECT 
                DOC,-DTYPE DTYPE,DEL_TIME
            FROM 
                orcl.BI_REMOVED_DOC_CH
            WHERE 
                DEL_TIME > TO_DATE(''{last_dt}'',''YYYY-MM-DD HH24:MI:SS'')
        ')
    """)

    update_last_loaded_dt("BI_DOC")
    print('Task Done!')

def extract_load_LST_incremental(**kwargs):

    last_dt = get_last_loaded_dt("BI_LST")

    # УДАЛЕНИЕ строк
    ch_hook.run(f"""
           ALTER TABLE opt_prod.BI_LST DELETE
           WHERE LST IN (
               SELECT LST
               FROM jdbc('zora1','prod','
                   SELECT
                        DISTINCT LST
                   FROM 
                        CSW.BI_LST_CH
                   WHERE 
                        SYSDATE > TO_DATE(''{last_dt}'',''YYYY-MM-DD HH24:MI:SS'')
                   UNION ALL
                   SELECT 
                        DISTINCT LST
                   FROM 
                        CSW.BI_REMOVED_LST_CH
                   WHERE 
                        DEL_TIME > TO_DATE(''{last_dt}'',''YYYY-MM-DD HH24:MI:SS'')
               ')
           )
       """)
    time.sleep(140)

    # Строки insert
    ch_hook.run(f"""
       INSERT INTO click.BI_LST(
            LST,DOC,MEDS,MSTATE,SERIES,AMOUNT,PRICE1,PRICE2,PRICE3,PRICE4,PRICE5,PRICE6,PRICE7,PRICE8,PRICE9,SUM1,SUM2,SUM3,
            SUM4,SUM5,SUM6,SUM7,SUM8,SUM9,SUM10,NDS,LSIGN3,LSIGN4,CREATE_DATE,TENDERS_LOT_DETAILS,COMMENTS_REFUSAL,
            AMOUNT_WANT,REFUSAL_SIGN,MARKER,LSIGN1,PARENT_REG_IN, UPD_TIME, ANALITICAL_SIGNS)
        SELECT
            LST,
            DOC,
            MEDS,
            MSTATE,
            SERIES,
            AMOUNT,
            PRICE1,
            PRICE2,
            PRICE3,
            PRICE4,
            PRICE5,
            PRICE6,
            PRICE7,
            PRICE8,
            PRICE9,
            SUM1,
            SUM2,
            SUM3,
            SUM4,
            SUM5,
            SUM6,
            SUM7,
            SUM8,
            SUM9,
            SUM10,
            NDS,
            LSIGN3,
            LSIGN4,
            CREATE_DATE,
            TENDERS_LOT_DETAILS,
            COMMENTS_REFUSAL,
            AMOUNT_WANT,
            REFUSAL_SIGN,
            MARKER,
            LSIGN1,
            PARENT_REG_IN,
            SYSDATE,
            ANALITICAL_SIGNS
            FROM jdbc('orcl','orcl',
            "SELECT LST,
            DOC,
            MEDS,
            NVL(MSTATE,0) as MSTATE,
            NVL(SERIES,0) as SERIES,
            CAST(NVL(AMOUNT,0)AS NUMBER(18,2)) as AMOUNT,
            CAST(NVL(PRICE1,0)AS NUMBER(18,6)) as PRICE1,
            CAST(NVL(PRICE2,0)AS NUMBER(18,6)) as PRICE2 ,
            CAST(NVL(PRICE3,0)AS NUMBER(18,6))as PRICE3 ,
            CAST(NVL(PRICE4,0)AS NUMBER(18,6))as PRICE4 ,
            CAST(NVL(PRICE5,0)AS NUMBER(18,6))as PRICE5,
            CAST(NVL(PRICE6,0)AS NUMBER(18,6))as PRICE6,
            CAST(NVL(PRICE7,0)AS NUMBER(18,6))as PRICE7,
            CAST(NVL(PRICE8,0)AS NUMBER(18,6))as PRICE8,
            CAST(NVL(PRICE9,0)AS NUMBER)as PRICE9,
            CAST(NVL(SUM1,0)AS NUMBER(18,6))as SUM1,
            CAST(NVL(SUM2,0)AS NUMBER(18,6))as SUM2,
            CAST(NVL(SUM3,0)AS NUMBER(18,6))as SUM3,
            CAST(NVL(SUM4,0)AS NUMBER(18,6))as SUM4,
            CAST(NVL(SUM5,0)AS NUMBER(18,6))as SUM5,
            CAST(NVL(SUM6,0)AS NUMBER(18,6))as SUM6,
            CAST(NVL(SUM7,0)AS NUMBER(18,6))as SUM7,
            CAST(NVL(SUM8,0)AS NUMBER(18,6))as SUM8,
            CAST(NVL(SUM9,0)AS NUMBER(18,6))as SUM9,
            CAST(NVL(SUM10,0)AS NUMBER(18,6))as SUM10,
            CAST(NVL(NDS,0)AS NUMBER(18,6))as NDS,
            CAST(NVL(LSIGN3,0)AS NUMBER)as LSIGN3,
            NVL(LSIGN4,0)as LSIGN4,
            CREATE_DATE,
            NVL(TENDERS_LOT_DETAILS,0)as TENDERS_LOT_DETAILS,
            NVL(COMMENTS_REFUSAL,'-')as COMMENTS_REFUSAL, 
            CAST(NVL(AMOUNT_WANT,0)AS NUMBER)as AMOUNT_WANT,
            CAST(NVL(REFUSAL_SIGN,0)AS NUMBER)as REFUSAL_SIGN,
            CAST(NVL(MARKER,0)AS NUMBER)as MARKER,
            NVL(LSIGN1,0) as LSIGN1,
            NVL(PARENT_REG_IN,0)as PARENT_REG_IN,
            SYSDATE,
            ANALITICAL_SIGNS
        FROM 
            orcl.BI_LST_CH
        WHERE
            SYSDATE > TO_DATE(''{last_dt}'',''YYYY-MM-DD HH24:MI:SS'')")
        """)

    update_last_loaded_dt("BI_LST")


def extract_load_KZ_snapshot(**kwargs):
    # КЗ
    ch_hook.run("""
            ALTER TABLE opt_prod.BI_DOC_KZ
            DELETE WHERE DDATE >= today() - 7
        """)

    ch_hook.run("""
            INSERT INTO opt_prod.BI_DOC_KZ
            SELECT *
            FROM jdbc('zora1','prod','
                SELECT *
                FROM CSW.BI_GET_DATA_FOR_KZ
                WHERE DDATE >= TRUNC(SYSDATE) - 7
            ')
        """)
    print('Task Done!')

def extract_load_DOC_HIS(**kwargs):
    # Журнал изменения документов
    ch_hook.run("""
        INSERT INTO click.BI_DOC_HIS(DOC_HIS, DOC, HIS_ALG, HIS_AGENT, HIS_DATE)
        SELECT 
            DOC_HIS, DOC, HIS_ALG, HIS_AGENT, HIS_DATE
        FROM jdbc('orcl','orcl','
            SELECT 
                DOC_HIS, DOC, HIS_ALG, HIS_AGENT, HIS_DATE 
            FROM orcl.BI_DOC_HIS')
    """)
    ch_hook.run("""OPTIMIZE TABLE click.BI_DOC_HIS FINAL""")
    print('Task Done!')

def extract_load_DOC_HIS_ALL(**kwargs):
    # Журнал изменения документов все коды изменений
    ch_hook.run("""
       INSERT INTO click.DOC_HIS(DOC_HIS, DOC, HIS_ALG,  HIS_DATE)
        SELECT 
            DOC_HIS, DOC, HIS_ALG, HIS_DATE
        FROM jdbc('zora1','prod',
        $smth$
            SELECT 
                DOC_HIS, DOC, HIS_ALG,  HIS_DATE 
             FROM doc.doc_his d
             where   trunc(d.his_date) >= trunc(sysdate) - 90 and trunc(d.his_date) <= trunc(sysdate)
                       $smth$)
    """)
    ch_hook.run("""OPTIMIZE TABLE click.DOC_HIS FINAL""")
    print('Task Done!')

def extract_load_CLAIMS(**kwargs):
    # статистика по претензиям. Во вьюхе оракл выгружаются за 1 день, поэтому инкрементальная загрузка или транкейт не нужен
    ch_hook.run("""
        INSERT INTO click.BI_CLAIMS(
            CAPTION, DEPTS, DEPT_NAME, STORAGE, STORAGE_NAME, DDATE, CNT
        )
        SELECT 
            CAPTION, DEPTS, DEPT_NAME, STORAGE, STORAGE_NAME, DDATE, CNT
        FROM jdbc('orcl','orcl','
            SELECT 
                CAPTION, DEPTS, DEPT_NAME, STORAGE, STORAGE_NAME, DDATE, CNT 
            FROM orcl.BI_CLAIMS
        ')
    """)

    ch_hook.run("""OPTIMIZE TABLE click.BI_CLAIMS FINAL""")
    print('Task Done!')

def extract_load_PRCH_TRANSIT_ZS_HIST(**kwargs):
    # Товар в пути
    ch_hook.run("""
        INSERT INTO click.BI_PRCH_TRANSIT_ZS_HIST(PRCH_TRANSIT_V2_HIST, PROVIDERS, SIMILARS_CODE, TRANSIT_DATE, AMOUNT, CREATE_DATE, PRCH_ORDERS, IS_BUDGET, OLD_AMOUNT, DOC_INCOMING,      DELIVERY_DATE, PRICE)
        SELECT 
               PRCH_TRANSIT_V2_HIST, PROVIDERS, SIMILARS_CODE, TRANSIT_DATE, AMOUNT, CREATE_DATE, PRCH_ORDERS, IS_BUDGET, OLD_AMOUNT, DOC_INCOMING, DELIVERY_DATE, PRICE
          FROM jdbc('orcl','orcl','
              SELECT PRCH_TRANSIT_V2_HIST, PROVIDERS, SIMILARS_CODE, TRANSIT_DATE, AMOUNT, CREATE_DATE, PRCH_ORDERS, IS_BUDGET, OLD_AMOUNT, DOC_INCOMING, DELIVERY_DATE, PRICE 
                FROM orcl.BI_PRCH_TRANSIT_ZS_HIST');

    """)
    print('Task Done!')

default_args = {
    'email': mail_recipient,
    'email_on_failure': True,
    'owner': 'Vasilchenko_N',
    'sla': timedelta(hours=1)
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': task_failure_allert,
}
with DAG(
    dag_id=DAG_ID,
    schedule_interval='0 3 * * *', # В 6 утра запуск
    tags=['orcl', 'click'],
    catchup=False,
    default_args=default_args,
) as dag:
    task_BI_GOODS_GROUPS = PythonOperator(
        task_id='task_BI_GOODS_GROUPS',
        python_callable=extract_load_GOODS_GROUPS,
        retries=3
    )
    task_BI_DEPTS = PythonOperator(
        task_id='task_BI_DEPTS',
        python_callable=extract_load_DEPTS,
        retries=3
    )
    task_BI_MEDS = PythonOperator(
        task_id='task_BI_MEDS',
        python_callable=extract_load_MEDS,
        retries=3
    )
    task_BI_SERIES = PythonOperator(
        task_id='task_BI_SERIES',
        python_callable=extract_load_SERIES,
        retries=3
    )
    task_BI_STORAGES = PythonOperator(
        task_id='task_BI_STORAGES',
        python_callable=extract_load_STORAGES,
        retries=3
    )
    task_BI_CUSTOMERS = PythonOperator(
        task_id='task_BI_CUSTOMERS',
        python_callable=extract_load_CUSTOMERS,
        retries=3
    )
    task_BI_PROVIDERS = PythonOperator(
        task_id='task_BI_PROVIDERS',
        python_callable=extract_load_PROVIDERS,
        retries=3
    )
    task_BI_REG_IN  = PythonOperator(
        task_id='task_BI_REG_IN',
        python_callable=extract_load_REG_IN_incremental,
        retries=3
    )
    task_BI_RESTS  = PythonOperator(
        task_id='task_BI_RESTS',
        python_callable=extract_load_RESTS_snapshot,
        retries=3
    )
    task_BI_DOC  = PythonOperator(
        task_id='task_BI_DOC',
        python_callable=extract_load_DOC_incremental,
        retries=3
    )
    task_BI_LST  = PythonOperator(
        task_id='task_BI_LST',
        python_callable=extract_load_LST_incremental,
        retries=3
    )
    task_BI_KZ  = PythonOperator(
        task_id='task_BI_KZ',
        python_callable=extract_load_KZ_snapshot,
        retries=3
    )
    task_BI_DOC_HIS  = PythonOperator(
        task_id='task_BI_DOC_HIS',
        python_callable=extract_load_DOC_HIS,
        retries=3
    )
    task_DOC_HIS  = PythonOperator(
        task_id='task_DOC_HIS',
        python_callable=extract_load_DOC_HIS_ALL,
        retries=3
    )
    task_BI_CLAIMS  = PythonOperator(
        task_id='task_BI_CLAIMS',
        python_callable=extract_load_CLAIMS,
        retries=3
    )
    task_BI_PRCH_TRANSIT_ZS_HIST  = PythonOperator(
        task_id='task_BI_PRCH_TRANSIT_ZS_HIST',
        python_callable=extract_load_PRCH_TRANSIT_ZS_HIST,
        retries=3
    )
    (
            task_BI_GOODS_GROUPS >>
            task_BI_DEPTS >>
            task_BI_MEDS >>
            task_BI_SERIES >>
            task_BI_STORAGES >>
            task_BI_CUSTOMERS >>
            task_BI_PROVIDERS >>
            task_DOC_HIS >>
            [
                task_BI_REG_IN,
                task_BI_RESTS,
                task_BI_DOC,
                task_BI_LST,
                task_BI_KZ,
                task_BI_DOC_HIS,
                task_BI_CLAIMS,
                task_BI_PRCH_TRANSIT_ZS_HIST
            ]
    )