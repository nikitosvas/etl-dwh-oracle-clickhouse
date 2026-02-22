import clickhouse_connect
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor

DAG_ID = 'FACT_KOMM_SALES'
MAIL_RECIPIENT = ['analyst@analyst.ru']

def create_clickhouse_connect():
    client = clickhouse_connect.get_client(
        host='click',
        username='user',
        password='PASS',
        port=1111,
        connect_timeout=15,
    )
    return client

def check_data_fresh():
    '''Проверка актуальности, все ли залилось в предыдущие дни'''

    client = create_clickhouse_connect()

    max_date = client.query("""
        SELECT
            max(DDATE)
        FROM
            click.FACT_KP_I_NOI            
        """
    ).result_rows[0][0]

    lag = (datetime.today().date() - max_date).days

    if max_date < (datetime.today().date() - timedelta(days=1)):
        raise ValueError(f"Витрина не обновлена ! Данные устарели на {lag} дней")

def log_event(
        client,
        dag_name,
        task_name,
        start_time,
        count_rows,
        status
):
    '''Логирование отработки дага'''

    end_time = datetime.now()
    duration = int((end_time - start_time).total_seconds())

    # Добавляем инфу о выполнении дага
    client.command(
        f"""
        INSERT INTO click.etl_sales_log 
        VALUES (
            '{dag_name}',
            '{task_name}',
            now(),
            toDateTime('{start_time}'),
            toDateTime('{end_time}'),
            '{duration}',
            {count_rows},
            '{status}'
        )   
    """)

QUERY_DELETE_7_DAYS = """
        ALTER TABLE click.FACT_SEPARATE_SALES
        DELETE WHERE DDATE >= today() - 7
    """

QUERY_INSERT_7_DAYS = '''
INSERT INTO click.FACT_SEPARATE_SALES
WITH
    -- Продажи общие 
    SALES_KP AS
    (
    SELECT 
        DDATE AS DDATE,
        SALES_SUBSPECIES AS SALES_SUBSPECIES,
        UNIT AS UNIT,
        REGION_NAME,
        PHARMACY_CHAIN,
        NUMBER_OF_ANALYTICAL_ACCOUNT,
        MANAGER,
        ROUND(SUM(SUM_SNDS), 2) AS SUM_SNDS,
        ROUND(SUM(SUM_PROFIT), 2) AS SUM_PROFIT,
        ROUND(SUM(SUM_PROFIT_NO_KSP), 2) AS SUM_PROFIT_NO_KSP,
        ROUND(SUM(SUM_COST), 2) AS SUM_COST_NONDS,
        ROUND(SUM(SUM_COST_NONDS_NO_KSP), 2) AS SUM_COST_NONDS_NO_KSP,
        ROUND(SUM(SUM_COST_SNDS_NO_KSP), 2) AS SUM_COST_SNDS_NO_KSP,
        'с И' AS SIGN_I,
        concat(UNIT, ' ', SIGN_I) AS FULL_SIGN
    FROM
        click.SALES_daily obft 
    WHERE 
        SALES_SUBSPECIES IN (
                        'КПЦ',
                        'КПЮ',
                        'ДПП'
                        )
		AND REGION_NAME IS NOT NULL
    GROUP BY
        1, 2, 3, 4, 5, 6, 7
    ),
    SALES_KP_ONLY_I AS 
    (
    SELECT 
        DDATE AS DDATE,
        SALES_SUBSPECIES  AS SALES_SUBSPECIES,
        UNIT AS UNIT,
        REGION_NAME,
        PHARMACY_CHAIN,
        NUMBER_OF_ANALYTICAL_ACCOUNT,
        MANAGER,
        ROUND(SUM(SUM_SALES_SNDS), 2) AS SUM_SNDS,
        ROUND(SUM(SUM_PROFIT), 2) AS SUM_PROFIT,
        ROUND(SUM_PROFIT - SUM_KSP, 2) AS SUM_PROFIT_NO_KSP,
        ROUND(SUM(SSnonNDS), 2) AS SUM_COST_NONDS,
        ROUND(SUM_COST_NONDS + SUM_KSP, 2) AS SUM_COST_NONDS_NO_KSP,
        ROUND(SUM(SSsNDS), 2) AS SUM_COST_SNDS_NO_KSP,
        ROUND(SUM(SUM_KSP), 2) AS SUM_KSP,
        'только И' as SIGN_I,
        concat(UNIT, ' ', SIGN_I) AS FULL_SIGN
    FROM
        click.STM_TABLE sot 
	LEFT JOIN
		opt_prod.OPT_BASE_FACT_TABLE obft on obft.DOC = sot.DOC
    WHERE 
        SALES_SUBSPECIES IN (
                        'КПЦ',
                        'КПЮ',
                        'ДПП'
                        )
 		AND REGION_NAME IS NOT NULL
    GROUP BY
        1, 2, 3, 4, 5, 6, 7
    ),
    -- Рассчетный СТЕ
    SUM_SALES_GENERAL_MINUS_I AS
    (
    SELECT 
        DDATE,
        SALES_SUBSPECIES,
        UNIT AS UNIT,
        REGION_NAME,
        PHARMACY_CHAIN,
        NUMBER_OF_ANALYTICAL_ACCOUNT,
        MANAGER,
        ROUND(
            IF(
                minus(skwi.SUM_SNDS, skni.SUM_SNDS) IS NULL,
                skwi.SUM_SNDS,
                minus(skwi.SUM_SNDS, skni.SUM_SNDS)
            ),
           2
        ) AS SUM_SNDS,
        ROUND(
            IF(
                minus(skwi.SUM_PROFIT, skni.SUM_PROFIT) IS NULL,
                skwi.SUM_PROFIT,
                minus(skwi.SUM_PROFIT, skni.SUM_PROFIT)
            ), 
           2
        ) AS SUM_PROFIT,
        ROUND(
            IF(
                minus(skwi.SUM_PROFIT_NO_KSP, skni.SUM_PROFIT_NO_KSP) IS NULL,
                skwi.SUM_PROFIT_NO_KSP,
                minus(skwi.SUM_PROFIT_NO_KSP, skni.SUM_PROFIT_NO_KSP)
            ), 
           2
        ) AS SUM_PROFIT_NO_KSP,
        ROUND(
            IF(
                minus(skwi.SUM_COST_NONDS, skni.SUM_COST_NONDS) IS NULL,
                skwi.SUM_COST_NONDS,
                minus(skwi.SUM_COST_NONDS, skni.SUM_COST_NONDS)
            ),
           2
        ) AS SUM_COST_NONDS,
        ROUND(
            IF(
                minus(skwi.SUM_COST_NONDS_NO_KSP, skni.SUM_COST_NONDS_NO_KSP) IS NULL,
                skwi.SUM_COST_NONDS_NO_KSP,
                minus(skwi.SUM_COST_NONDS_NO_KSP, skni.SUM_COST_NONDS_NO_KSP)
            ),
          2
        ) AS SUM_COST_NONDS_NO_KSP,
        ROUND(
            IF(
                minus(skwi.SUM_COST_SNDS_NO_KSP, skni.SUM_COST_SNDS_NO_KSP) IS NULL,
                skwi.SUM_COST_SNDS_NO_KSP,
                minus(skwi.SUM_COST_SNDS_NO_KSP, skni.SUM_COST_SNDS_NO_KSP)
            ),
          2
        ) AS SUM_COST_SNDS_NO_KSP,
        'без И' as SIGN_I,
        concat(UNIT, ' ', SIGN_I) AS FULL_SIGN
    FROM 
        SALES_KP_WITH_I skwi
    LEFT JOIN SALES_KP_ONLY_I skni 
	    ON skwi.DDATE = skni.DDATE 
	    AND skwi.SALES_SUBSPECIES = skni.SALES_SUBSPECIES 
	    AND skwi.UNIT = skni.UNIT
	    AND skwi.REGION_NAME = skni.REGION_NAME
	    AND skwi.PHARMACY_CHAIN = skni.PHARMACY_CHAIN
	    AND skwi.NUMBER_OF_ANALYTICAL_ACCOUNT = skni.NUMBER_OF_ANALYTICAL_ACCOUNT
	    AND skwi.MANAGER = skni.MANAGER
    ),
    SALES_ALL_OTHER_UNITS AS
    (
    SELECT 
        DDATE AS DDATE,
        SALES_SUBSPECIES AS SALES_SUBSPECIES,
        UNIT AS UNIT,
        REGION_NAME,
        PHARMACY_CHAIN,
        NUMBER_OF_ANALYTICAL_ACCOUNT,
        MANAGER,
        ROUND(SUM(SUM_SNDS), 2) AS SUM_SNDS,
        ROUND(SUM(SUM_PROFIT), 2) AS SUM_PROFIT,
        ROUND(SUM(SUM_PROFIT_NO_KSP), 2) AS SUM_PROFIT_NO_KSP,
        ROUND(SUM(SUM_COST), 2) AS SUM_COST_NONDS,
        ROUND(SUM(SUM_COST_NONDS_NO_KSP), 2) AS SUM_COST_NONDS_NO_KSP,
        ROUND(SUM(SUM_COST_SNDS_NO_KSP), 2) AS SUM_COST_SNDS_NO_KSP,
        '-' AS SIGN_I,
        UNIT AS FULL_SIGN
    FROM
        opt_prod.OPT_BASE_FACT_TABLE obft 
    WHERE
    	UNIT NOT IN ('Отдел Ф')
    	AND REGION_NAME IS NOT NULL
    GROUP BY
        1, 2, 3, 4, 5, 6, 7
    )
    -- Выводим (Общие - И) с признаком 'noI', отдельно И с признаком 'I' и Общие продажи по каналам (туда уже включены продажи И)
    SELECT
        DDATE,
        SALES_SUBSPECIES,
        UNIT,
        REGION_NAME,
        ifNull(PHARMACY_CHAIN, '-') as PHARMACY_CHAIN,
        NUMBER_OF_ANALYTICAL_ACCOUNT,
        MANAGER,
        SUM_SNDS,
        SUM_PROFIT,
        SUM_PROFIT_NO_KSP,
        SUM_COST_NONDS,
        SUM_COST_NONDS_NO_KSP,
        SUM_COST_SNDS_NO_KSP,
        SIGN_I,
        FULL_SIGN
    FROM
        SUM_SALES_GENERAL_MINUS_I
    UNION ALL
    SELECT
        DDATE,
        SALES_SUBSPECIES,
        UNIT,
        REGION_NAME,
        ifNull(PHARMACY_CHAIN, '-') as PHARMACY_CHAIN,
        NUMBER_OF_ANALYTICAL_ACCOUNT,
        MANAGER,
        SUM_SNDS,
        SUM_PROFIT,
        SUM_PROFIT_NO_KSP,
        SUM_COST_NONDS,
        SUM_COST_NONDS_NO_KSP,
        SUM_COST_SNDS_NO_KSP,
        SIGN_I,
        FULL_SIGN
    FROM
        SALES_KP_ONLY_I
    UNION ALL
    SELECT
    	DDATE,
        SALES_SUBSPECIES,
        UNIT,
        REGION_NAME,
        ifNull(PHARMACY_CHAIN, '-') as PHARMACY_CHAIN,
        NUMBER_OF_ANALYTICAL_ACCOUNT,
        MANAGER,
        SUM_SNDS,
        SUM_PROFIT,
        SUM_PROFIT_NO_KSP,
        SUM_COST_NONDS,
        SUM_COST_NONDS_NO_KSP,
        SUM_COST_SNDS_NO_KSP,
        SIGN_I,
        FULL_SIGN
    FROM
    	SALES_ALL_OTHER_UNITS
'''

QUERY_TRUNCATE_FACT_I_KP = 'ALTER TABLE click.FACT_KP_I_NOI DELETE WHERE DDATE >= today() - 7'

QUERY_INSERT_FACT_I_KP = """
    INSERT INTO click.FACT_KP_I_NOI
    WITH
    SALES_KP_WITH_I AS
    (
    SELECT 
        DDATE AS DDATE,
        SALES_SUBSPECIES AS SALES_SUBSPECIES,
        ROUND(SUM(SUM_SNDS), 2) AS SUM_SNDS,
        ROUND(SUM(SUM_PROFIT), 2) AS SUM_PROFIT,
        ROUND(SUM(SUM_PROFIT_NO_KSP), 2) AS SUM_PROFIT_NO_KSP,
        ROUND(SUM(SUM_COST), 2) AS SUM_COST_NONDS,
        ROUND(SUM(SUM_COST_NONDS_NO_KSP), 2) AS SUM_COST_NONDS_NO_KSP,
        ROUND(SUM(SUM_COST_SNDS_NO_KSP), 2) AS SUM_COST_SNDS_NO_KSP
    FROM
        opt_prod.OPT_BASE_FACT_TABLE obft 
    WHERE 
        SALES_SUBSPECIES IN (
                        'КПЦ',
                        'КПЮ',
                        'ДПП'
                        )
    GROUP BY
        1, 2
    ),
    -- Продажи только И
    SALES_KP_ONLY_I AS 
    (
    SELECT 
        DDATE AS DDATE,
        SALES_SUBSPECIES  AS SALES_SUBSPECIES,
        ROUND(SUM(SUM_SALES_SNDS), 2) AS SUM_SNDS,
        ROUND(SUM(SUM_PROFIT), 2) AS SUM_PROFIT,
        ROUND(SUM_PROFIT - SUM_KSP, 2) AS SUM_PROFIT_NO_KSP,
        ROUND(SUM(SSnonNDS), 2) AS SUM_COST_NONDS,
        ROUND(SUM_COST_NONDS + SUM_KSP, 2) AS SUM_COST_NONDS_NO_KSP,
        ROUND(SUM(SSsNDS), 2) AS SUM_COST_SNDS_NO_KSP,
        ROUND(SUM(SUM_KSP), 2) AS SUM_KSP,
        'И' as SIGN_I,
        concat(SALES_SUBSPECIES, ' ', SIGN_I) AS FULL_SIGN
    FROM
        click.STM_OPT_TABLE sot 
    WHERE 
        SALES_SUBSPECIES IN (
                        'КПЦ',
                        'КПЮ',
                        'ДПП'
                        )
    GROUP BY
        1, 2, 10
    ),
    -- Рассчетный СТЕ Общие - И
    SUM_SALES_GENERAL_MINUS_I AS
    (
    SELECT 
        DDATE,
        SALES_SUBSPECIES,
        ROUND(
            IF(
                minus(skwi.SUM_SNDS, skni.SUM_SNDS) IS NULL,
                skwi.SUM_SNDS,
                minus(skwi.SUM_SNDS, skni.SUM_SNDS)
            ),
           2
        ) AS SUM_SNDS,
        ROUND(
            IF(
                minus(skwi.SUM_PROFIT, skni.SUM_PROFIT) IS NULL,
                skwi.SUM_PROFIT,
                minus(skwi.SUM_PROFIT, skni.SUM_PROFIT)
            ), 
           2
        ) AS SUM_PROFIT,
        ROUND(
            IF(
                minus(skwi.SUM_PROFIT_NO_KSP, skni.SUM_PROFIT_NO_KSP) IS NULL,
                skwi.SUM_PROFIT_NO_KSP,
                minus(skwi.SUM_PROFIT_NO_KSP, skni.SUM_PROFIT_NO_KSP)
            ), 
           2
        ) AS SUM_PROFIT_NO_KSP,
        ROUND(
            IF(
                minus(skwi.SUM_COST_NONDS, skni.SUM_COST_NONDS) IS NULL,
                skwi.SUM_COST_NONDS,
                minus(skwi.SUM_COST_NONDS, skni.SUM_COST_NONDS)
            ),
          2
        ) AS SUM_COST_NONDS,
        ROUND(
            IF(
                minus(skwi.SUM_COST_NONDS_NO_KSP, skni.SUM_COST_NONDS_NO_KSP) IS NULL,
                skwi.SUM_COST_NONDS_NO_KSP,
                minus(skwi.SUM_COST_NONDS_NO_KSP, skni.SUM_COST_NONDS_NO_KSP)
            ),
          2
        ) AS SUM_COST_NONDS_NO_KSP,
        ROUND(
            IF(
                minus(skwi.SUM_COST_SNDS_NO_KSP, skni.SUM_COST_SNDS_NO_KSP) IS NULL,
                skwi.SUM_COST_SNDS_NO_KSP,
                minus(skwi.SUM_COST_SNDS_NO_KSP, skni.SUM_COST_SNDS_NO_KSP)
            ),
          2
        ) AS SUM_COST_SNDS_NO_KSP,
        'без И' as SIGN_I,
        concat(SALES_SUBSPECIES, ' ', SIGN_I) AS FULL_SIGN
    FROM 
        SALES_KP_WITH_I skwi
    LEFT JOIN 
        SALES_KP_ONLY_I skni ON skwi.DDATE = skni.DDATE AND  skwi.SALES_SUBSPECIES = skni.SALES_SUBSPECIES
    )
    -- Выводим (Общие - И) с признаком 'noI' и отдельно И с признаком 'I'
    SELECT
        DDATE,
        SALES_SUBSPECIES,
        SUM_SNDS,
        SUM_PROFIT,
        SUM_PROFIT_NO_KSP,
        SUM_COST_NONDS,
        SUM_COST_NONDS_NO_KSP,
        SUM_COST_SNDS_NO_KSP,
        SIGN_I,
        FULL_SIGN
    FROM
        SUM_SALES_GENERAL_MINUS_I
    UNION ALL
    SELECT
        DDATE,
        SALES_SUBSPECIES,
        SUM_SNDS,
        SUM_PROFIT,
        SUM_PROFIT_NO_KSP,
        SUM_COST_NONDS,
        SUM_COST_NONDS_NO_KSP,
        SUM_COST_SNDS_NO_KSP,
        SIGN_I,
        FULL_SIGN
    FROM
        SALES_KP_ONLY_I
"""

# -----------------------------------------------------------
# ПРОВЕРКА: есть ли данные за вчера в SALES_daily
def check_sales_daily_not_empty():
    '''Чекаем sales_daily актальность'''

    client = create_clickhouse_connect()

    result = client.query("""
        SELECT count()
        FROM click.SALES_daily
        WHERE DDATE = today() - 1
    """).result_rows[0][0]

    if result == 0:
        raise ValueError("В SALES_daily нет данных за вчера")

    print(f"Данные за вчера есть: {result} строк")

# -----------------------------------------------------------
# ПРОВЕРКА: объём данных за последние 7 дней
def check_sales_daily_volume():
    client = create_clickhouse_connect()

    result = client.query("""
        SELECT count()
        FROM click.SALES_daily
        WHERE DDATE >= today() - 7
    """).result_rows[0][0]

    if result < 100:
        raise ValueError("Слишком мало строк в SALES_daily за 7 дней")

    print(f"Объём данных за 7 дней: {result}")

# ПРОВЕРКА: витрина после загрузки не пустая
def check_fact_table_not_empty():
    client = create_clickhouse_connect()

    result = client.query("""
        SELECT count()
        FROM click.FACT_KP_I_NOI
        WHERE DDATE >= today() - 7
    """).result_rows[0][0]

    if result == 0:
        raise ValueError("FACT_KP_I_NOI не заполнилась")

    print(f"FACT_KP_I_NOI заполнена: {result} строк")

def update_fact_kp_I():
    client = create_clickhouse_connect()

    start_time = datetime.now()

    try:
        client.query(QUERY_DELETE_7_DAYS)
        client.query(QUERY_INSERT_7_DAYS)

        count_rows = client.query("""
            SELECT 
                COUNT()
            FROM
                click.FACT_KP_I_NOI
            WHERE
                DDATE >= today() - 7
        """).result_rows[0][0]

        log_event(
            client,
            DAG_ID,
            "update_FACT_KP_I_NOI",
            start_time,
            count_rows,
            "SUCCESS"
        )

    except Exception as e:

        log_event(
            client,
            DAG_ID,
            "update_FACT_KP_I_NOI",
            start_time,
            0,
            "FAILED"
        )

        raise e

def update_fact_I_noI():

    client = create_clickhouse_connect()

    client.query(QUERY_TRUNCATE_FACT_I_KP)
    client.query(QUERY_INSERT_FACT_I_KP)


with DAG(
        DAG_ID,
        default_args={
            'owner': 'Vasilchenko_N',
            'email': MAIL_RECIPIENT,
            'email_on_failure': True,
            'sla': timedelta(minutes=40),
            'email_on_retry': False,
            'retries': 2,
            'retry_delay': timedelta(minutes=5),
        },
        description='Обновление таблиц BI-layer слоя для дашбордов 1, 2, 3',
        schedule_interval='30 4 * * *',  # в 7:30 утра запуск
        catchup=False,
        tags=['BI_layer_sales'],
        access_control={
            'opt_role': {'can_read'}
        },
) as dag:

    wait_for_sales_saily = ExternalTaskSensor(
        task_id="waiting_for_sales_daily",
        external_dag_id="SALES_daily", # Наименование дага который нужно дождаться
        external_task_id=None, # Имя таска который нужно дождаться для начала выполнения этого дага
        mode="poke",
        timeout=60 * 60,
        poke_interval=60,
    )

    check_source_not_empty = PythonOperator(
        task_id='check_sales_daily_not_empty',
        python_callable=check_sales_daily_not_empty,
    )
    check_source_volume = PythonOperator(
        task_id='check_sales_daily_volume',
        python_callable=check_sales_daily_volume,
    )
    check_fact_integrity = PythonOperator(
        task_id='check_fact_table_not_empty',
        python_callable=check_fact_table_not_empty,
    )
    update_table_fact = PythonOperator(
        task_id='update_table_FACT_I_KP',
        python_callable=update_fact_kp_I,
    )

    update_I_noI = PythonOperator(
        task_id='update_I_noI_for_compare_sales_periods',
        python_callable=update_fact_I_noI,
    )

    check_data_fresh = PythonOperator(
        task_id="check_fresh_data",
        python_callable=check_data_fresh,
    )

    (
        wait_for_sales_saily
        >> check_source_not_empty
        >> check_source_volume
        >> update_table_fact
        >> update_I_noI
        >> check_fact_integrity
        >> check_data_fresh
    )


