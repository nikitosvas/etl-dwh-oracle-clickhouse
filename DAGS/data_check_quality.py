import pandas as pd
import clickhouse_connect
from datetime import timedelta, datetime

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

mail_recipient = ['analyst@analyst.ru']

DAG_ID = "check_quality_REG_IN"

client = clickhouse_connect.get_client(
    host='click',
    username='user',
    password='passw',
    port=1111,
    session_id='session_reg',
    connect_timeout=35,
)

# ----------------BI_REG_IN---------------------------------------------------------------------------------------------
# Строки есть в ORACLE, но нету в CLICKHOUSE —---------- ORACLE — CLICKHOUSE --------------------------------------------

CHECK_REG_in_INSERT = '''
         SELECT DISTINCT REG_IN
				  FROM jdbc(
					    'orcl',
					    'orcl',
					    $smth$
					    SELECT *
					    FROM
					        orcl.REG_IN
					    WHERE
					        IN_DATE >= SYSDATE - 181
					    $smth$
					)
					EXCEPT
					SELECT DISTINCT
					    REG_IN
					FROM
					    click.BI_REG_IN
					WHERE 
					     IN_DATE >= today() - 180 
    '''

def INSERT_REG_IN(**kwargs):
    REG_in_INSERT = client.query_df(CHECK_REG_in_INSERT)

    df_oracle_reg_in = pd.DataFrame(REG_in_INSERT)

    if not df_oracle_reg_in.empty:

        df_oracle_reg_in['REG_IN'] = df_oracle_reg_in['REG_IN'].astype('int64')

        reg_in_insert = ','.join(map(str, df_oracle_reg_in['REG_IN'].astype('int64')))

    else:
        print('DF reg_in_insert пуст')
        return

    client.query(f'''
                     Insert into click.BI_REG_IN
                    SELECT *
                    FROM jdbc('orcl','orcl',
                    $smth$
                       select ri.reg_in, ri.lst, ri.parent_lst, ri.primary_lst, ri.meds, ri.series, ri.state rstate, ri.amount,
                              ri.free rfree,  ri.reserve, ri.date_create, ri.marker, ri.ksp_bonus, ri.in_date, ri.depts, ri.storage
                       from orcl.reg_in ri
                    where REG_IN in ({reg_in_insert})
                    $smth$)
                                ''')


# Строки есть в CLICKHOUSE, но нету в ORACLE —------CLICKHOUSE — ORACLE------------------------------------------------

CHECK_REG_in_DELETE = '''
                    SELECT DISTINCT
					    REG_IN
					FROM
					    click.BI_REG_IN
					WHERE 
					     IN_DATE >= today() - 180 
		EXCEPT     
					SELECT DISTINCT REG_IN
				  	FROM jdbc(
					    'orcl',
					    'orcl',
					    $smth$
					    SELECT *
					    FROM
					        orcl.REG_IN
					    WHERE
					        IN_DATE >= SYSDATE - 181
					    $smth$)
    '''


def DELETE_REG_IN(**kwargs):
    
    REG_in_DELETE = client.query_df(CHECK_REG_in_DELETE)

    df_click_reg_in = pd.DataFrame(REG_in_DELETE)

    if not df_click_reg_in.empty:

        df_click_reg_in['REG_IN'] = df_click_reg_in['REG_IN'].astype('int')

        reg_in_delete = [row for row in map(int, df_click_reg_in['REG_IN'])]
    else:
        print('DF reg_in_delete пуст')
        return

    client.query(f'''
                    ALTER TABLE click.BI_REG_IN
                    DELETE
                    WHERE 	REG_IN in ({reg_in_delete})
                ''')

def INSERT_AND_DELETE_REG_IN_YEARS(**kwargs):
    # Отбираем только воскресенье
    today = datetime.today()
    if today.weekday() != 6:  # 6 - воскресенье
        print(f"Сегодня {today.strftime('%A')}, задачи INSERT и DELETE в REG_IN не выполнятся.")
        return

    # Список годов для проверки
    years_check = [2025, 2024, 2023]

    for year in years_check:
        print(f"Проверка данных за {year} год на инсерт")

        # ---ПРОВЕРКА REG_IN, которые есть в ORACLE, но нету в CLICKHOUSE
        # Запрос для проверки данных за конкретный год для инсерта
        CHECK_REG_IN_INSERT_YEAR = f'''
            SELECT DISTINCT REG_IN
            FROM jdbc(
                'orcl',
                'orcl',
                $smth$
                SELECT *
                FROM
                    orcl.REG_IN
                WHERE
                    IN_DATE >= TO_DATE('{year}-01-01', 'YYYY-MM-DD')
                    AND IN_DATE < TO_DATE('{year + 1}-01-01', 'YYYY-MM-DD')
                $smth$)
			EXCEPT 
			 SELECT DISTINCT
                REG_IN
            FROM
                click.BI_REG_IN
            WHERE 
                IN_DATE >= toDate('{year}-01-01', 'YYYY-MM-DD') 
                AND IN_DATE < toDate('{year + 1}-01-01', 'YYYY-MM-DD')
        '''

        df_oracle_reg_in = client.query_df(CHECK_REG_IN_INSERT_YEAR)

        # ---ПРОВЕРКА REG_IN, которые есть в CLICKHOUSE, но нету в ORACLE
        # Запрос для проверки данных за конкретный год для удаления
        CHECK_REG_in_DELETE_YEAR = f'''
                        SELECT DISTINCT
                            REG_IN
                        FROM
                            click.BI_REG_IN
                        WHERE 
                            IN_DATE >= toDate('{year}-01-01','YYYY-MM-DD') 
                            AND IN_DATE < toDate('{year + 1}-01-01','YYYY-MM-DD')
                        EXCEPT     
                        SELECT DISTINCT REG_IN
                        FROM jdbc(
                            'orcl',
                            'orcl',
                            $smth$
                            SELECT *
                            FROM
                                orcl.REG_IN
                            WHERE
                                IN_DATE >= TO_DATE('{year}-01-01', 'YYYY-MM-DD')
                                AND IN_DATE < TO_DATE('{year + 1}-01-01', 'YYYY-MM-DD')
                            $smth$
                        )
                    '''

        df_click_reg_in = client.query_df(CHECK_REG_in_DELETE_YEAR)

        # Заполняем данные из оракла в клик:  
        if not df_oracle_reg_in.empty:
            df_oracle_reg_in['REG_IN'] = df_oracle_reg_in['REG_IN'].astype('int64')
            reg_in_insert = ','.join(map(str, df_oracle_reg_in['REG_IN'].astype('int64')))

            print(f"REG_IN'ы на заливку: {df_oracle_reg_in}.")

            # Заливка данных за текущий год
            client.query(f'''
                        Insert into click.BI_REG_IN
                        SELECT *
                        FROM jdbc('orcl','orcl',
                        $smth$
                           select ri.reg_in, ri.lst, ri.parent_lst, ri.primary_lst, ri.meds, ri.series, ri.state rstate, ri.amount,
                                  ri.free rfree,  ri.reserve, ri.date_create, ri.marker, ri.ksp_bonus, ri.in_date, ri.depts, ri.storage
                           from orcl.reg_in ri
                        where REG_IN in ({reg_in_insert})
                        $smth$)
                                    ''')
        else:
            print(f"DF reg_in_insert на заливку за {year} год пуст.")

        # Удаляем данные в клике, которых уже нет в оракле:
        if not df_click_reg_in.empty:
            df_click_reg_in['REG_IN'] = df_click_reg_in['REG_IN'].astype('int64')
            reg_in_delete = [row for row in map(int, df_click_reg_in['REG_IN'])]

            print(f"REG_IN'ы на удаление: {df_click_reg_in}.")

            # Удаляем данные за текущий год
            client.query(f'''
                    ALTER TABLE click.BI_REG_IN
                    DELETE
                    WHERE REG_IN in ({reg_in_delete})
                ''')
            print(reg_in_delete)
        else:
            print(f"DF reg_in_delete на удаление за {year} год пуст.")

def CHECK_DUPLICATES_REG_IN(**kwargs):

    query = '''
        SELECT count()
        FROM
        (
            SELECT REG_IN, count()
            FROM click.BI_REG_IN
            GROUP BY REG_IN
            HAVING count() > 1
        )
    '''

    duplicates = client.query(query).result_rows[0][0]

    if duplicates > 0:
        raise ValueError(f'Найдены дубли REG_IN: {duplicates}')

    print('Дублей REG_IN нет')


def CHECK_NEGATIVE_AMOUNT_REG_IN(**kwargs):

    query = '''
        SELECT count()
        FROM click.BI_REG_IN
        WHERE AMOUNT < 0
    '''

    negatives = client.query(query).result_rows[0][0]

    if negatives > 0:
        raise ValueError(
            f'Найдены строки с отрицательным количеством: {negatives}'
        )

    print('Отрицательного количества нет')

def CHECK_NULL_KEYS_REG_IN(**kwargs):

    query = '''
        SELECT count()
        FROM click.BI_REG_IN
        WHERE
            REG_IN = 0
            OR MEDS = 0
            OR STORAGE = 0
    '''

    nulls = client.query(query).result_rows[0][0]

    if nulls > 0:
        raise ValueError(
            f'Найдены строки с пустыми ключами: {nulls}'
        )

    print('Пустых ключей нет')


default_args = {
    'email': mail_recipient,
    'email_on_failure': True,
    'owner': 'Vasilchenko_N',
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=3),
}

with DAG(
        dag_id=DAG_ID,
        schedule_interval='53 04 * * *',  # В 7:53 запуск
        tags=['BI_REG_IN', 'REG_OUT', '..OPT'],
        access_control=dict(
            opt_role={'can_read', 'can_edit', 'can_delete'},
        ),
        catchup=False,
        default_args=default_args,
) as dag:

    insert_reg_in = PythonOperator(
        task_id='INSERT_REG_IN',
        python_callable=INSERT_REG_IN,
    )

    delete_reg_in = PythonOperator(
        task_id='DELETE_REG_IN',
        python_callable=DELETE_REG_IN,
    )

    reg_in_years_insert_and_delete = PythonOperator(
        task_id='INSERT_AND_DELETE_REG_IN_YEARS',
        python_callable=INSERT_AND_DELETE_REG_IN_YEARS,
    )

    check_duplicates = PythonOperator(
        task_id='CHECK_DUPLICATES_REG_IN',
        python_callable=CHECK_DUPLICATES_REG_IN,
    )

    check_negative = PythonOperator(
        task_id='CHECK_NEGATIVE_AMOUNT_REG_IN',
        python_callable=CHECK_NEGATIVE_AMOUNT_REG_IN,
    )

    check_nulls = PythonOperator(
        task_id='CHECK_NULL_KEYS_REG_IN',
        python_callable=CHECK_NULL_KEYS_REG_IN,
    )

    insert_reg_in \
    >> delete_reg_in \
    >> reg_in_years_insert_and_delete \
    >> check_duplicates \
    >> check_negative \
    >> check_nulls