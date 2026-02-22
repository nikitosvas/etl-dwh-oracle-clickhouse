import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow_clickhouse_plugin.hooks.clickhouse import ClickHouseHook

DAG_ID = "SALES_daily"
mail_recipient = ['analyst@analyst.ru']
ch_hook = ClickHouseHook(clickhouse_conn_id="click")

Q_QUERTY_SALES = """
INSERT INTO click.SALES_daily
SELECT
	ifNull(DEPTS,0) AS DEPTS,
	ifNull(STORAGE,0) AS STORAGE,
	DOC,
	ifNull(DCODE,'Не определён'	) AS DCODE,
	DDATE,
	ifNull(	CUSTOMERS,0) AS CUSTOMERS,
	ifNull(	PAYER,0) AS PAYER,
	MEDS,
	SIMILARS_CODE,
	GOODS_GROUPS,
	ifNull(REGION_CODE,	0) AS REGION_CODE,
	ifNull(	SALES_SUBSPECIES,	'Не определён') AS SALES_SUBSPECIES,
	ifNull(	sum(AMOUNT),0 ::Decimal(38,	4	)) AS AMOUNT,
	ifNull(	sum(SUM_SALE_SNDS),0::Decimal(38,	4	)) AS SUM_SALES_SNDS,
	ifNull(sum(SUM_SALE_NONDS),0::Decimal(38,4)) AS SUM_SALES_NONDS,
	ifNull(	round(toDecimal256(sum(SUM_BUY_SNDS),2),2),0::Decimal(76,2)) AS SUM_COST_SNDS,
	ifNull(	round(toDecimal256(sum(SUM_BUY_SNDS - SUM_BUY_NDS),2),2),0::Decimal(76,2)) AS SUM_COST_NONDS,
	ifNull(round(	sum(SUM_SALE_NONDS) - toDecimal256(sum(SUM_BUY_SNDS - SUM_BUY_NDS),2),2),0::Decimal(76,2)) AS SUM_PROFIT,
	ifNull(round(sum(KSP_BONUS),2),0::Decimal(76,48)) AS KSP_BONUS,
	ifNull(round(sum(SUM_KSP),2),0::Decimal(76,50))AS SUM_KSP,
	REGION_NAME,
	CREATE_DATE,
	ifNull(OSG_MONTH,0	) AS OSG_MONTH,
	ifNull(	OSG_DAY,	0) AS OSG_DAY,
	ifNull(	SERNAME,0) AS SERNAME,
	SERDATE,
	ifNull(DELIVERY_DATE,	toDate('1900-01-01')) AS DELIVERY_DATE,
	STATE_DOC,
	DSTATE,
	ifNull(SUM(AMOUNT_BUY),	0) AS AMOUNT_BUY,
	ifNull(	PROVIDERS,	0) AS PROVIDERS,
	ifNull(	DATE_BUY,	toDate('1900-01-01')) AS DATE_BUY,
	ifNull(DOC_BUY,	0) AS DOC_BUY,
	DSIGN1,
	DTYPE,
	ifNull(CLIENTS_CATEGORIES,	0) AS CLIENTS_CATEGORIES,
	IS_ANALITICAL_SIGNS,
CASE 
  WHEN DTYPE = 1111 THEN toInt64(count(distinct LST))
  ELSE toInt64(count(distinct LST)) * -1
END as RROWS,
ifNull(sum(SUM_BUY_NONDS_NOKSP),0::Decimal(76,2)) AS SUM_COST_NONDS_NONKSP
FROM
	(
		SELECT
			IF(
				DOC.DEPTS = 15
				AND DOC.STORAGE IN (2, 4),
				126,
				DOC.DEPTS
			) AS DEPTS,
			DOC.STORAGE AS STORAGE,
			DOC.DOC AS DOC,
			toDate(DOC.DDATE) AS DDATE,
			DOC.CUSTOMERS AS CUSTOMERS,
			DOC.PAYER AS PAYER,
			ls.MEDS AS MEDS,
			MEDS.SIMILARS_CODE AS SIMILARS_CODE,
			/* Буква, с которой была произведена продажа */
			ifNull(ls.MSTATE, 0) AS GOODS_GROUPS,
			multiIf(
				DOC.STORAGE IN (5, 32, 34)
				AND CUSTOMERS.CLIENTS_CATEGORIES = 7
				AND CUSTOMERS.REGION_ID = 71,
				PAYER.REGION_ID,
				DOC.STORAGE IN (5, 32, 34)
				AND CUSTOMERS.CLIENTS_CATEGORIES = 2
				AND CUSTOMERS.REGION_ID = 71,
				PAYER.REGION_ID,
				(	DOC.STORAGE IN (5, 32, 34, 2, 4)
					OR (DOC.DEPTS = 26 AND DOC.STORAGE = 5)
				)
				AND CUSTOMERS.CLIENTS_CATEGORIES = 2
				AND CUSTOMERS.REGION_ID != 71,
				PAYER.REGION_ID,
				DOC.STORAGE = 33
				AND CUSTOMERS.CLIENTS_CATEGORIES NOT IN (11, 14)
				AND CUSTOMERS.REGION_ID = 71,
				PAYER.REGION_ID,
				DOC.STORAGE IN (33, 41)
				AND CUSTOMERS.CLIENTS_CATEGORIES NOT IN (11, 14	)
				AND CUSTOMERS.REGION_ID != 71,
				PAYER.REGION_ID,
				DOC.STORAGE = 41
				AND CUSTOMERS.CLIENTS_CATEGORIES NOT IN (11, 14)
				AND CUSTOMERS.REGION_ID = 71,
				PAYER.REGION_ID,
				CUSTOMERS.REGION_ID
			) AS REGION_CODE,
			multiIf(DOC.STORAGE IN (5 , 32, 34)
				AND CUSTOMERS.CLIENTS_CATEGORIES = 7
				AND CUSTOMERS.REGION_ID = 71,
				PAYER.REGION_NAME,
				DOC.STORAGE IN (5, 32, 34)
				AND CUSTOMERS.CLIENTS_CATEGORIES = 2
				AND CUSTOMERS.REGION_ID = 71,
				PAYER.REGION_NAME,
				(	DOC.STORAGE IN (5, 32, 34, 2, 4)	OR (DOC.DEPTS = 26 AND DOC.STORAGE = 5))
				AND CUSTOMERS.CLIENTS_CATEGORIES = 2
				AND CUSTOMERS.REGION_ID != 71,
				PAYER.REGION_NAME,
				DOC.STORAGE = 33
				AND CUSTOMERS.CLIENTS_CATEGORIES NOT IN (11, 14)
				AND CUSTOMERS.REGION_ID = 71,
				PAYER.REGION_NAME,
				DOC.STORAGE IN (33, 41)
				AND CUSTOMERS.CLIENTS_CATEGORIES NOT IN (11, 14)
				AND CUSTOMERS.REGION_ID != 71,
				PAYER.REGION_NAME,
				DOC.STORAGE = 41
				AND CUSTOMERS.CLIENTS_CATEGORIES NOT IN (11, 14)
				AND CUSTOMERS.REGION_ID = 71,
				PAYER.REGION_NAME,
				CUSTOMERS.REGION_NAME
			) AS REGION_NAME,
			multiIf(
				(	DOC.STORAGE NOT IN (2, 4, 33, 41)
					AND CUSTOMERS.CLIENTS_CATEGORIES IN (6, 10, 611)
					AND (	NOT (DOC.DEPTS = 26 AND DOC.STORAGE = 5)))
				OR (CUSTOMERS.CLIENTS_CATEGORIES = 11
					AND CUSTOMERS.REGION_ID = 71
					AND CUSTOMERS.CUSTOMERS IN (100550, 121450, 140640, 166941, 50404, 506007)
					AND DOC.DDATE < '2023-12-01'),
				'ККП Ц',
				((DOC.STORAGE IN (2, 4)) OR ((DOC.DEPTS = 26) AND (DOC.STORAGE = 5)))
				AND (CUSTOMERS.CLIENTS_CATEGORIES IN (6, 10, 15, 611)),
                'ККП Ю',
            DOC.STORAGE NOT IN (2, 4)
				AND CUSTOMERS.CLIENTS_CATEGORIES IN (11, 14) AND (
					NOT (DOC.DEPTS = 26	AND DOC.STORAGE = 5))
				AND (	NOT (	CUSTOMERS.CLIENTS_CATEGORIES = 11
						AND CUSTOMERS.REGION_ID = 71
						AND CUSTOMERS.CUSTOMERS IN (100550, 121450, 140640, 166941, 50404, 506007)
						AND (DOC.DDATE < '2023-12-01'))),
				'Реализация Тула',
				(	(DOC.STORAGE IN (2, 4))
					OR (DOC.DEPTS = 26 AND DOC.STORAGE = 5))
				AND CUSTOMERS.CLIENTS_CATEGORIES IN (11, 14),
                'Реализация Краснодар',
                /*(DOC.STORAGE != 2) OR (DOC.STORAGE != 4) AND (CUSTOMERS.CLIENTS_CATEGORIES = 15) AND (NOT ((DOC.DEPTS = 26) AND (DOC.STORAGE = 5))) изменила 9 января 2025*/
                ((DOC.STORAGE NOT IN (2, 4))
                AND (CUSTOMERS.CLIENTS_CATEGORIES = 15)
                AND (NOT ((DOC.DEPTS = 26)
                AND (DOC.STORAGE = 5))))
                /*с января 2025г канал 21, который всегда был Лог продажи - переходит в Дистрибьцию, а для Лог услуг создается канал 23*/
                OR ((CUSTOMERS.CLIENTS_CATEGORIES = 21)
                AND (DOC.DDATE >= '2025-01-01')),
				'Д продажи',
				DOC.STORAGE IN (5, 32, 34)
				AND CUSTOMERS.CLIENTS_CATEGORIES = 7
				AND CUSTOMERS.REGION_ID = 71,
				'Департамент (МЗ)',
				DOC.STORAGE IN (5, 32, 34)
				AND CUSTOMERS.CLIENTS_CATEGORIES = 2
				AND CUSTOMERS.REGION_ID = 71,
				'Основные Бюджет ЛС',
				(DOC.STORAGE IN (5, 32, 34, 2, 4)
					OR (DOC.DEPTS = 26	AND DOC.STORAGE = 5))
				AND CUSTOMERS.CLIENTS_CATEGORIES = 2
				AND CUSTOMERS.REGION_ID != 71,
				'Бюджет лекарственных средств в прочих регионах',
				DOC.STORAGE = 33
				AND CUSTOMERS.CLIENTS_CATEGORIES NOT IN (11, 14)
				AND CUSTOMERS.REGION_ID = 71,
				'Бюджет медоборудования Тула',
				DOC.STORAGE IN (33, 41)
				AND CUSTOMERS.CLIENTS_CATEGORIES NOT IN (11, 14)
				AND CUSTOMERS.REGION_ID != 71,
				'Бюджет медоборудования и химреактивов в прочих регионах',
				DOC.STORAGE = 41
				AND CUSTOMERS.CLIENTS_CATEGORIES NOT IN (11, 14)
				AND CUSTOMERS.REGION_ID = 71,
				'Бюджет химреактивов Тула',
                /*CUSTOMERS.CLIENTS_CATEGORIES = 21 изменила 09 января 2025*/ ((CUSTOMERS.CLIENTS_CATEGORIES = 21)
                AND (DOC.DDATE < '2025-01-01')) OR (CUSTOMERS.CLIENTS_CATEGORIES = 23),
                'ПЛО',
				CUSTOMERS.CLIENTS_CATEGORIES = 22,
				'Продажи ф',
				'Не определён'
			) AS SALES_SUBSPECIES,
			IF(	DOC.DTYPE = 1111,ls.AMOUNT,-ls.AMOUNT) AS AMOUNT,
			round(IF(	DOC.DTYPE = 1111,ls.SUM1,-ifNull(ls.SUM4,0)),2) AS SUM_SALE_SNDS,
			round(IF(	DOC.DTYPE = 1111,ls.SUM1 - ls.SUM2,-(ifNull(ls.SUM4,0) - ifNull(ls.SUM5,0))) ,2) AS SUM_SALE_NONDS,IF(DOC.DTYPE = 1111,ls.AMOUNT * (toDecimal256(
						li.PRICE1 * 100,40) / (100 + ifNull(li.PRICE8,0))),-(ls.AMOUNT * (toDecimal256(ifNull(ls.PRICE1,0) * 100,40) / (100 + ifNull(ls.PRICE8,0))))
			) AS SUM_BUY_SNDS,
			multiIf(DOC.DTYPE = 1111,ls.AMOUNT * (toDecimal256(li.PRICE1 * ifNull(li.NDS,0),40) / (100 + ifNull(li.NDS,	0))),-toDecimal256(ifNull(ls.SUM3,0),	44)
			) AS SUM_BUY_NDS,
			((ls.AMOUNT * (	toDecimal256(li.PRICE1 * 100,40) / (ifNull(li.PRICE8,0) + 100))) * REG_IN.KSP_BONUS	) / (100 + REG_IN.KSP_BONUS) AS KSP_BONUS,
			((ls.AMOUNT * toDecimal256(li.PRICE1,40)) * ifNull(li.PRICE8,	0)) / (100 + ifNull(li.PRICE8,0)) AS SUM_KSP,
			toDateTime(DOC.CREATE_DATE) AS CREATE_DATE,
			ROUND(date_diff(MONTH,DOC.DDATE,s.SERDATE2)) AS OSG_MONTH,
			ROUND(date_diff(DAY,DOC.DDATE,s.SERDATE2)) AS OSG_DAY,
			s.SERNAME AS SERNAME,
			s.SERDATE2 AS SERDATE,
			DOC.DCODE AS DCODE,
			DOC.DDATE1 AS DELIVERY_DATE,
			multiIf(
				DOC.DSTATE = 22222,
				'Экспорт на склад',
				DOC.DSTATE = 3333,
				'В экспедиции',
				DOC.DSTATE = 44444,
				'Доставка',
				DOC.DSTATE = 55555,
				'Закрыта',
				DOC.DSTATE = 66666,
				'Оприходована',
				'Прочее'
			) AS STATE_DOC,
			DOC.DSTATE AS DSTATE,
			li.AMOUNT AS AMOUNT_BUY,
			di.CUSTOMERS AS PROVIDERS,
			di.DDATE AS DATE_BUY,
			di.DOC AS DOC_BUY,
			DOC.DSIGN1 AS DSIGN1,
			DOC.DTYPE AS DTYPE,
			CUSTOMERS.CLIENTS_CATEGORIES AS CLIENTS_CATEGORIES,
			ifNull(ls.ANALITICAL_SIGNS, 0) AS IS_ANALITICAL_SIGNS,
			ls.LST as LST,
			multiIf(DOC.DTYPE = 1111,ls.AMOUNT *li.PRICE3 ,-(ls.AMOUNT *ls.PRICE3)) AS SUM_BUY_NONDS_NOKSP
		FROM
			(
				SELECT
					DOC,
					MEDS,
					AMOUNT,
					PRICE1,
					PRICE3,
					PRICE8,
					PRICE7,
					PRICE4,
					SUM1,
					SUM2,
					SUM3,
					SUM4,
					SUM5,
					LSIGN4,
					PARENT_REG_IN,
					SERIES,
					MSTATE,
					ANALITICAL_SIGNS,
					LST
				FROM
					click.BI_LST FINAL
			) AS ls
		INNER JOIN (
				SELECT
					DOC,
					DPARENT,
					DTYPE,
					DSTATE,
					DSIGN1,
					DEPTS,
					STORAGE,
					CUSTOMERS,
					PAYER,
					DDATE,
					CREATE_DATE,
					DDATE1,
					DCODE
				FROM
					click.BI_DOC
			) AS DOC ON ls.DOC = DOC.DOC
		LEFT JOIN (
				SELECT
					CUSTOMERS,
					FULL_NAME,
					REGION_ID,
					REGION_NAME,
					OWNER_FIRM
				FROM
					click.BI_CUSTOMERS
				/*WHERE
					ifNull(OWNER_FIRM,0) = 0*/) 
					AS PAYER ON	PAYER.CUSTOMERS = DOC.PAYER
		LEFT JOIN (
				SELECT
					CUSTOMERS,
					FULL_NAME,
					REGION_ID,
					REGION_NAME,
					OWNER_FIRM,
					CLIENTS_CATEGORIES
				FROM
					click.BI_CUSTOMERS
				/*WHERE
					ifNull(
						OWNER_FIRM,
						0
					) = 0*/
			) AS CUSTOMERS ON
			CUSTOMERS.CUSTOMERS = DOC.CUSTOMERS
		LEFT JOIN (
				SELECT
					REG_IN,
					LST,
					KSP_BONUS
				FROM
					click.BI_REG_IN
			) AS REG_IN ON
			REG_IN.REG_IN = IF(
				ifNull(
					DOC.DPARENT,
					0
				) = 0,
				ls.LSIGN4,
				ls.PARENT_REG_IN
			)
		LEFT JOIN (
				SELECT
					LST,
					PRICE1,
					PRICE3,
					PRICE8,
					DOC,
					NDS,
					AMOUNT
				FROM
					click.BI_LST FINAL
			) AS li ON
			li.LST = REG_IN.LST
		LEFT JOIN (
				SELECT
					DOC,
					CUSTOMERS,
					DDATE
				FROM
					click.BI_DOC
			) AS di ON
			li.DOC = di.DOC
		LEFT JOIN click.BI_SERIES AS s ON
			ls.SERIES = s.SERIES
		LEFT JOIN (
				SELECT
					MEDS,
					SIMILARS_CODE
				FROM
					click.BI_MEDS
			) AS MEDS ON
			MEDS.MEDS = ls.MEDS
		WHERE
			DOC.DTYPE IN (1111, 1212)
             AND ((ifNull(PAYER.OWNER_FIRM, 0) = 0) OR (PAYER.FULL_NAME in ('ООО "Аптека №120"','ООО "Экофарм"') AND (DOC.DDATE < '2024-10-01'))) 
  AND ((ifNull(CUSTOMERS.OWNER_FIRM, 0) = 0) OR (CUSTOMERS.FULL_NAME in ('ООО "Аптека №120"','ООО "Экофарм"') AND (DOC.DDATE < '2024-10-01'))) 
			AND DOC.DSTATE IN (3333, 44444, 55555, 22222, 66666)
			AND DOC.DEPTS IN (15, 25, 23, 20, 10, 26,17,16,66,54,12,57,56)
            AND DOC.STORAGE not in (19, 20)
			AND ((	DOC.DTYPE = 1212 AND DOC.DSIGN1 = 9789	)
				OR (DOC.DTYPE = 1111 AND DOC.DSIGN1 NOT IN (67676, 78787, 98989, 45453)))
			------Здесь ставим дату, по которой грузим отчет 90 дней
			AND (	DOC.DDATE >= date_sub(DAY,90,	today()) AND DOC.DDATE <= today())
	--AND (	DOC.DDATE >='2025-01-01' AND DOC.DDATE <= '2025-05-01')			
			--AND (	DOC.DDATE >= '2024-10-01' AND DOC.DDATE <= '2024-10-02')
			--AND DOC = '11234456'
			AND (CUSTOMERS.CLIENTS_CATEGORIES = 13)
			)
	)
GROUP BY
	DEPTS,
	STORAGE,
	DOC,
	DDATE,
	CUSTOMERS,
	PAYER,
	MEDS,
	SIMILARS_CODE,
	GOODS_GROUPS,
	REGION_CODE,
	SALES_SUBSPECIES,
	REGION_NAME,
	CREATE_DATE,
	OSG_MONTH,
	OSG_DAY,
	SERNAME,
	SERDATE,
	DCODE,
	DELIVERY_DATE,
	STATE_DOC,
	DSTATE,
	PROVIDERS,
	DATE_BUY,
	DOC_BUY,
	DSIGN1,
	DTYPE,
	CLIENTS_CATEGORIES,
	IS_ANALITICAL_SIGNS
"""

# ТРАНКЕЙТИТЬ ЭТУ ТАБЛИЦУ НЕЛЬЗЯ ! С 2025-02-01 данные стали собираться по НОВОЙ ЛОГИКЕ.
# Алгоритм на НОВУЮ ЛОГИКУ рассчитывает автоматически уже С 2025-07-01

STM_OPT_TABLE_INSERT = '''
INSERT INTO click.STM_OPT_TABLE
WITH
STM_OPT_TABLE A
(
	WITH
	STM_CUSTOMERS AS (
	    SELECT 
	    	DISTINCT 
	    	DDATE,
	    	CUSTOMERS,
	    	Promotion,
	    	Sign,
	    	INN
	    FROM 
	    	(
		    	SELECT
		        arrayJoin(arrayMap(
		            x -> toDate(x),
		            range(toUInt32(STM_CUSTOMERS.DATE_START),
		            toUInt32(if(
		                STM_CUSTOMERS.DATE_END > (today() + toIntervalYear(1)),
		                today() + toIntervalYear(1),
		                STM_CUSTOMERS.DATE_END
		            )) + 1,
		            1
		        ))) AS DDATE,
		        STM_CUSTOMERS.CUSTOMERS AS CUSTOMERS,
		        STM_CUSTOMERS.Promotion AS Promotion,
		        multiIf(STM_CUSTOMERS.Sign = 1, 'Да', 'Нет') AS Sign,
		        STM_CUSTOMERS.INN AS INN
		    FROM (
		        SELECT
		            STM_CUSTOMERS.Date_start AS DATE_START,
		            STM_CUSTOMERS.Date_end AS DATE_END,
		            CUSTOMERS.CUSTOMERS AS CUSTOMERS,
		            STM_CUSTOMERS.Promotion AS Promotion,
		            STM_CUSTOMERS.Sign AS Sign,
		            STM_CUSTOMERS.INN AS INN
		        FROM click.STM_OPT_Customers_table AS STM_CUSTOMERS
		        INNER JOIN click.BI_CUSTOMERS AS CUSTOMERS ON
		            CUSTOMERS.INN = STM_CUSTOMERS.INN
		    ) AS STM_CUSTOMERS
	    )
	),
	STM_MEDS AS (
	-- Чтобы не образовывались дубли
		SELECT DISTINCT 
			DDATE,
	        MEDS,
	        MED_NAME,
	        CONCERN_NAME,
	        STM,
	        VITAL_MED
	    FROM (
	        SELECT
	            arrayJoin(arrayMap(
	                x -> toDate(x),
	                range(toUInt32(MEDS.DATE_START),
	                toUInt32(if(
	                    MEDS.DATE_END > (today() + toIntervalYear(1)),
	                    today() + toIntervalYear(1),
	                    MEDS.DATE_END)
	                ),
	                1
	            ))) AS DDATE,
	            MEDS.MEDS AS MEDS,
	            MEDS.MED_NAME AS MED_NAME,
	            MEDS.CONCERN_NAME AS CONCERN_NAME,
	            MEDS.STM AS STM,
	            MEDS.VITAL_MED as VITAL_MED
	        FROM (
	            SELECT
	                MEDS,
	                MED_NAME,
	                CONCERN_NAME,
	                STM,
	                VITAL_MED,
	                assumeNotNull(if(
	                    (CREATE_DATE IS NULL)
	                    OR (CREATE_DATE < toDate('2022-01-01')),
	                    toDate('2022-01-01'),
	                    toDate(CREATE_DATE)
	                )) AS DATE_START,
	                toDate('2024-04-5') AS DATE_END
	            FROM click.BI_MEDS
	            WHERE
	                STM LIKE 'СТМ%'
	                AND CREATE_DATE < toDate('2024-04-5')
	            UNION DISTINCT
	            SELECT
	                MEDS.MEDS,
	                MEDS.MED_NAME,
	                MEDS.CONCERN_NAME,
	                MEDS.STM,
	                MEDS.VITAL_MED,
	                if(
	                    MEDS.STM ILIKE 'СТМ%'
	                    AND IRIS_MEDS.Date_start < toDate('2024-04-5'),
	                    toDate('2024-04-5'),
	                    IRIS_MEDS.Date_start
	                ) AS DATE_START,
	                toDate(IRIS_MEDS.Date_end) AS DATE_END
	            FROM click.BI_MEDS AS MEDS
	            INNER JOIN click.STM_OPT_MEDS_table AS IRIS_MEDS ON
	                IRIS_MEDS.MEDS = MEDS.MEDS
	            WHERE
	                NOT (
	                    IRIS_MEDS.Date_end < toDate('2024-04-5')
	                    AND MEDS.STM LIKE 'СТМ%'
	                )
	        ) AS MEDS
	    )
	)
	SELECT
	    SALES.DOC AS DOC,
	    SALES.DDATE AS DDATE,
	    STM_MEDS.MEDS AS MEDS,
	    STM_MEDS.MED_NAME AS MED_NAME,
	     ifNull(STM_MEDS.CONCERN_NAME,'-') AS CONCERN_NAME,
	    STM_MEDS.STM AS STM,
	    SALES.PAYER AS PAYER,
	    CUSTOMERS_PAYER.FULL_NAME AS PAYER_NAME,
	    SALES.CUSTOMERS AS CUSTOMERS,
	    CUSTOMERS_2.FULL_NAME AS CUSTOMERS_NAME,
	    CUSTOMERS_PAYER.PHARMACY_CHAIN AS PHARMACY_CHAIN,
	    SALES.SALES_SUBSPECIES AS SALES_SUBSPECIES,
	    sum(SALES.SUM_COST_SNDS + SALES.SUM_KSP) AS SSsNDS,
	    sum(SALES.SUM_COST_NONDS) AS SSnonNDS,
	    sum(SUM_PROFIT) AS SUM_PROFIT,
	    sum(SUM_SALES_NONDS) AS SUM_SALES_NONDS,
	    sum(SUM_SALES_SNDS) AS SUM_SALES_SNDS,
	    sumIf(SUM_KSP,STM_MEDS.VITAL_MED='ЖВ') AS SUM_KSP,
	    multiIf(SALES.DDATE < toDate('2024-07-01'),
		    (sum((ROYALTY.Royalty / 100) * (SUM_COST_SNDS + SALES.SUM_KSP)) / 120) * 100,
		    (sum((ROYALTY.Royalty / 100) * (SUM_COST_NONDS + SALES.SUM_KSP))))
	    AS Royalty,
	    (sum(STM_CUSTOMERS.Promotion * multiIf(Sign = 'Да', SALES.SUM_COST_NONDS, SALES.SUM_SALES_NONDS))) AS Promotion,
	    STM_CUSTOMERS.Sign AS Sign,
	    STM_CUSTOMERS.INN AS INN,
	    sum(AMOUNT) as AMOUNT,
	    SALES.STORAGE AS STORAGE,
	    STM_MEDS.VITAL_MED as VITAL_MED
	FROM click.BI_SALES_NEW AS SALES
	INNER JOIN STM_CUSTOMERS ON
	    STM_CUSTOMERS.DDATE = SALES.DDATE
	    AND STM_CUSTOMERS.CUSTOMERS = SALES.CUSTOMERS
	INNER JOIN STM_MEDS ON
	    STM_MEDS.DDATE = SALES.DDATE
	    AND STM_MEDS.MEDS = SALES.MEDS
	LEFT ANY JOIN (
	    SELECT
	        DDATE,
	        MEDS,
	        Royalty
	    FROM
	        click.Royalty_table_FLAT_VIEW
	    WHERE
	        DDATE BETWEEN '2023-01-01' AND today()
	) AS ROYALTY
	    ON SALES.MEDS = ROYALTY.MEDS
	    AND SALES.DDATE = ROYALTY.DDATE
	LEFT JOIN (
	    SELECT
	        CUSTOMERS,
	        PHARMACY_CHAIN,
	        FULL_NAME
	    FROM
	        click.BI_CUSTOMERS
	) AS CUSTOMERS_PAYER ON
	    CUSTOMERS_PAYER.CUSTOMERS = SALES.PAYER
	LEFT JOIN (
	    SELECT
	        CUSTOMERS,
	        FULL_NAME
	    FROM
	        click.BI_CUSTOMERS
	) AS CUSTOMERS_2 ON
	    CUSTOMERS_2.CUSTOMERS = SALES.CUSTOMERS
	WHERE
	    SALES.DDATE BETWEEN '2025-07-01' AND today()
	    /*AND DSIGN1 IN (
	        10101,
	        10109,
	        10111,
	        10113
	    )*/
	    AND SALES_SUBSPECIES NOT IN (
	        'Реализация Тула',
	        'Реализация Краснодар',
	        'Продажи ф',
	        'Бюджет'
	    )
	    /*AND STATE_DOC IN (
	        'Доставка',
	        'Закрыта'
	    )*/
	GROUP BY
	    DOC,
	    DDATE,
	    MEDS,
	    MED_NAME,
	    CONCERN_NAME,
	    STM,
	    PAYER,
	    CUSTOMERS,
	    CUSTOMERS_NAME,
	    PAYER_NAME,
	    PHARMACY_CHAIN,
	    SALES_SUBSPECIES,
	    Sign,
	    INN,
	    STORAGE,
	    VITAL_MED
),
-----------------------------------------------------------------------------------------------------------------------------------------------
CROSS_DOC_DELETE AS 
(
	SELECT
	      d.DOC AS DOC
	      --'Транзит' AS MOVE_SIGN
	FROM click.DELIVERIES_TABLE AS d
	LEFT JOIN 
	(
	  	SELECT
	          PROVIDERS,
	          assumeNotNull(IS_CROSS_DOCING_TO_UFO) AS IS_CROSS_DOCING_TO_UFO
         FROM
	         click.PC_PROVIDERS_SIGN_DELIVERIES
	) AS ds 
	     ON ds.PROVIDERS = d.CUSTOMERS /*джоин признаков бесплатных приходов и транзита до 10.2024*/
	WHERE
	    d.DDATE >='2023-01-01'
	    AND STORAGE IN (2,5, 4) 
	    AND ((ds.IS_CROSS_DOCING_TO_UFO = 1 AND d.DDATE < '2024-10-01')
	    OR (d.DELIVERY_SIGNS IN (3005, 3006, 3007) AND d.DDATE >= '2024-10-01')) 
	    AND d.DOC NOT IN 
	    (
	     SELECT
	     	DOC
	     FROM 
	     	click.BI_DOC
	     WHERE DSIGN1 IN (10201,10204,10229,10213)
	    ) /*исключаем приходы для кросс-дока Беллы, Неофарма, Ультрафарма, Облфарма*/
	    AND d.GOODS_GROUPS NOT IN (60) /*исключаем виртуальную букву V*/
	GROUP BY 1
),
----------------------------------------------------------------------------------------------------------------------------------------------------------
MONEY_COST AS 
------------------------------------------------------Стоимость денег для рассчета Компенсации КЗ---------------------------------------------------------
(
	SELECT DISTINCT 
		toStartOfMonth(toDate(DATE_INX)) as DDATE,
		ROUND(
			MIN(mc.MONEY_COST) / 12 
		, 2) / 100 AS MONEY_COST
	FROM 	
		click.MONEY_COST mc 
	ARRAY JOIN range(toUInt32(mc.Date_start), toUInt32(mc.Date_end) + 1) AS DATE_INX
	WHERE
		DDATE <= today()
	GROUP BY 
		1
),
IRIS_ASS AS
(
	SELECT 
		MEDS,
		DATE_UNTIL
	FROM
		click.IRIS_ASSORTIMENT
),
IRIS_CUSTOMERS AS 
(
	SELECT
		INN,
		Date_end
	FROM
		click.STM_OPT_Customers_table
),
KZ_FROM_COMPENSATION_STM_OPT AS 
(
	SELECT
		fc.DDATE AS DDATE,
		fc.DZ AS DZ,
		fc.TZ AS TZ,
		fc.KZ AS KZ,
		fc.SIGN AS SIGN,
		fc.`Month` AS MONTH,
		fcg.AVG_DZ AS AVG_DZ,
		fcg.AVG_TZ AS AVG_TZ,
		fcg.AVG_KZ AS AVG_KZ,
		fcg.COST_NON_NDS AS COST_NON_NDS,
		fcg.COST_S_NDS AS COST_S_NDS,
		fcg.SALES_S_NDS AS SALES_S_NDS,
		toInt64(if(fcg.DAY_MONTH IN (' ', ''), '0', fcg.DAY_MONTH)) AS DAY_MONTH,
		MONEY_COST,
		ROUND(IF(SALES_S_NDS = 0, 0, AVG_DZ / SALES_S_NDS * DAY_MONTH), 0) AS ODZ, -- Оборачиваемость ДЗ - дней
		ROUND(IF(COST_S_NDS = 0, 0, AVG_KZ / COST_S_NDS * DAY_MONTH), 0) AS OKZ, -- Оборачиваемость КЗ - дней
		ROUND(IF(COST_NON_NDS = 0, 0, AVG_TZ / COST_NON_NDS * DAY_MONTH), 0) AS OTZ, -- Оборачиваемость ТЗ - дней
		-- Рассчитываем компенсацию КЗ (далее ее нужно разбить пропорционально продажам)
		ROUND(
			IF(
				(ODZ + OTZ - OKZ) = 0, 
				0,
				IF(
					COST_NON_NDS = 0,
					0,
					(
						(
							AVG_TZ - (COST_NON_NDS / DAY_MONTH * (ROUND(OKZ, 0) - ROUND(ODZ,0)))
						) * MONEY_COST
				  	)
				)
			), 0
		) AS KOMPENSATION_KZ
	FROM 	
		click.FIN_CYCLE fc 
	LEFT JOIN 
		click.FIN_CYCLE_GROUP fcg on fcg.DDATE = fc.DDATE AND fc.SIGN = fcg.SIGN
	LEFT JOIN
		MONEY_COST mc ON mc.DDATE = fc.DDATE
	WHERE
		DDATE >= '2025-07-01'
		AND SIGN = 'СТМ в опт'
		AND MONTH = 'START'
),
TARIF_LOG_USLUGI AS 
(
	SELECT DISTINCT 
		toDate(DATE_TARRIF) as DDATE_TARIFF,
		SALES_SUBSPECIES,
		LOG_USLUGA,
		TARIFF
	FROM 	
		click.STM_OPT_TARIFF_LOG_USLUGI sot
	ARRAY JOIN range(toUInt32(sot.Date_start), toUInt32(sot.Date_end) + 1) AS DATE_TARRIF
	WHERE
		DDATE_TARIFF <= today()
),
SALES_DOC_BUY AS 
(
	SELECT
		DDATE,
		DOC,
		MEDS,
		any(sdb.PROVIDERS) AS PROVIDERS,
		any(bp.PRODUCERS) AS PRODUCERS,
		ROUND(SUM(SUM_KSP), 2) AS SUM_KSP_RETURN
	FROM
		click.SALES_DOC_BUY sdb
	LEFT JOIN
		click.BI_PROVIDERS bp ON bp.PROVIDERS = sdb.PROVIDERS
	WHERE
		DDATE >= '2025-07-01'	
		AND bp.PRODUCERS = 'Да'
	GROUP BY 
		1, 2, 3
),
STM_OPT_SALES_GENERAL AS 
(
 	SELECT 
 		sot.DOC AS DOC,
        sot.DDATE AS DDATE,
        sot.MEDS AS MEDS,
        MED_NAME,
        CONCERN_NAME,
        ifNull(STM, '-') as STM,
        sot.PAYER AS PAYER,
        ifNull(sot.PAYER_NAME, '-') AS PAYER_NAME, -- Имя плательщика
        sot.CUSTOMERS AS CUSTOMERS,
        sot.CUSTOMERS_NAME AS CUSTOMERS_NAME, -- Имя клиента
        INN,
        ifNull(sot.PHARMACY_CHAIN, '-') AS PHARMACY_CHAIN,
        ifNull(sdb.PROVIDERS, 0) AS PROVIDERS,
        ifNull(sdb.PRODUCERS, 'Нет') AS PRODUCERS,
        sot.SALES_SUBSPECIES AS SALES_SUBSPECIES,
        STORAGE,
        ifNull(VITAL_MED, '-') as VITAL_MED,
        Sign,
        SUM(AMOUNT) AS AMOUNT,
        ifNull(ROUND(SUM(SSsNDS), 2), 0) AS SSsNDS,
        ifNull(ROUND(SUM(SSnonNDS), 2), 0) AS SSnonNDS,
        ifNull(ROUND(SSnonNDS + SUM_KSP, 2), 0) AS SSnonNDSnonKSP,
        ifNull(ROUND(SUM(sot.SUM_PROFIT), 2), 0) AS SUM_PROFIT,
        ifNull(ROUND(SUM_PROFIT - SUM_KSP, 2), 0) AS SUM_PROFIT_NO_KSP,
        ifNull(ROUND(SUM(SUM_SALES_NONDS), 2), 0) AS SUM_SALES_NONDS,
        ifNull(ROUND(SUM(SUM_SALES_SNDS), 2), 0) AS SUM_SALES_SNDS,
    	ifNull(ROUND(SUM(SUM_KSP), 2), 0) AS SUM_KSP, -- КСП общая
    	ROUND(sumIf(sot.SUM_KSP, PRODUCERS = 'Да')) AS SUM_KSP_RETURN, -- Сумма КСП транслируемая производителю
        ifNull(TARIFF, 0) AS TARIFF, 
        ifNull(IF(
        	MEDS IN (SELECT MEDS FROM IRIS_ASS WHERE DATE_UNTIL >= today()) OR INN IN (SELECT INN FROM IRIS_CUSTOMERS WHERE Date_end >= today()),
	        IF(
	        	sot.DDATE < '2025-07-01',
	        	0, 
	            AMOUNT * TARIFF
	        ),
	        0
		), 0) AS SUM_LOG_USLUGI, -- Сумма лог услуг (упаковки на тариф)
		ifNull(SUM(Royalty), 0) AS Royalty, -- Сумма роялти
        ifNull(ROUND((SUM_PROFIT_NO_KSP - SUM_LOG_USLUGI + SUM_KSP), 2), 0) AS Promotion -- Продвижение
    FROM
        STM_OPT_TABLE sot 
	LEFT JOIN
		TARIF_LOG_USLUGI tlu ON tlu.DDATE_TARIFF = sot.DDATE AND sot.SALES_SUBSPECIES = tlu.SALES_SUBSPECIES
-- ЕСЛИ ПОНАДОБИТСЯ ДОБАВИТЬ РЕГИОН
--	LEFT JOIN (
--		 SELECT
--		 	CUSTOMERS,
--		 	REGION_ID AS REGION_CODE,
--		 	REGION_NAME
--		 FROM
--			click.BI_CUSTOMERS 
--	) bc ON sot.CUSTOMERS = bc.CUSTOMERS
	LEFT JOIN SALES_DOC_BUY sdb ON sdb.DOC = sot.DOC AND sot.MEDS = sdb.MEDS AND sot.DDATE = sdb.DDATE
    WHERE 
        SALES_SUBSPECIES IN (
                        'ККП Ц',
                        'ККП Ю',
                        'Д продажи',
                        'ПЛО'
                        )
 		AND sot.DOC NOT IN (SELECT DISTINCT DOC FROM CROSS_DOC_DELETE)
 		AND sot.DDATE >= '2025-07-01'
    GROUP BY
        DOC,
	    DDATE,
	    MEDS,
	    MED_NAME,
	    CONCERN_NAME,
	    STM,
	    PAYER,
	    PAYER_NAME,
	    CUSTOMERS,
		CUSTOMERS_NAME,
	    INN,
	    PHARMACY_CHAIN,
	    PROVIDERS,
	    PRODUCERS,
	    SALES_SUBSPECIES,
	    STORAGE,
	    VITAL_MED,
	    Sign,
	    TARIFF
),
STM_OPT_GENERAL_2 AS 
(
	SELECT
		sog.*,
	    ROUND(
	         toFloat64(SUM_SALES_NONDS) / SUM(toFloat64(SUM_SALES_NONDS)) OVER (PARTITION BY toStartOfMonth(sog.DDATE)),
	        8
	    ) AS SHARE_SALES,
	    ifNull(ROUND(KOMPENSATION_KZ * SHARE_SALES, 2), 0) AS KOMPENSATION_KZ_SUM_SHARE
	FROM
		STM_OPT_SALES_GENERAL sog
	LEFT JOIN
		KZ_FROM_COMPENSATION_STM_OPT kfc ON toStartOfMonth(kfc.DDATE) = toStartOfMonth(sog.DDATE) -- Здесь тяну Компенс ФЦ текущего месяца к продажам предыдущего
)
SELECT * FROM STM_OPT_GENERAL_2
'''

# Здесь минимальная проверка на отсутствие данных, остальные вынес в отдельный даг
def check_sales_not_empty():

    result = ch_hook.get_first("""
        SELECT count()
        FROM click.SALES_daily
        WHERE DDATE = today() - 1
    """)

    if result[0] == 0:
        raise ValueError("Sales data missing!")

def BI_SALES_NEW():
    ch_hook.run("ALTER TABLE click.SALES_daily DELETE WHERE DDATE >= date_sub(day, 90, today())")
    ch_hook.run(Q_QUERTY_SALES)

def STM_OPT_TABLE_V2(**kwargs):
    ch_hook.run("ALTER TABLE click.STM_OPT_TABLE DELETE WHERE DDATE >= '2025-07-01'")
    ch_hook.run(STM_OPT_TABLE_INSERT)

def rewrite_table(
        delete_query: str,
        insert_query: str,
) -> None:
    ch_hook = ClickHouseHook(clickhouse_conn_id="click")
    ch_hook.run(delete_query)
    ch_hook.run(insert_query)

default_args = {
    'email': mail_recipient,
    'email_on_failure': True,
    'owner': 'Vasilchenko_N',
    'sla': timedelta(hours=1),
    'retries': 1,
    'retry_delay': timedelta(minutes=10),
}

with DAG(
        dag_id=DAG_ID,
        schedule_interval='0 4 * * *', # В 7 утра запуск
        tags=['SALES'],
        catchup=False,
        default_args=default_args,
) as dag:

    task_BI_SALES_NEW = PythonOperator(
        task_id='BI_SALES_NEW',
        python_callable=BI_SALES_NEW,
    )

    task_STM_OPT_V2_TABLE = PythonOperator(
        task_id='STM_OPT_TABLE_V2',
        python_callable=STM_OPT_TABLE_V2,
    )

    task_check_sales_not_empty = PythonOperator(
        task_id="check_sales_not_empty",
        python_callable=check_sales_not_empty,
    )

    # Устаналиваем порядок запуска
    task_BI_SALES_NEW >> \
    task_STM_OPT_V2_TABLE >> \
    task_check_sales_not_empty
