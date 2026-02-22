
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
