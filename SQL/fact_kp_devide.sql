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