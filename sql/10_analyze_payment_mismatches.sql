
-- =====================================================
-- ANALYSIS OF PAYMENT MISMATCH PATTERNS
-- =====================================================

DROP TABLE IF EXISTS order_payment_mismatch_analysis;

CREATE TEMP TABLE order_payment_mismatch_analysis AS

WITH item_totals AS (
    SELECT
        order_id,
        SUM(price) AS merchandise_sales,
        SUM(freight_value) AS freight_value,
        SUM(item_total_value) AS item_total
    FROM dw.fact_order_items
    GROUP BY order_id
),

payment_totals AS (
    SELECT
        order_id,
        COUNT(*) AS payment_rows,
        SUM(payment_value) AS payment_total,
        STRING_AGG(
            DISTINCT payment_type,
            ', ' ORDER BY payment_type
        ) AS payment_types
    FROM staging.order_payments
    GROUP BY order_id
)

SELECT
    o.order_id,
    o.order_status,
    i.merchandise_sales,
    i.freight_value,
    i.item_total,
    p.payment_rows,
    p.payment_types,
    p.payment_total,
    COALESCE(p.payment_total, 0)
        - COALESCE(i.item_total, 0) AS difference

FROM staging.orders o

JOIN item_totals i
    ON o.order_id = i.order_id

JOIN payment_totals p
    ON o.order_id = p.order_id;


-- =====================================================
-- 1. MISMATCHES BY PAYMENT METHOD
-- =====================================================

SELECT
    payment_types,

    CASE
        WHEN difference > 1 THEN 'PAYMENT_GREATER'
        ELSE 'PAYMENT_LOWER'
    END AS mismatch_direction,

    COUNT(*) AS affected_orders,

    ROUND(SUM(difference), 2) AS net_difference,

    ROUND(AVG(ABS(difference)), 2) AS average_absolute_difference,

    ROUND(MAX(ABS(difference)), 2) AS maximum_absolute_difference

FROM order_payment_mismatch_analysis

WHERE ABS(difference) > 1

GROUP BY
    payment_types,
    CASE
        WHEN difference > 1 THEN 'PAYMENT_GREATER'
        ELSE 'PAYMENT_LOWER'
    END

ORDER BY affected_orders DESC;


-- =====================================================
-- 2. MISMATCHES BY NUMBER OF PAYMENT ROWS
-- =====================================================

SELECT
    payment_rows,

    COUNT(*) AS affected_orders,

    COUNT(*) FILTER (
        WHERE difference > 1
    ) AS payment_greater,

    COUNT(*) FILTER (
        WHERE difference < -1
    ) AS payment_lower,

    ROUND(SUM(difference), 2) AS net_difference

FROM order_payment_mismatch_analysis

WHERE ABS(difference) > 1

GROUP BY payment_rows

ORDER BY payment_rows;


-- =====================================================
-- 3. TOP 10 LARGEST MISMATCHES
-- =====================================================

SELECT
    order_id,
    order_status,
    merchandise_sales,
    freight_value,
    item_total,
    payment_rows,
    payment_types,
    payment_total,
    ROUND(difference, 2) AS difference

FROM order_payment_mismatch_analysis

WHERE ABS(difference) > 1

ORDER BY ABS(difference) DESC

LIMIT 10;
