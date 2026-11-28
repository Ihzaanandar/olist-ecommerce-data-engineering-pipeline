
-- =====================================================
-- RECONCILIATION FOLLOW-UP
-- =====================================================

DROP TABLE IF EXISTS order_reconciliation_followup;

CREATE TEMP TABLE order_reconciliation_followup AS

WITH item_totals AS (
    SELECT
        order_id,
        SUM(item_total_value) AS item_total
    FROM dw.fact_order_items
    GROUP BY order_id
),

payment_totals AS (
    SELECT
        order_id,
        COUNT(*) AS payment_rows,
        SUM(payment_value) AS payment_total
    FROM dw.fact_payments
    GROUP BY order_id
)

SELECT
    o.order_id,
    o.order_status,
    i.item_total,
    p.payment_rows,
    p.payment_total,

    (i.order_id IS NOT NULL) AS has_items,
    (p.order_id IS NOT NULL) AS has_payments,

    COALESCE(p.payment_total, 0)
        - COALESCE(i.item_total, 0) AS difference

FROM staging.orders o

LEFT JOIN item_totals i
    ON o.order_id = i.order_id

LEFT JOIN payment_totals p
    ON o.order_id = p.order_id;


-- 1. OVERALL SUMMARY

SELECT
    COUNT(*) AS total_orders,

    COUNT(*) FILTER (
        WHERE NOT has_items
    ) AS orders_without_items,

    COUNT(*) FILTER (
        WHERE NOT has_payments
    ) AS orders_without_payment_rows,

    COUNT(*) FILTER (
        WHERE has_payments
          AND payment_total = 0
    ) AS orders_with_zero_payment,

    COUNT(*) FILTER (
        WHERE has_items
          AND has_payments
          AND ABS(difference) > 1.00
    ) AS mismatches_over_one_real

FROM order_reconciliation_followup;


-- 2. ORDERS WITH MISSING OR ZERO PAYMENT

SELECT
    order_id,
    order_status,
    item_total,
    payment_rows,
    payment_total,
    difference

FROM order_reconciliation_followup

WHERE NOT has_payments
   OR payment_total = 0

ORDER BY order_status, order_id;


-- 3. TOP 20 RECONCILIATION DIFFERENCES

SELECT
    order_id,
    order_status,
    item_total,
    payment_rows,
    payment_total,
    difference

FROM order_reconciliation_followup

WHERE has_items
  AND has_payments
  AND ABS(difference) > 1.00

ORDER BY ABS(difference) DESC

LIMIT 20;
