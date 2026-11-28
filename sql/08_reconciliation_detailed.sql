
-- =====================================================
-- DETAILED ORDER RECONCILIATION
-- Read-only analysis. No source data is modified.
-- =====================================================

DROP TABLE IF EXISTS order_reconciliation_detail;

CREATE TEMP TABLE order_reconciliation_detail AS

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
        SUM(payment_value) AS payment_total
    FROM dw.fact_payments
    GROUP BY order_id
)

SELECT
    o.order_id,
    o.order_status,

    i.item_total,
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


-- =====================================================
-- 1. SUMMARY WITH TWO TOLERANCE LEVELS
-- =====================================================

SELECT
    COUNT(*) AS total_orders,

    COUNT(*) FILTER (
        WHERE has_items AND has_payments
    ) AS orders_with_items_and_payments,

    COUNT(*) FILTER (
        WHERE has_items
          AND has_payments
          AND ABS(difference) <= 0.01
    ) AS exact_matches,

    COUNT(*) FILTER (
        WHERE has_items
          AND has_payments
          AND ABS(difference) <= 1.00
    ) AS matches_within_one_real,

    COUNT(*) FILTER (
        WHERE has_items
          AND has_payments
          AND difference > 1.00
    ) AS payment_greater_over_one_real,

    COUNT(*) FILTER (
        WHERE has_items
          AND has_payments
          AND difference < -1.00
    ) AS payment_lower_over_one_real,

    COUNT(*) FILTER (
        WHERE NOT has_items
    ) AS orders_without_items,

    COUNT(*) FILTER (
        WHERE NOT has_payments
    ) AS orders_without_payments,

    ROUND(SUM(COALESCE(item_total, 0)), 2)
        AS total_items_and_freight,

    ROUND(SUM(COALESCE(payment_total, 0)), 2)
        AS total_payments,

    ROUND(SUM(difference), 2)
        AS total_difference

FROM order_reconciliation_detail;


-- =====================================================
-- 2. MISSING DATA GROUPED BY ORDER STATUS
-- =====================================================

SELECT
    order_status,

    COUNT(*) AS total_orders,

    COUNT(*) FILTER (
        WHERE NOT has_items
    ) AS orders_without_items,

    COUNT(*) FILTER (
        WHERE NOT has_payments
    ) AS orders_without_payments,

    COUNT(*) FILTER (
        WHERE has_items
          AND has_payments
          AND ABS(difference) > 1.00
    ) AS mismatches_over_one_real,

    ROUND(
        SUM(payment_total) FILTER (
            WHERE NOT has_items
        ),
        2
    ) AS payments_without_items,

    ROUND(
        SUM(item_total) FILTER (
            WHERE NOT has_payments
        ),
        2
    ) AS items_without_payments

FROM order_reconciliation_detail

GROUP BY order_status
ORDER BY order_status;


-- =====================================================
-- 3. ORDERS WITHOUT PAYMENTS
-- =====================================================

SELECT
    order_id,
    order_status,
    item_total,
    payment_total,
    difference

FROM order_reconciliation_detail

WHERE NOT has_payments

ORDER BY order_status, order_id;


-- =====================================================
-- 4. TOP 20 LARGEST DIFFERENCES
-- Only orders with both items and payments
-- =====================================================

SELECT
    order_id,
    order_status,
    ROUND(item_total, 2) AS item_total,
    ROUND(payment_total, 2) AS payment_total,
    ROUND(difference, 2) AS difference

FROM order_reconciliation_detail

WHERE has_items
  AND has_payments
  AND ABS(difference) > 1.00

ORDER BY ABS(difference) DESC

LIMIT 20;
