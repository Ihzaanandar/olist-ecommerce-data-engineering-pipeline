
-- =====================================================
-- RECONCILIATION: ORDER ITEMS VS PAYMENTS
-- Compare at order_id grain
-- =====================================================

CREATE TEMP TABLE order_reconciliation AS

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
    COALESCE(i.order_id, p.order_id) AS order_id,

    COALESCE(i.merchandise_sales, 0)
        AS merchandise_sales,

    COALESCE(i.freight_value, 0)
        AS freight_value,

    COALESCE(i.item_total, 0)
        AS item_total,

    COALESCE(p.payment_total, 0)
        AS payment_total,

    COALESCE(p.payment_total, 0)
        - COALESCE(i.item_total, 0)
        AS difference

FROM item_totals i

FULL OUTER JOIN payment_totals p
    ON i.order_id = p.order_id;


-- =====================================================
-- 1. OVERALL RECONCILIATION SUMMARY
-- =====================================================

SELECT
    COUNT(*) AS orders_compared,

    COUNT(*) FILTER (
        WHERE ABS(difference) <= 0.01
    ) AS matching_orders,

    COUNT(*) FILTER (
        WHERE difference > 0.01
    ) AS payment_greater_orders,

    COUNT(*) FILTER (
        WHERE difference < -0.01
    ) AS payment_lower_orders,

    SUM(item_total) AS total_items_and_freight,

    SUM(payment_total) AS total_payments,

    SUM(difference) AS total_difference

FROM order_reconciliation;


-- =====================================================
-- 2. TOP 20 ORDERS WITH LARGEST DIFFERENCES
-- =====================================================

SELECT
    order_id,
    merchandise_sales,
    freight_value,
    item_total,
    payment_total,
    difference

FROM order_reconciliation

WHERE ABS(difference) > 0.01

ORDER BY ABS(difference) DESC

LIMIT 20;


-- =====================================================
-- 3. ORDERS WITHOUT ITEMS OR PAYMENTS
-- =====================================================

SELECT
    COUNT(*) FILTER (
        WHERE item_total = 0
    ) AS orders_without_items,

    COUNT(*) FILTER (
        WHERE payment_total = 0
    ) AS orders_without_payments

FROM order_reconciliation;
