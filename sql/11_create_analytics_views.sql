
-- =====================================================
-- E-COMMERCE DATA WAREHOUSE
-- ANALYTICS VIEWS
-- PostgreSQL 16
-- =====================================================


-- =====================================================
-- 1. MONTHLY SALES
-- Grain: month + order status
-- =====================================================

CREATE OR REPLACE VIEW analytics.vw_monthly_sales AS

WITH item_totals AS (
    SELECT
        order_id,
        COUNT(*) AS item_lines,
        SUM(item_count) AS units_sold,
        SUM(price) AS merchandise_sales,
        SUM(freight_value) AS freight_value,
        SUM(item_total_value) AS item_total
    FROM dw.fact_order_items
    GROUP BY order_id
)

SELECT
    d.year,
    d.month_number,
    d.month_name,
    s.status_code,

    SUM(o.order_count) AS total_orders,

    COUNT(*) FILTER (
        WHERE i.order_id IS NOT NULL
    ) AS orders_with_items,

    COUNT(*) FILTER (
        WHERE i.order_id IS NULL
    ) AS orders_without_items,

    COALESCE(SUM(i.item_lines), 0) AS item_lines,

    COALESCE(SUM(i.units_sold), 0) AS units_sold,

    COALESCE(
        SUM(i.merchandise_sales), 0
    )::NUMERIC(14,2) AS merchandise_sales,

    COALESCE(
        SUM(i.freight_value), 0
    )::NUMERIC(14,2) AS total_freight,

    COALESCE(
        SUM(i.item_total), 0
    )::NUMERIC(14,2) AS merchandise_plus_freight

FROM dw.fact_orders o

JOIN dw.dim_date d
    ON o.order_purchase_date_key = d.date_key

JOIN dw.dim_order_status s
    ON o.status_key = s.status_key

LEFT JOIN item_totals i
    ON o.order_id = i.order_id

GROUP BY
    d.year,
    d.month_number,
    d.month_name,
    s.status_code;


-- =====================================================
-- 2. CATEGORY SALES
-- Grain: month + category + order status
-- =====================================================

CREATE OR REPLACE VIEW analytics.vw_category_sales AS

SELECT
    d.year,
    d.month_number,

    COALESCE(
        NULLIF(TRIM(p.product_category_name_english), ''),
        NULLIF(TRIM(p.product_category_name), ''),
        'Uncategorized'
    ) AS category_name,

    p.product_category_name AS original_category,

    s.status_code,

    COUNT(*) AS item_lines,

    SUM(i.item_count) AS units_sold,

    COUNT(DISTINCT i.order_id) AS total_orders,

    SUM(i.price)::NUMERIC(14,2) AS merchandise_sales,

    SUM(i.freight_value)::NUMERIC(14,2) AS total_freight,

    SUM(i.item_total_value)::NUMERIC(14,2)
        AS merchandise_plus_freight

FROM dw.fact_order_items i

JOIN dw.dim_product p
    ON i.product_key = p.product_key

JOIN dw.dim_date d
    ON i.purchase_date_key = d.date_key

JOIN dw.dim_order_status s
    ON i.status_key = s.status_key

GROUP BY
    d.year,
    d.month_number,
    COALESCE(
        NULLIF(TRIM(p.product_category_name_english), ''),
        NULLIF(TRIM(p.product_category_name), ''),
        'Uncategorized'
    ),
    p.product_category_name,
    s.status_code;


-- =====================================================
-- 3. PAYMENT METHOD ANALYSIS
-- Grain: month + payment method + order status
-- =====================================================

CREATE OR REPLACE VIEW analytics.vw_payment_method_analysis AS

SELECT
    d.year,
    d.month_number,

    pm.payment_type,
    pm.payment_method_description,

    s.status_code,

    COUNT(*) AS payment_rows,

    COUNT(DISTINCT p.order_id) AS total_orders,

    SUM(p.payment_count) AS payment_transactions,

    SUM(p.payment_value)::NUMERIC(14,2)
        AS total_payment_value,

    AVG(p.payment_value)::NUMERIC(14,2)
        AS average_payment_value

FROM dw.fact_payments p

JOIN dw.dim_payment_method pm
    ON p.payment_method_key = pm.payment_method_key

JOIN dw.dim_date d
    ON p.purchase_date_key = d.date_key

JOIN dw.dim_order_status s
    ON p.status_key = s.status_key

GROUP BY
    d.year,
    d.month_number,
    pm.payment_type,
    pm.payment_method_description,
    s.status_code;


-- =====================================================
-- 4. DELIVERY PERFORMANCE
-- Grain: one row per delivered order
-- =====================================================

CREATE OR REPLACE VIEW analytics.vw_delivery_performance AS

SELECT
    o.order_id,

    s.status_code,

    d_purchase.full_date AS purchase_date,

    d_carrier.full_date AS carrier_delivery_date,

    d_delivered.full_date AS actual_delivery_date,

    d_estimated.full_date AS estimated_delivery_date,

    (
        d_delivered.full_date - d_purchase.full_date
    ) AS days_to_deliver,

    (
        d_delivered.full_date - d_estimated.full_date
    ) AS days_vs_estimated,

    CASE
        WHEN d_estimated.full_date IS NULL
            THEN 'Unknown estimate'

        WHEN d_delivered.full_date < d_estimated.full_date
            THEN 'Early'

        WHEN d_delivered.full_date = d_estimated.full_date
            THEN 'On Time'

        ELSE 'Late'
    END AS delivery_performance

FROM dw.fact_orders o

JOIN dw.dim_order_status s
    ON o.status_key = s.status_key

JOIN dw.dim_date d_purchase
    ON o.order_purchase_date_key = d_purchase.date_key

LEFT JOIN dw.dim_date d_carrier
    ON o.order_delivered_carrier_date_key = d_carrier.date_key

JOIN dw.dim_date d_delivered
    ON o.order_delivered_customer_date_key = d_delivered.date_key

LEFT JOIN dw.dim_date d_estimated
    ON o.order_estimated_delivery_date_key = d_estimated.date_key

WHERE o.order_delivered_customer_date_key IS NOT NULL;


-- =====================================================
-- 5. MONTHLY REVIEW ANALYSIS
-- Grain: review creation month
-- =====================================================

CREATE OR REPLACE VIEW analytics.vw_monthly_reviews AS

SELECT
    d.year,
    d.month_number,
    d.month_name,

    COUNT(*) AS total_reviews,

    SUM(r.scored_review_count) AS scored_reviews,

    AVG(r.review_score)::NUMERIC(5,2)
        AS average_rating,

    COUNT(*) FILTER (
        WHERE r.review_score = 1
    ) AS rating_1,

    COUNT(*) FILTER (
        WHERE r.review_score = 2
    ) AS rating_2,

    COUNT(*) FILTER (
        WHERE r.review_score = 3
    ) AS rating_3,

    COUNT(*) FILTER (
        WHERE r.review_score = 4
    ) AS rating_4,

    COUNT(*) FILTER (
        WHERE r.review_score = 5
    ) AS rating_5

FROM dw.fact_reviews r

JOIN dw.dim_date d
    ON r.review_creation_date_key = d.date_key

GROUP BY
    d.year,
    d.month_number,
    d.month_name;


-- =====================================================
-- 6. ORDER PAYMENT RECONCILIATION
-- Grain: one row per order
-- =====================================================

CREATE OR REPLACE VIEW analytics.vw_order_payment_reconciliation AS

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
        SUM(payment_value) AS payment_total
    FROM dw.fact_payments
    GROUP BY order_id
)

SELECT
    o.order_id,

    s.status_code,

    (i.order_id IS NOT NULL) AS has_items,

    (p.order_id IS NOT NULL) AS has_payments,

    COALESCE(p.payment_rows, 0) AS payment_rows,

    i.merchandise_sales,

    i.freight_value,

    i.item_total,

    p.payment_total,

    CASE
        WHEN i.order_id IS NULL
         AND p.order_id IS NULL
            THEN NULL

        ELSE
            COALESCE(p.payment_total, 0)
            - COALESCE(i.item_total, 0)
    END::NUMERIC(14,2) AS payment_difference,

    CASE
        WHEN i.order_id IS NULL
         AND p.order_id IS NULL
            THEN 'No items and no payments'

        WHEN i.order_id IS NULL
            THEN 'Payment without items'

        WHEN p.order_id IS NULL
            THEN 'Items without payment'

        WHEN ABS(p.payment_total - i.item_total) <= 1.00
            THEN 'Within R$1 tolerance'

        WHEN p.payment_total > i.item_total
            THEN 'Payment greater'

        ELSE 'Payment lower'
    END AS reconciliation_status

FROM dw.fact_orders o

JOIN dw.dim_order_status s
    ON o.status_key = s.status_key

LEFT JOIN item_totals i
    ON o.order_id = i.order_id

LEFT JOIN payment_totals p
    ON o.order_id = p.order_id;


-- =====================================================
-- 7. VIEW COMMENTS
-- =====================================================

COMMENT ON VIEW analytics.vw_monthly_sales IS
'Monthly sales metrics grouped by order status';

COMMENT ON VIEW analytics.vw_category_sales IS
'Product category sales metrics by month and order status';

COMMENT ON VIEW analytics.vw_payment_method_analysis IS
'Payment transaction analysis by payment method and month';

COMMENT ON VIEW analytics.vw_delivery_performance IS
'Actual delivery duration and estimated delivery performance';

COMMENT ON VIEW analytics.vw_monthly_reviews IS
'Monthly customer review and rating analysis';

COMMENT ON VIEW analytics.vw_order_payment_reconciliation IS
'Order-level comparison between item values and recorded payments';
