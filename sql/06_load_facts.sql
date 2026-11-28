
-- =====================================================
-- E-COMMERCE DATA WAREHOUSE
-- LOAD FACT TABLES
-- Source : staging + dimensions
-- Target : dw
-- =====================================================

BEGIN;


-- =====================================================
-- 1. FULL REFRESH FACT TABLES
-- =====================================================

TRUNCATE TABLE
    dw.fact_reviews,
    dw.fact_payments,
    dw.fact_order_items,
    dw.fact_orders
RESTART IDENTITY;


-- =====================================================
-- 2. FACT ORDERS
-- Grain: one row per order_id
-- =====================================================

INSERT INTO dw.fact_orders (
    order_id,
    customer_key,
    status_key,
    order_purchase_date_key,
    order_approved_date_key,
    order_delivered_carrier_date_key,
    order_delivered_customer_date_key,
    order_estimated_delivery_date_key,
    order_count
)
SELECT
    o.order_id,
    c.customer_key,
    s.status_key,
    d_purchase.date_key,
    d_approved.date_key,
    d_carrier.date_key,
    d_delivered.date_key,
    d_estimated.date_key,
    1::SMALLINT

FROM staging.orders o

JOIN dw.dim_customer c
    ON o.customer_id = c.customer_id

JOIN dw.dim_order_status s
    ON LOWER(TRIM(o.order_status)) = s.status_code

JOIN dw.dim_date d_purchase
    ON o.order_purchase_timestamp::date = d_purchase.full_date

LEFT JOIN dw.dim_date d_approved
    ON o.order_approved_at::date = d_approved.full_date

LEFT JOIN dw.dim_date d_carrier
    ON o.order_delivered_carrier_date::date = d_carrier.full_date

LEFT JOIN dw.dim_date d_delivered
    ON o.order_delivered_customer_date::date = d_delivered.full_date

LEFT JOIN dw.dim_date d_estimated
    ON o.order_estimated_delivery_date::date = d_estimated.full_date;


-- =====================================================
-- 3. FACT ORDER ITEMS
-- Grain: one row per order_id + order_item_id
-- =====================================================

INSERT INTO dw.fact_order_items (
    order_id,
    order_item_id,
    customer_key,
    product_key,
    seller_key,
    status_key,
    purchase_date_key,
    shipping_limit_date_key,
    price,
    freight_value,
    item_total_value,
    item_count
)
SELECT
    i.order_id,
    i.order_item_id,
    c.customer_key,
    p.product_key,
    sl.seller_key,
    s.status_key,
    d_purchase.date_key,
    d_shipping.date_key,
    i.price,
    i.freight_value,
    i.price + i.freight_value,
    1::SMALLINT

FROM staging.order_items i

JOIN staging.orders o
    ON i.order_id = o.order_id

JOIN dw.dim_customer c
    ON o.customer_id = c.customer_id

JOIN dw.dim_product p
    ON i.product_id = p.product_id

JOIN dw.dim_seller sl
    ON i.seller_id = sl.seller_id

JOIN dw.dim_order_status s
    ON LOWER(TRIM(o.order_status)) = s.status_code

JOIN dw.dim_date d_purchase
    ON o.order_purchase_timestamp::date = d_purchase.full_date

LEFT JOIN dw.dim_date d_shipping
    ON i.shipping_limit_date::date = d_shipping.full_date;


-- =====================================================
-- 4. FACT PAYMENTS
-- Grain: one row per order_id + payment_sequential
-- =====================================================

INSERT INTO dw.fact_payments (
    order_id,
    payment_sequential,
    customer_key,
    status_key,
    payment_method_key,
    purchase_date_key,
    payment_installments,
    payment_value,
    payment_count
)
SELECT
    p.order_id,
    p.payment_sequential,
    c.customer_key,
    s.status_key,
    pm.payment_method_key,
    d_purchase.date_key,
    p.payment_installments,
    p.payment_value,
    1::SMALLINT

FROM staging.order_payments p

JOIN staging.orders o
    ON p.order_id = o.order_id

JOIN dw.dim_customer c
    ON o.customer_id = c.customer_id

JOIN dw.dim_order_status s
    ON LOWER(TRIM(o.order_status)) = s.status_code

JOIN dw.dim_payment_method pm
    ON LOWER(TRIM(p.payment_type)) = pm.payment_type

JOIN dw.dim_date d_purchase
    ON o.order_purchase_timestamp::date = d_purchase.full_date;


-- =====================================================
-- 5. FACT REVIEWS
-- Grain: one row per review_id + order_id
-- =====================================================

INSERT INTO dw.fact_reviews (
    review_id,
    order_id,
    customer_key,
    review_creation_date_key,
    review_answer_date_key,
    review_score,
    review_comment_title,
    review_comment_message,
    review_count,
    scored_review_count
)
SELECT
    r.review_id,
    r.order_id,
    c.customer_key,
    d_creation.date_key,
    d_answer.date_key,
    r.review_score,
    r.review_comment_title,
    r.review_comment_message,
    1::SMALLINT,
    CASE
        WHEN r.review_score IS NOT NULL THEN 1
        ELSE 0
    END::SMALLINT

FROM staging.order_reviews r

JOIN staging.orders o
    ON r.order_id = o.order_id

JOIN dw.dim_customer c
    ON o.customer_id = c.customer_id

LEFT JOIN dw.dim_date d_creation
    ON r.review_creation_date::date = d_creation.full_date

LEFT JOIN dw.dim_date d_answer
    ON r.review_answer_timestamp::date = d_answer.full_date;


-- =====================================================
-- 6. ROW COUNT VALIDATION
-- =====================================================

DO $$
DECLARE
    actual_count BIGINT;
    expected_count BIGINT;
    validation_message TEXT := '';
BEGIN

    -- Fact Orders
    SELECT COUNT(*) INTO actual_count
    FROM dw.fact_orders;

    SELECT COUNT(*) INTO expected_count
    FROM staging.orders;

    IF actual_count <> expected_count THEN
        validation_message := validation_message ||
            FORMAT(
                E'\nFact Orders: expected %s, actual %s',
                expected_count, actual_count
            );
    END IF;


    -- Fact Order Items
    SELECT COUNT(*) INTO actual_count
    FROM dw.fact_order_items;

    SELECT COUNT(*) INTO expected_count
    FROM staging.order_items;

    IF actual_count <> expected_count THEN
        validation_message := validation_message ||
            FORMAT(
                E'\nFact Order Items: expected %s, actual %s',
                expected_count, actual_count
            );
    END IF;


    -- Fact Payments
    SELECT COUNT(*) INTO actual_count
    FROM dw.fact_payments;

    SELECT COUNT(*) INTO expected_count
    FROM staging.order_payments;

    IF actual_count <> expected_count THEN
        validation_message := validation_message ||
            FORMAT(
                E'\nFact Payments: expected %s, actual %s',
                expected_count, actual_count
            );
    END IF;


    -- Fact Reviews
    SELECT COUNT(*) INTO actual_count
    FROM dw.fact_reviews;

    SELECT COUNT(*) INTO expected_count
    FROM staging.order_reviews;

    IF actual_count <> expected_count THEN
        validation_message := validation_message ||
            FORMAT(
                E'\nFact Reviews: expected %s, actual %s',
                expected_count, actual_count
            );
    END IF;


    IF validation_message <> '' THEN
        RAISE EXCEPTION
            'Fact table validation failed:%',
            validation_message;
    END IF;

    RAISE NOTICE
        'All four fact tables passed row count validation.';

END $$;


-- =====================================================
-- 7. COMMIT
-- =====================================================

COMMIT;
