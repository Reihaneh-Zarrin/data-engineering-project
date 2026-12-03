USE mohaymen;

-- 1. Check total number of final orders
SELECT COUNT(*) AS total_orders
FROM orders;

-- 2. Check duplicate order IDs
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT order_id) AS unique_orders
FROM orders;

-- 3. Check orders with invalid customer references
SELECT COUNT(*) AS invalid_customer_references
FROM orders o
LEFT JOIN customers c
    ON o.customer_id = c.customer_id
WHERE c.customer_id IS NULL;

-- 4. Check orders with invalid product references
SELECT COUNT(*) AS invalid_product_references
FROM orders o
LEFT JOIN products p
    ON o.product_id = p.product_id
WHERE p.product_id IS NULL;

-- 5. Calculate total order amount
SELECT SUM(amount) AS total_order_amount
FROM orders;
