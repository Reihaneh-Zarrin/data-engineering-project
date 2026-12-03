USE mohaymen;

-- 1. Total order amount by status
SELECT
    status,
    SUM(amount) AS total_amount
FROM orders
GROUP BY status
ORDER BY status;

-- 2. Total order amount by customer city
SELECT
    c.city,
    SUM(o.amount) AS total_amount
FROM orders o
JOIN customers c
    ON o.customer_id = c.customer_id
GROUP BY c.city
ORDER BY c.city;

-- 3. Total order amount by product and category
SELECT
    p.name AS product_name,
    p.category,
    SUM(o.amount) AS total_amount
FROM orders o
JOIN products p
    ON o.product_id = p.product_id
GROUP BY p.name, p.category
ORDER BY p.name, p.category;
