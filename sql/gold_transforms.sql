-- Gold layer: business-ready aggregates built with SQL.
-- In Databricks, these queries could run as Spark SQL against Delta tables.

DROP TABLE IF EXISTS daily_sales;
CREATE TABLE daily_sales AS
SELECT
    order_date,
    COUNT(*) AS completed_orders,
    SUM(quantity) AS units_sold,
    ROUND(SUM(total_amount), 2) AS revenue_egp
FROM silver_orders
WHERE status = 'completed'
GROUP BY order_date
ORDER BY order_date;

DROP TABLE IF EXISTS customer_sales;
CREATE TABLE customer_sales AS
SELECT
    o.customer_id,
    c.customer_name,
    c.city,
    COUNT(*) AS completed_orders,
    ROUND(SUM(o.total_amount), 2) AS revenue_egp
FROM silver_orders AS o
JOIN silver_customers AS c
  ON c.customer_id = o.customer_id
WHERE o.status = 'completed'
GROUP BY o.customer_id, c.customer_name, c.city
ORDER BY revenue_egp DESC, o.customer_id;

DROP TABLE IF EXISTS product_sales;
CREATE TABLE product_sales AS
SELECT
    product,
    COUNT(*) AS completed_orders,
    SUM(quantity) AS units_sold,
    ROUND(SUM(total_amount), 2) AS revenue_egp
FROM silver_orders
WHERE status = 'completed'
GROUP BY product
ORDER BY revenue_egp DESC, product;
