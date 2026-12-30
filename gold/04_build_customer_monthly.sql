-- Gold, table 4: what each customer spent per month. Pipeline code for Databricks.
-- Answers need 4: how many customers are new, and how many come back?
--
--     restaurant_silver.fact_orders    --+-->  restaurant_gold.gold_customer_monthly
--     restaurant_silver.dim_customers  --+
--
-- One row is one customer in one month. Completed orders only, so a month in which a customer
-- completed nothing has no row.
-- customer_type is about that month:
--     new        the customer joined in this month
--     returning  the customer joined before this month
-- The same customer is new in one month and returning in the later ones.
-- There is no branch here on purpose: a customer who visits two branches would count twice.
-- order_month is the first day of the month: 2026-11-01 means November 2026.
-- December 2024 and December 2026 are part months. Don't compare them with full months.
--
-- A materialized view: after each run it matches what silver holds then, so a live order that has
-- been completed since the last run is counted, and nothing is counted twice.

CREATE OR REFRESH MATERIALIZED VIEW ws_dbxproject2.restaurant_gold.gold_customer_monthly (
    -- A warning in the pipeline's data quality tab. The row is kept, so no revenue disappears.
    -- It fails for an unknown customer, or one who joined in a later month than the order.
    CONSTRAINT customer_type_known EXPECT (customer_type IS NOT NULL)
)
COMMENT 'Amount spent per customer and month, from completed orders. KES, tax included. New = joined in that month.'
TBLPROPERTIES ('quality' = 'gold')
AS
-- 1. Add up each customer's orders per month.
WITH monthly AS (
    SELECT CAST(date_trunc('MONTH', order_date) AS DATE) AS order_month,
           customer_id,
           SUM(total_amount) AS amount_spent
    FROM ws_dbxproject2.restaurant_silver.fact_orders
    WHERE order_status = 'Completed'
    GROUP BY 1, 2
)

-- 2. Compare the month with the join date. The first order in our data would be the wrong test:
--    the orders start in December 2024, so everyone would look new then.
SELECT monthly.order_month,
       monthly.customer_id,
       customers.join_date,
       CASE WHEN customers.join_date <  monthly.order_month                 THEN 'returning'
            WHEN customers.join_date <= last_day(monthly.order_month)       THEN 'new'
       END AS customer_type,
       CAST(monthly.amount_spent AS DECIMAL(18,2)) AS amount_spent
FROM monthly
LEFT JOIN ws_dbxproject2.restaurant_silver.dim_customers AS customers
       ON customers.customer_id = monthly.customer_id;
