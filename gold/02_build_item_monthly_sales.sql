-- Gold, table 2: sales per item, branch and month. Pipeline code for Databricks.
-- Answers need 2: which items, combos and categories sell best at each branch?
--
--     restaurant_silver.fact_order_items  --+
--     restaurant_silver.fact_orders       --+-->  restaurant_gold.gold_item_monthly_sales
--     restaurant_silver.dim_branches      --+
--     restaurant_silver.dim_menu_items    --+
--
-- One row is one item, at one branch, in one month. All sizes of an item count together.
-- Completed orders only, so an item that a branch didn't sell in a month has no row.
-- order_month is the first day of the month: 2026-11-01 means November 2026.
-- December 2024 and December 2026 are part months. Don't compare them with full months.
--
-- A materialized view: after each run it matches what silver holds then, so a live order that has
-- been completed since the last run is counted, and nothing is counted twice.

CREATE OR REFRESH MATERIALIZED VIEW ws_dbxproject2.restaurant_gold.gold_item_monthly_sales (
    -- Warnings in the pipeline's data quality tab. The row is kept, so no sales disappear.
    CONSTRAINT item_found   EXPECT (item_name IS NOT NULL),
    CONSTRAINT branch_found EXPECT (branch_name IS NOT NULL)
)
COMMENT 'Quantity sold and revenue per item, branch and month, from completed orders. KES, tax included.'
TBLPROPERTIES ('quality' = 'gold')
AS
-- 1. Add up the order lines. A line has no date, branch or status of its own. Its order has them.
WITH monthly AS (
    SELECT CAST(date_trunc('MONTH', orders.order_date) AS DATE) AS order_month,
           orders.restaurant_id,
           lines.item_id,
           SUM(lines.quantity)   AS quantity_sold,
           -- The value of the item's own lines. Never the order's total_amount: it covers the whole
           -- order, and would be counted again for every line.
           SUM(lines.line_total) AS item_revenue
    FROM ws_dbxproject2.restaurant_silver.fact_order_items AS lines
    JOIN ws_dbxproject2.restaurant_silver.fact_orders AS orders
      ON orders.order_id = lines.order_id
    WHERE orders.order_status = 'Completed'
    GROUP BY 1, 2, 3
)

-- 2. Add the names. LEFT JOIN: an unknown item or branch keeps its row, with NULL as its name.
SELECT monthly.order_month,
       monthly.restaurant_id,
       branches.branch_name,
       monthly.item_id,
       items.item_name,
       items.category,
       items.is_combo,
       monthly.quantity_sold,
       CAST(monthly.item_revenue AS DECIMAL(18,2)) AS item_revenue
FROM monthly
LEFT JOIN ws_dbxproject2.restaurant_silver.dim_branches AS branches
       ON branches.restaurant_id = monthly.restaurant_id
LEFT JOIN ws_dbxproject2.restaurant_silver.dim_menu_items AS items
       ON items.item_id = monthly.item_id;
