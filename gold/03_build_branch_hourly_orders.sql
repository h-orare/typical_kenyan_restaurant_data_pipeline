-- Gold, table 3: orders per branch, date, hour and channel. Pipeline code for Databricks.
-- Answers need 3: which days and hours are busiest at each branch?
-- Later it also gives the normal level that live orders are compared with (need 7).
--
--     restaurant_silver.fact_orders   --+-->  restaurant_gold.gold_branch_hourly_orders
--     restaurant_silver.dim_branches  --+
--
-- One row is one branch, one date, one hour, one channel. order_hour 19 means 19:00 to 19:59,
-- Kenyan time, and it is the hour in which the order was placed.
-- All orders count, cancelled ones too: they are lost business to look into.
--     total_orders      every order: completed, cancelled, or placed and not finished yet
--     cancelled_orders  how many of them were cancelled
-- So total_orders - cancelled_orders is completed orders plus the live orders that are still open.
-- An open order that is cancelled later raises cancelled_orders on the next run. total_orders stays.
--
-- An hour without orders has no row. Check 4 shows what that means for averages.
--
-- A materialized view: after each run it matches what silver holds then.

CREATE OR REFRESH MATERIALIZED VIEW ws_dbxproject2.restaurant_gold.gold_branch_hourly_orders (
    -- A warning in the pipeline's data quality tab. The row is kept, so no orders disappear.
    CONSTRAINT branch_found EXPECT (branch_name IS NOT NULL)
)
COMMENT 'All orders and cancelled orders per branch, date, hour and channel. Kenyan time. Hours without orders have no row.'
TBLPROPERTIES ('quality' = 'gold')
AS
-- 1. Count the orders. No filter on order_status.
WITH hourly AS (
    SELECT order_date,
           order_hour,
           restaurant_id,
           channel,
           COUNT(*)                              AS total_orders,
           COUNT_IF(order_status = 'Cancelled')  AS cancelled_orders
    FROM ws_dbxproject2.restaurant_silver.fact_orders
    GROUP BY order_date, order_hour, restaurant_id, channel
)

-- 2. Add the weekday and the branch's name.
SELECT hourly.order_date,
       date_format(hourly.order_date, 'EEEE') AS weekday,      -- Monday, Tuesday, ...
       hourly.order_hour,
       hourly.restaurant_id,
       branches.branch_name,
       hourly.channel,
       hourly.total_orders,
       hourly.cancelled_orders
FROM hourly
LEFT JOIN ws_dbxproject2.restaurant_silver.dim_branches AS branches
       ON branches.restaurant_id = hourly.restaurant_id;
