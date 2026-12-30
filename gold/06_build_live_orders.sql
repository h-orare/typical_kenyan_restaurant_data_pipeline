-- Gold, table 6: live orders beside the normal level. Pipeline code for Databricks.
-- Answers need 7: is a branch getting far more or far fewer orders than normal right now?
--
--     restaurant_silver.fact_orders              --+
--     restaurant_gold.gold_branch_hourly_orders  --+-->  restaurant_gold.gold_live_orders
--     restaurant_silver.dim_branches             --+
--
-- This file has its own small pipeline, restaurant_gold_live. A refresh within minutes then doesn't
-- rebuild the other gold tables. Order of the runs: live bronze, silver, then this one.
-- A normal run is enough. It never needs a full refresh.
--
-- One row is one branch, one date, one hour, one channel. Kenyan time.
--     total_orders      live orders placed in that hour so far, 0 if there were none
--     cancelled_orders  how many of them were cancelled so far
--     normal_orders     the average for this branch, channel, weekday and hour in the past orders
--     last_order_at     the newest live order of that date, from any branch
--
-- A combination that normally has orders gets a row even when nothing came in. Otherwise a silent
-- app would simply be missing, and nobody would notice.
-- Only the hours in which live orders came in are covered, from the first to the last of each date.
-- Zeros for the hours before or after would look like silence, while nothing was being sent.
--
-- HOW TO READ IT
--   The hour of last_order_at is not over yet, so it looks quiet beside a full normal hour.
--   One app brings a branch about two orders a day. Judge a silent app over all branches together.
--   normal_orders is often far below 1 on a single row. Add up the rows before you compare.
--   Normal is the average of two years. December is busier than that.

CREATE OR REFRESH MATERIALIZED VIEW ws_dbxproject2.restaurant_gold.gold_live_orders (
    -- A warning in the pipeline's data quality tab. The row is kept, so no orders disappear.
    CONSTRAINT branch_found EXPECT (branch_name IS NOT NULL)
)
COMMENT 'Live orders per branch, date, hour and channel beside the normal level. 0 means that no order came in. Kenyan time.'
TBLPROPERTIES ('quality' = 'gold')
AS
WITH live AS (
    SELECT order_date, order_hour, restaurant_id, channel,
           COUNT(*)                              AS total_orders,
           COUNT_IF(order_status = 'Cancelled')  AS cancelled_orders
    FROM ws_dbxproject2.restaurant_silver.fact_orders
    WHERE record_source = 'live'
    GROUP BY order_date, order_hour, restaurant_id, channel
),

-- The hours in which live orders came in, per date.
live_days AS (
    SELECT order_date,
           hour(MIN(order_timestamp)) AS first_hour,
           hour(MAX(order_timestamp)) AS last_hour,
           MAX(order_timestamp)       AS last_order_at
    FROM ws_dbxproject2.restaurant_silver.fact_orders
    WHERE record_source = 'live'
    GROUP BY order_date
),

-- The past only: a live day must not be part of the normal it is compared with.
past AS (
    SELECT * FROM ws_dbxproject2.restaurant_gold.gold_branch_hourly_orders
    WHERE order_date < (SELECT MIN(order_date) FROM live_days)
),

-- On how many Mondays, Tuesdays, ... was each branch open? Open means at least one order that day.
days_open AS (
    SELECT restaurant_id, weekday, COUNT(DISTINCT order_date) AS days
    FROM past
    GROUP BY restaurant_id, weekday
),

-- Divided by the days open, so days without an order in this hour count as 0.
normal AS (
    SELECT past.restaurant_id, past.weekday, past.order_hour, past.channel,
           SUM(past.total_orders) / MAX(days_open.days) AS normal_orders
    FROM past
    JOIN days_open ON days_open.restaurant_id = past.restaurant_id
                  AND days_open.weekday = past.weekday
    GROUP BY past.restaurant_id, past.weekday, past.order_hour, past.channel
),

-- What we would expect to see in the live hours.
expected AS (
    SELECT live_days.order_date, normal.order_hour, normal.restaurant_id, normal.channel,
           normal.normal_orders
    FROM live_days
    JOIN normal ON normal.weekday = date_format(live_days.order_date, 'EEEE')
               AND normal.order_hour BETWEEN live_days.first_hour AND live_days.last_hour
),

-- FULL JOIN: expected but silent gets 0 orders, and unexpected orders are kept with normal 0.
together AS (
    SELECT order_date, order_hour, restaurant_id, channel,
           coalesce(live.total_orders, 0)      AS total_orders,
           coalesce(live.cancelled_orders, 0)  AS cancelled_orders,
           CAST(coalesce(expected.normal_orders, 0) AS DECIMAL(10,4)) AS normal_orders
    FROM expected
    FULL JOIN live USING (order_date, order_hour, restaurant_id, channel)
)

SELECT together.order_date,
       together.order_hour,
       together.restaurant_id,
       branches.branch_name,
       together.channel,
       together.total_orders,
       together.cancelled_orders,
       together.normal_orders,
       live_days.last_order_at
FROM together
JOIN live_days ON live_days.order_date = together.order_date
LEFT JOIN ws_dbxproject2.restaurant_silver.dim_branches AS branches
       ON branches.restaurant_id = together.restaurant_id;
