-- Silver, step 2: the four dimension tables. Pipeline code for Databricks.
--
--     restaurant_bronze.customers         -->  restaurant_silver.dim_customers
--     restaurant_bronze.branches          -->  restaurant_silver.dim_branches
--     restaurant_bronze.menu_items        -->  restaurant_silver.dim_menu_items
--     restaurant_bronze.commission_rates  -->  restaurant_silver.dim_commission_rates
--
-- All four are materialized views: after each pipeline run they match what bronze holds then.
-- A streaming table would not work, because bronze rows are overwritten when the source changes.
-- Only the columns that a business need uses are kept.

-- One row is one customer. Names and phone numbers stay in bronze.
CREATE OR REFRESH MATERIALIZED VIEW ws_dbxproject2.restaurant_silver.dim_customers
COMMENT 'One row per customer. Names and phone numbers are only in bronze.'
AS SELECT
    customer_id,
    join_date
FROM ws_dbxproject2.restaurant_bronze.customers;

-- One row is one branch, as it is now. If a branch is reclassified, its old orders move with it.
CREATE OR REFRESH MATERIALIZED VIEW ws_dbxproject2.restaurant_silver.dim_branches
COMMENT 'One row per branch, with its current details. No history.'
AS SELECT
    restaurant_id,
    branch_name,
    city_town,
    area,
    location_type
FROM ws_dbxproject2.restaurant_bronze.branches;

-- One row is one menu item, whatever its size. Sizes and prices are on the order lines.
CREATE OR REFRESH MATERIALIZED VIEW ws_dbxproject2.restaurant_silver.dim_menu_items
COMMENT 'One row per menu item, with its current name and category. No history.'
AS SELECT
    item_id,
    item_name,
    category,
    is_combo
FROM ws_dbxproject2.restaurant_bronze.menu_items;

-- One row is one channel in one rate period. The dates come from the source, which adds a new row
-- when a rate changes. An empty valid_to means the rate still applies.
CREATE OR REFRESH MATERIALIZED VIEW ws_dbxproject2.restaurant_silver.dim_commission_rates
COMMENT 'One row per channel and rate period. An empty valid_to means the rate still applies.'
AS SELECT
    channel,
    commission_rate,
    valid_from,
    valid_to
FROM ws_dbxproject2.restaurant_bronze.commission_rates;
