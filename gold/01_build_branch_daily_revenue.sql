

CREATE OR REFRESH MATERIALIZED VIEW ws_dbxproject2.restaurant_gold.gold_branch_daily_revenue (
    -- Warnings in the pipeline's data quality tab. The row is kept, so no revenue disappears.
    CONSTRAINT commission_rate_found EXPECT (commission IS NOT NULL),
    CONSTRAINT branch_found          EXPECT (branch_name IS NOT NULL)
)
COMMENT 'Completed orders per branch, day and channel, in KES. Commission is an estimate, not a real rate.'
TBLPROPERTIES ('quality' = 'gold')
AS
-- 1. Add up the orders. This comes before the joins, so there are 175,000 rows to join, not a million.
WITH daily AS (
    SELECT order_date,
           restaurant_id,
           channel,
           COUNT(*)          AS completed_orders,
           SUM(total_amount) AS gross_revenue
    FROM ws_dbxproject2.restaurant_silver.fact_orders
    WHERE order_status = 'Completed'
    GROUP BY order_date, restaurant_id, channel
),

-- 2. Work out what is taken off, in whole cents.
deductions AS (
    SELECT daily.*,
           -- Prices include 16% VAT and the 2% levy, so 118 shillings paid = 100 + 18.
           CAST(ROUND(gross_revenue - gross_revenue / 1.18, 2) AS DECIMAL(18,2))  AS vat_and_levy,
           CAST(ROUND(gross_revenue * rates.commission_rate, 2) AS DECIMAL(18,2)) AS commission
    FROM daily
    -- The rate that was valid on the day of the order. valid_to is the last day of a rate, and
    -- empty while the rate still applies.
    -- LEFT JOIN: without a rate the row stays, with NULL in commission and net_revenue.
    LEFT JOIN ws_dbxproject2.restaurant_silver.dim_commission_rates AS rates
           ON rates.channel = daily.channel
          AND daily.order_date >= rates.valid_from
          AND (rates.valid_to IS NULL OR daily.order_date <= rates.valid_to)
)

-- 3. Add the branch's name and location type, and work out what is left.
SELECT deductions.order_date,
       deductions.restaurant_id,
       branches.branch_name,
       branches.location_type,
       deductions.channel,
       deductions.completed_orders,
       CAST(deductions.gross_revenue AS DECIMAL(18,2)) AS gross_revenue,
       deductions.vat_and_levy,
       deductions.commission,
       CAST(deductions.gross_revenue - deductions.vat_and_levy - deductions.commission
            AS DECIMAL(18,2)) AS net_revenue
FROM deductions
LEFT JOIN ws_dbxproject2.restaurant_silver.dim_branches AS branches
       ON branches.restaurant_id = deductions.restaurant_id;
