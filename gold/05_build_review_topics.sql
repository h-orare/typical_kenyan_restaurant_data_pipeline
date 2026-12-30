-- Gold, table 5: what customers praise and complain about. Pipeline code for Databricks.
-- Answers need 6: what do customers praise and complain about most, by branch and delivery app?
--
--     restaurant_silver.fact_reviews  --+
--     restaurant_silver.fact_orders   --+-->  restaurant_gold.gold_review_topics
--     restaurant_silver.dim_branches  --+
--
-- One row is one topic with one feeling in one review. "Great steak, but the chips were cold" is
-- praise and a complaint about food quality, so it gives two rows.
-- There is nothing to add up: count the rows. To count reviews, count different review_ids.
--     topic    food quality, service, delivery, portion size or pricing
--     feeling  praise or complaint
--
-- A review without a topic has no row here, and neither has a review the AI could not answer
-- (topics is NULL in silver). For "complaints per 100 reviews", count the reviews in fact_reviews.
--
-- HOW FAR TO TRUST IT: an AI found the topics, and about 92% of the reviews are exactly right.
-- PORTION SIZE is its least reliable topic. Compared with the answer key, it found 97 praises too
-- few (825, not 922) and 69 complaints too many (495, not 426). So portion size looks worse than it
-- is. Say so on every dashboard that shows it.
-- A branch has only about 53 reviews, so always show the number of reviews beside a result.
--
-- A materialized view. Rebuilding it doesn't ask the AI again, so it costs no AI credit.

CREATE OR REFRESH MATERIALIZED VIEW ws_dbxproject2.restaurant_gold.gold_review_topics (
    -- A warning in the pipeline's data quality tab. The row is kept, so no complaint disappears.
    -- It fails if a review's order or its branch is not found.
    CONSTRAINT branch_found EXPECT (branch_name IS NOT NULL)
)
COMMENT 'One row per topic and feeling in a review, found by an AI. Portion size is its least reliable topic. Reviews without a topic have no row.'
TBLPROPERTIES ('quality' = 'gold')
AS
-- 1. Turn the list in each review into rows: a list of three topics becomes three rows.
WITH review_topics AS (
    SELECT review_id, order_id, review_date, found.topic, found.feeling
    FROM ws_dbxproject2.restaurant_silver.fact_reviews
    LATERAL VIEW explode(topics) AS found
)

-- 2. The review knows only its order. The order knows the branch and the channel.
SELECT review_topics.review_id,
       review_topics.topic,
       review_topics.feeling,
       review_topics.review_date,
       orders.restaurant_id,
       branches.branch_name,
       orders.channel
FROM review_topics
LEFT JOIN ws_dbxproject2.restaurant_silver.fact_orders AS orders
       ON orders.order_id = review_topics.order_id
LEFT JOIN ws_dbxproject2.restaurant_silver.dim_branches AS branches
       ON branches.restaurant_id = orders.restaurant_id;
