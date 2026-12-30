# Databricks notebook source
# MAGIC %md
# MAGIC # Can the AI read our reviews?
# MAGIC The AI reads reviews whose right answers we already know, and we mark its work.
# MAGIC It has to pass here before it goes into the pipeline.
# MAGIC
# MAGIC **Don't add this notebook to a pipeline.** It keeps its tables in a schema of its own, `restaurant_ai_test`.
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | Practice set | 50 reviews per language, used while we improve the instructions |
# MAGIC | Final set | 50 other reviews per language, used once at the end |
# MAGIC | A review is right when | the AI's list is exactly the same as the answer key's: nothing missing, nothing extra |
# MAGIC | Pass mark | English 90%, Swahili 80%, Sheng 80% |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Make a place for the test
# MAGIC Run this, then upload `reviews_answer_key.csv` to the volume:
# MAGIC Catalog > `ws_dbxproject2` > `restaurant_ai_test` > `answer_key` > Upload to this volume.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS ws_dbxproject2.restaurant_ai_test
# MAGIC   COMMENT 'Tests the AI on reviews with known answers. Never an input to the pipeline.';
# MAGIC CREATE VOLUME IF NOT EXISTS ws_dbxproject2.restaurant_ai_test.answer_key;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Settings
# MAGIC These are the only lines to change between runs. New instructions need a new `VERSION`.

# COMMAND ----------

VERSION = "v3"
SET_NAME = "final"             # "practice", or "final" once at the very end
MODELS = [                     # for the final set, keep only the winner
    "system.ai.llama-4-maverick",
]

INSTRUCTIONS = """You read customer reviews of a restaurant chain in Kenya.
The reviews are in English, Swahili, or Sheng (Kenyan slang that mixes Swahili and English).
Read the whole review first. Then list every topic the customer praises or complains about, with the feeling.

Topics:
- food quality: taste, temperature, freshness or cooking of food and drinks. Loving, enjoying or missing a dish or a drink also counts.
- service: how the staff treated the customer, how fast the customer was served, phone help, and whether requests and notes were followed. A dish or a drink made the way the customer asked is service. Waiting for a takeaway, or getting it quickly, is service.
- delivery: only when a rider brings the order. The rider, the delivery time, and how the order was packed or arrived.
- portion size: how much food or drink there was. Being full or still hungry after eating is portion size, not food quality.
- pricing: whether the price was fair, cheap or too high. This includes paying less or more than expected, a cheaper price elsewhere, and whether the price matches the quality.

Feelings: praise, complaint

Rules:
- Use only what the review says. Don't guess.
- One review can have several topics. It can also praise and criticise the same topic.
- Don't add a second topic for the same words. A remark about the price is only pricing.
- Some customers only say that something was ordinary, acceptable or as they expected. In every language this is neither praise nor complaint, so leave that topic out, also when they say it was "only" ordinary.
- A complaint needs something the customer disliked, or found worse than they expected from this place.
- General remarks such as "will be back", "disappointed", or thanks to the team have no topic, so leave them out.
- In Sheng, the Swahili word for "bad" right after another describing word means "very". After a good word it makes the praise stronger, and after a bad word it makes the complaint stronger. On its own it is negative.
- Sheng words for "cold" or "trouble" can also be praise for food, drinks or service. Decide from the whole sentence.
- An order cancelled after waiting for a rider is a delivery complaint. Any other cancelled order is a service complaint.
- If there is no topic, return an empty list.

Review: """

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Choose the reviews
# MAGIC The choice looks random but is the same every time, because it sorts by a scrambled review ID (`md5`).
# MAGIC Numbers 1 to 50 of each language are the practice set, and 51 to 100 the final set.

# COMMAND ----------

SCHEMA = "ws_dbxproject2.restaurant_ai_test"
KEY_FILE = "/Volumes/ws_dbxproject2/restaurant_ai_test/answer_key/reviews_answer_key.csv"

(spark.read.option("header", True).csv(KEY_FILE)
      .createOrReplaceTempView("answer_key"))

spark.sql(f"""
CREATE OR REPLACE TABLE {SCHEMA}.test_reviews AS
WITH numbered AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY language ORDER BY md5(review_id)) AS number
    FROM answer_key
)
SELECT n.review_id,
       n.language,
       IF(n.number <= 50, 'practice', 'final') AS set_name,
       r.review_text,
       -- 'delivery; service' becomes ['delivery: praise', 'service: praise'], and 'none' an empty list
       array_sort(concat(
           transform(filter(split(n.intended_praise, '; '), t -> t <> 'none'), t -> concat(t, ': praise')),
           transform(filter(split(n.intended_issues, '; '), t -> t <> 'none'), t -> concat(t, ': complaint'))
       )) AS right_answer
FROM numbered AS n
JOIN ws_dbxproject2.restaurant_bronze.reviews AS r ON r.review_id = n.review_id
WHERE n.number <= 100
""")

# Expected: 6 rows, each with 50 reviews
display(spark.sql(f"""
SELECT set_name, language, COUNT(*) AS reviews, SUM(size(right_answer)) AS topics,
       COUNT_IF(size(right_answer) = 0) AS reviews_without_topic
FROM {SCHEMA}.test_reviews GROUP BY ALL ORDER BY set_name DESC, language
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Ask the AI (this is the only step that costs AI credit)
# MAGIC - `ai_query` sends one review at a time to the model. The model gets the instructions and `review_text`, nothing else.
# MAGIC - The answers are saved in the table `ai_answers`. A review that already has an answer is never sent again.
# MAGIC - `max_tokens` is the longest reply allowed. It is high because some models think in writing before they answer, and that counts too.
# MAGIC - `failOnError => false` means that one failed review doesn't stop the others.

# COMMAND ----------

from pyspark.sql.functions import col, concat, current_timestamp, lit

ANSWER_FORMAT = """{
  "type": "json_schema",
  "json_schema": {
    "name": "review_topics",
    "strict": true,
    "schema": {
      "type": "object",
      "properties": {
        "topics": {
          "type": "array",
          "items": {
            "type": "object",
            "properties": {
              "topic": {"type": "string", "enum": ["food quality", "service", "delivery", "portion size", "pricing"]},
              "feeling": {"type": "string", "enum": ["praise", "complaint"]}
            },
            "required": ["topic", "feeling"]
          }
        }
      },
      "required": ["topics"]
    }
  }
}"""

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SCHEMA}.ai_answers (
    version STRING, model STRING, set_name STRING, review_id STRING,
    reply STRING, error STRING, instructions STRING, asked_at TIMESTAMP)
""")
answers = spark.table(f"{SCHEMA}.ai_answers")

# Two guards, so the scores can be trusted
other_text = answers.where((answers.version == VERSION) & (answers.instructions != INSTRUCTIONS))
if other_text.count() > 0:
    raise ValueError(f"The instructions changed, but {VERSION} was already used. Give VERSION a new name.")
if SET_NAME == "final":
    other_run = answers.where((answers.set_name == "final")
                              & ((answers.version != VERSION) | (answers.model != MODELS[0])))
    if len(MODELS) != 1 or other_run.count() > 0:
        raise ValueError("The final set is for one model and one version, once.")


def ask(model):
    this_run = f"version = '{VERSION}' AND model = '{model}' AND set_name = '{SET_NAME}'"
    # Failed reviews are asked again. Answered ones are not.
    spark.sql(f"DELETE FROM {SCHEMA}.ai_answers WHERE {this_run} AND error IS NOT NULL")
    to_ask = spark.sql(f"""
        SELECT review_id, review_text FROM {SCHEMA}.test_reviews
        WHERE set_name = '{SET_NAME}'
          AND review_id NOT IN (SELECT review_id FROM {SCHEMA}.ai_answers WHERE {this_run})
    """)
    # The model gets exactly this text: the instructions, then the review
    (to_ask.select("review_id", concat(lit(INSTRUCTIONS), col("review_text")).alias("question"))
           .createOrReplaceTempView("questions"))
    replies = spark.sql(f"""
        SELECT review_id,
               ai_query('{model}',
                        question,
                        responseFormat  => '{ANSWER_FORMAT}',
                        modelParameters => named_struct('max_tokens', 8000, 'temperature', 0.0),
                        failOnError     => false) AS answer
        FROM questions
    """)
    # answer holds two values: the reply, and an error message that is empty when all went well
    (replies.select("review_id", "answer.*").toDF("review_id", "reply", "error")
            .withColumns({"version": lit(VERSION), "model": lit(model), "set_name": lit(SET_NAME),
                          "instructions": lit(INSTRUCTIONS), "asked_at": current_timestamp()})
            .write.mode("append").saveAsTable(f"{SCHEMA}.ai_answers"))


for model in MODELS:
    try:
        ask(model)
        print(f"{model}: done")
    except Exception as problem:       # for example, a model that is not offered in our region
        print(f"{model}: NOT TESTED. {str(problem)[:300]}")

# Expected: 150 answered and 0 failed for each model
display(spark.sql(f"""
SELECT version, model, set_name, COUNT_IF(error IS NULL) AS answered,
       COUNT_IF(error IS NOT NULL) AS failed, MAX(error) AS example_error
FROM {SCHEMA}.ai_answers GROUP BY ALL ORDER BY version, model, set_name
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Mark the answers
# MAGIC From here on nothing calls the AI, so run these cells as often as you like.
# MAGIC - **missed**: in the answer key, but the AI didn't find it
# MAGIC - **extra**: the AI found it, but it isn't in the answer key

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW ws_dbxproject2.restaurant_ai_test.marked_answers AS
# MAGIC WITH read_answers AS (
# MAGIC     SELECT a.version, a.model, a.set_name, a.error, a.reply, t.review_id, t.language, t.review_text, t.right_answer,
# MAGIC            -- an unreadable reply becomes NULL, which counts as wrong
# MAGIC            array_sort(array_distinct(transform(
# MAGIC                from_json(a.reply, 'topics ARRAY<STRUCT<topic: STRING, feeling: STRING>>').topics,
# MAGIC                t -> concat(t.topic, ': ', t.feeling)))) AS ai_answer
# MAGIC     FROM ws_dbxproject2.restaurant_ai_test.ai_answers AS a
# MAGIC     JOIN ws_dbxproject2.restaurant_ai_test.test_reviews AS t ON t.review_id = a.review_id
# MAGIC )
# MAGIC SELECT *,
# MAGIC        coalesce(ai_answer = right_answer, false)                    AS is_right,
# MAGIC        array_except(right_answer, coalesce(ai_answer, array()))     AS missed,
# MAGIC        array_except(coalesce(ai_answer, array()), right_answer)     AS extra
# MAGIC FROM read_answers;

# COMMAND ----------

# MAGIC %md
# MAGIC ### The score per language
# MAGIC With 50 reviews, one review is 2 points. A score a few points from the pass mark could be luck.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, model, set_name, language,
# MAGIC        COUNT(*)                                            AS reviews,
# MAGIC        COUNT_IF(is_right)                                  AS right_reviews,
# MAGIC        ROUND(100 * COUNT_IF(is_right) / COUNT(*))          AS score,
# MAGIC        IF(language = 'English', 90, 80)                    AS pass_mark,
# MAGIC        IF(COUNT(*) < 50, 'not finished',
# MAGIC           IF(100 * COUNT_IF(is_right) / COUNT(*) >= IF(language = 'English', 90, 80), 'PASS', 'not yet')) AS result,
# MAGIC        SUM(size(missed))                                   AS topics_missed,
# MAGIC        SUM(size(extra))                                    AS topics_extra,
# MAGIC        COUNT_IF(ai_answer IS NULL)                         AS unreadable
# MAGIC FROM ws_dbxproject2.restaurant_ai_test.marked_answers
# MAGIC GROUP BY ALL
# MAGIC ORDER BY version, set_name, model, language;

# COMMAND ----------

# MAGIC %md
# MAGIC ### The reviews it got wrong
# MAGIC Read these before changing the instructions. Sometimes the AI's answer is fair, because the key records what the script meant to write.
# MAGIC Improve a definition or a rule. Don't copy whole reviews into the instructions, or the AI only learns this set by heart.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, model, set_name, language, review_id, review_text, right_answer, ai_answer, missed, extra, error
# MAGIC FROM ws_dbxproject2.restaurant_ai_test.marked_answers
# MAGIC WHERE NOT is_right
# MAGIC ORDER BY version DESC, model, language, review_id;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Which topics cause the mistakes?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT version, model, set_name, language, mistake, topic, COUNT(*) AS times
# MAGIC FROM (
# MAGIC     SELECT version, model, set_name, language, 'missed' AS mistake, explode(missed) AS topic
# MAGIC     FROM ws_dbxproject2.restaurant_ai_test.marked_answers
# MAGIC     UNION ALL
# MAGIC     SELECT version, model, set_name, language, 'extra', explode(extra)
# MAGIC     FROM ws_dbxproject2.restaurant_ai_test.marked_answers
# MAGIC )
# MAGIC GROUP BY ALL
# MAGIC ORDER BY version DESC, model, language, times DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. What did it cost?
# MAGIC Run this a few hours later, because usage takes time to appear. It covers all AI batch work in the account
# MAGIC in the last 7 days at list price in USD, without the compute that ran the notebook.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT u.usage_date, u.sku_name, u.usage_metadata.endpoint_name AS model,
# MAGIC        ROUND(SUM(u.usage_quantity * p.pricing.effective_list.default), 4) AS usd
# MAGIC FROM system.billing.usage AS u
# MAGIC JOIN system.billing.list_prices AS p
# MAGIC   ON  p.cloud = u.cloud AND p.sku_name = u.sku_name AND p.usage_unit = u.usage_unit
# MAGIC   AND u.usage_end_time >= p.price_start_time
# MAGIC   AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)
# MAGIC WHERE p.currency_code = 'USD'
# MAGIC   AND u.usage_date >= current_date() - 7
# MAGIC   AND u.billing_origin_product = 'MODEL_SERVING'
# MAGIC   AND u.product_features.model_serving.offering_type = 'BATCH_INFERENCE'
# MAGIC GROUP BY ALL
# MAGIC ORDER BY u.usage_date DESC;
