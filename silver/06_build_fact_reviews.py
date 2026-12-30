"""Silver, step 6: customer reviews with the topics the AI found. Pipeline code for Databricks.

    restaurant_bronze.reviews --(AI reads each review once)--> restaurant_silver.reviews_read_by_ai
             |                                                              |
             +-----------------------> fact_reviews <-----------------------+

Two tables, because they have different jobs:
  reviews_read_by_ai  keeps the AI's raw replies. A streaming table: a run only sends reviews whose
                      text is new or changed, so each text is paid for once.
  fact_reviews        one row per review, 7 columns. A materialized view: it can be worked out
                      again at any time without asking the AI.

How to read the column topics in fact_reviews:
  [{delivery, praise}, ...]  what the AI found
  []                         the AI read the review and found no topic
  NULL                       no usable answer. This is NOT the same as "no topic"

The model and the instructions are version v3 from 06_test_ai_on_reviews.py. On the final test set
it got 47 of 50 English, 45 of 50 Sheng and 45 of 50 Swahili reviews right. Test again before
changing either of them.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

REVIEWS = "ws_dbxproject2.restaurant_bronze.reviews"
REPLIES = "ws_dbxproject2.restaurant_silver.reviews_read_by_ai"
TARGET = "ws_dbxproject2.restaurant_silver.fact_reviews"

VERSION = "v3"
MODEL = "system.ai.llama-4-maverick"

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


# ---------- 1. The AI reads each review once ----------

@dp.table(
    name=REPLIES,
    comment="Working table: the AI's raw reply to each review. Use fact_reviews for reports.",
    table_properties={
        "quality": "silver",
        # A full refresh would send, and pay for, every review again. So it is blocked.
        "pipelines.reset.allowed": "false",
    },
)
def reviews_read_by_ai():
    # The model gets exactly this text: the instructions, then the review. Nothing else.
    questions = (
        # Lakeflow Connect changes rows in the bronze table, and a plain stream stops with an error
        # when that happens. The change feed is a list of what was added, changed or deleted.
        spark.readStream.option("readChangeFeed", "true").table(REVIEWS)
        .where("_change_type IN ('insert', 'update_postimage')")     # new rows, and rows after a change
        .select(F.col("review_id").cast("string").alias("review_id"),
                F.col("review_text").cast("string").alias("review_text"))
        # A review that is loaded again with the same text is not sent, or paid for, again.
        .dropDuplicates(["review_id", "review_text"])
        .withColumn("question", F.concat(F.lit(INSTRUCTIONS), F.col("review_text")))
    )
    answers = questions.select("review_id", "review_text", F.expr(f"""
        ai_query('{MODEL}',
                 question,
                 responseFormat  => '{ANSWER_FORMAT}',
                 modelParameters => named_struct('max_tokens', 8000, 'temperature', 0.0),
                 failOnError     => false)
    """).alias("answer"))
    # answer holds two values: the reply, and an error message that is empty when all went well.
    # One failed review is saved with its error, and doesn't stop the others.
    return (
        answers.select("review_id", "review_text", "answer.*")
        .toDF("review_id", "review_text", "reply", "error")
        .withColumn("model", F.lit(MODEL))
        .withColumn("version", F.lit(VERSION))
        .withColumn("read_at", F.current_timestamp())
    )


# ---------- 2. One row per review ----------

@dp.materialized_view(
    name=TARGET,
    comment="One row per review. topics is NULL if the AI gave no usable answer, and an empty "
            "list if it found no topic.",
    table_properties={"quality": "silver"},
)
# A warning in the pipeline's data quality tab. The row is kept, so no review disappears.
@dp.expect("the AI gave a usable answer", "topics IS NOT NULL")
def fact_reviews():
    replies = spark.read.table(REPLIES).select(
        "review_id",
        "review_text",
        F.expr("""
            from_json(reply, 'topics ARRAY<STRUCT<topic: STRING, feeling: STRING>>').topics
        """).alias("found"),
    )
    # Joined on the text too, so a changed review never keeps the answer to its old text.
    # LEFT JOIN: a review the AI hasn't read yet is still here, with NULL in topics.
    return (
        spark.read.table(REVIEWS)
        .withColumn("review_id", F.col("review_id").cast("string"))
        .withColumn("review_text", F.col("review_text").cast("string"))
        .join(replies, ["review_id", "review_text"], "left")
        .select(
            "review_id",
            F.col("order_id").cast("string").alias("order_id"),
            "rating",
            "review_text",
            # Already Kenyan clock time, so it is not converted.
            "review_timestamp",
            F.to_date("review_timestamp").alias("review_date"),
            # An answer with an unknown topic or feeling is not usable either, so it becomes NULL.
            F.expr("""
                CASE WHEN forall(found, t ->
                              t.topic IN ('food quality', 'service', 'delivery', 'portion size', 'pricing')
                              AND t.feeling IN ('praise', 'complaint'))
                     THEN array_distinct(found)
                END
            """).alias("topics"),
        )
    )
