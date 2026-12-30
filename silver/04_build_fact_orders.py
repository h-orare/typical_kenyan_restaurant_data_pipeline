"""Silver, step 4: one table with every order, live and past. Pipeline code for Databricks.

    restaurant_bronze.historical_orders    --(once)-------->  restaurant_silver.fact_orders
    restaurant_silver.live_orders_checked  --(every run)--->
                      (good messages only)

One row is one order. A live order sends two messages, placed and then completed or cancelled.
AUTO CDC turns them into one row: the first message adds the order, the second updates its status.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

HISTORY = "ws_dbxproject2.restaurant_bronze.historical_orders"
CHECKED = "ws_dbxproject2.restaurant_silver.live_orders_checked"
TARGET = "ws_dbxproject2.restaurant_silver.fact_orders"


def text(name):
    """Text without a length limit. The source has limits, such as VARCHAR(20) for order_id. The
    table would copy them, and then stop the pipeline at a live order_id of 21 characters."""
    return F.col(name).cast("string").alias(name)


def order_columns(orders):
    """The 11 columns of fact_orders, plus message_time, which only decides what is newest."""
    return orders.select(
        text("order_id"),
        text("channel"),
        text("channel_order_id"),
        text("restaurant_id"),
        text("customer_id"),
        "order_timestamp",
        F.to_date("order_timestamp").alias("order_date"),
        F.hour("order_timestamp").alias("order_hour"),
        text("order_status"),
        "total_amount",
        text("record_source"),
        "message_time",
    )


# ---------- 1. The two sources, in the same layout ----------

@dp.temporary_view()
def good_live_messages():
    return order_columns(
        spark.readStream.table(CHECKED)
        .where("reason IS NULL")
        # The app's own number. Empty for POS, as in the history.
        .withColumn("channel_order_id", F.expr("CASE WHEN channel <> 'POS' THEN order_number END"))
        # Only the first message says when the order was placed. On the second message this is
        # NULL, and so are the date and hour, so the order keeps the hour it was placed in.
        .withColumn("order_timestamp",
                    F.expr("CASE WHEN order_status = 'Placed' THEN message_time END"))
        .withColumn("record_source", F.lit("live"))
    )


@dp.temporary_view()
def past_orders():
    # order_timestamp already shows Kenyan clock time, so it is not converted.
    return order_columns(
        spark.readStream.table(HISTORY)
        .withColumn("message_time", F.col("order_timestamp"))
        .withColumn("record_source", F.lit("history"))
    )


# ---------- 2. The table, filled by two flows ----------

dp.create_streaming_table(
    name=TARGET,
    comment="One row per order, live and past. Times are Kenyan. Revenue counts Completed only.",
    table_properties={"quality": "silver"},
)

# Every run: add new live orders and update the ones that got their second message.
dp.create_auto_cdc_flow(
    name="fact_orders_live",
    target=TARGET,
    source="good_live_messages",
    keys=["order_id"],                      # same order_id = same row, so no duplicates
    sequence_by="message_time",             # the newest message wins, whatever order they arrive in
    ignore_null_updates=True,               # an empty value never erases a filled one
    except_column_list=["message_time"],    # used for sorting, not stored
    stored_as_scd_type=1,                   # keep only the latest state
)

# One time: the two years of past orders. It runs again only if this name changes or after a
# full refresh of fact_orders.
dp.create_auto_cdc_flow(
    name="fact_orders_history",
    once=True,
    target=TARGET,
    source="past_orders",
    keys=["order_id"],
    sequence_by="message_time",
    ignore_null_updates=True,               # must be the same on every flow into one table
    except_column_list=["message_time"],
    stored_as_scd_type=1,
)
