"""Silver, step 3: check every live message and set the bad ones aside. Pipeline code for Databricks.

    live_orders_parsed  -->  placed_orders_checked  -->  live_orders_checked  -->  quarantine_orders
    (step 1)                 message 1 gets a verdict    message 2 gets the       only the bad ones
                                                         same verdict

The verdict is the column reason: NULL means good, anything else says what is wrong.
Every message is in live_orders_checked exactly once. Steps 4 and 5 read the good ones there.

Why the verdict on message 1 is saved in a table: message 2 can arrive in a later run, when a run
no longer sees message 1. The saved verdict also doesn't change later. If the missing branch is
added tomorrow, message 2 still follows what was decided about message 1.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

SILVER = "ws_dbxproject2.restaurant_silver"
PARSED = f"{SILVER}.live_orders_parsed"
PLACED_CHECKED = f"{SILVER}.placed_orders_checked"
CHECKED = f"{SILVER}.live_orders_checked"
QUARANTINE = f"{SILVER}.quarantine_orders"

# Every column of live_orders_parsed. The checked tables have these plus the reason.
COLUMNS = ["order_id", "channel", "order_number", "order_status", "message_time", "restaurant_id",
           "customer_id", "total_amount", "items", "raw_message", "partition", "offset",
           "event_time", "ingested_at"]

# Message 2: the short one, and we can read all it carries.
# Everything else is checked as a message 1, so a message we can't read never slips through.
IS_MESSAGE_2 = """coalesce(order_id IS NOT NULL AND message_time IS NOT NULL
                           AND order_status IN ('Completed', 'Cancelled'), false)"""


# ---------- 1. The four checks on message 1 ----------
# A value that step 1 could not read is NULL, so "unreadable" means: something we need is NULL.

UNREADABLE = """
    order_id IS NULL OR message_time IS NULL OR order_status IS NULL OR order_status <> 'Placed'
    OR restaurant_id IS NULL OR customer_id IS NULL OR total_amount IS NULL
    OR items IS NULL OR size(items) = 0
    OR exists(items, line -> line.item_id IS NULL OR line.quantity IS NULL
                          OR line.unit_price IS NULL OR line.line_total IS NULL)"""

UNKNOWN_BRANCH = "NOT array_contains(known_branches, restaurant_id)"

UNKNOWN_ITEM = "exists(items, line -> NOT array_contains(known_items, line.item_id))"

WRONG_TOTAL = """
    total_amount <> aggregate(items, CAST(0 AS DECIMAL(20,2)),
                              (total, line) -> CAST(total + line.line_total AS DECIMAL(20,2)))"""

# An unreadable message gets only that reason. Otherwise all reasons that apply, with a comma
# between them. No reason at all gives an empty text, which nullif turns into NULL: good.
REASON = f"""
    CASE WHEN {UNREADABLE} THEN 'unreadable message'
         ELSE nullif(concat_ws(', ',
                CASE WHEN {UNKNOWN_BRANCH} THEN 'unknown branch' END,
                CASE WHEN {UNKNOWN_ITEM} THEN 'unknown item' END,
                CASE WHEN {WRONG_TOTAL} THEN 'wrong total' END), '')
    END"""


@dp.table(
    name=PLACED_CHECKED,
    comment="The verdict on every order's first message. Working table, read by the next steps.",
    table_properties={"quality": "silver"},
)
def placed_orders_checked():
    # Each dimension becomes one row with a list of all its codes. One row can't multiply messages.
    branches = (spark.read.table(f"{SILVER}.dim_branches")
                .agg(F.collect_set("restaurant_id").alias("known_branches")))
    menu_items = (spark.read.table(f"{SILVER}.dim_menu_items")
                  .agg(F.collect_set("item_id").alias("known_items")))
    return (
        spark.readStream.table(PARSED)                       # only the new messages
        .where(f"NOT {IS_MESSAGE_2}")
        .crossJoin(F.broadcast(branches))
        .crossJoin(F.broadcast(menu_items))
        .select(*COLUMNS, F.expr(REASON).alias("reason"))
    )


# ---------- 2. Message 2 gets the verdict of its message 1 ----------

@dp.table(
    name=CHECKED,
    comment="Every live message once, with its verdict. reason is NULL when the message is good.",
    table_properties={"quality": "silver"},
)
def live_orders_checked():
    message_1 = spark.readStream.table(PLACED_CHECKED)       # only the new ones

    # All verdicts so far, also from earlier runs. An order sent twice has two, so group them to
    # one row per order. One good copy is enough, because that copy is in fact_orders.
    verdicts = (
        spark.read.table(PLACED_CHECKED)
        .where("order_id IS NOT NULL")
        .groupBy("order_id")
        .agg(F.expr("bool_or(reason IS NULL)").alias("passed"),
             F.max("reason").alias("reason_1"))
    )
    message_2 = (
        spark.readStream.table(PARSED)
        .where(IS_MESSAGE_2)
        .join(verdicts, "order_id", "left")
        .select(*COLUMNS, F.expr("""
            CASE WHEN passed THEN NULL
                 WHEN passed IS NULL THEN 'first message never arrived'
                 ELSE concat('first message in quarantine: ', reason_1)
            END""").alias("reason"))
    )
    return message_1.unionByName(message_2)


# ---------- 3. The bad ones ----------

@dp.table(
    name=QUARANTINE,
    comment="Live messages that failed a check, unchanged, with the reason. Look here regularly.",
    table_properties={"quality": "silver"},
)
def quarantine_orders():
    # order_id brings both messages of an order together. It is NULL if it could not be read.
    return (
        spark.readStream.table(CHECKED)
        .where("reason IS NOT NULL")
        .select("partition", "offset", "order_id", "channel", "raw_message", "reason",
                "event_time", "ingested_at")
    )
