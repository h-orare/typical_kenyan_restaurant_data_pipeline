"""Silver, step 1: read the four JSON shapes into one common layout. Pipeline code for Databricks.

    restaurant_bronze.live_orders  -->  restaurant_silver.live_orders_parsed

One row is still one message, so an order has two rows: placed, then completed or cancelled.
Nothing is checked or removed here. If a value can't be read it becomes NULL, and the next step
decides what to do with the message.

This is a working table between bronze and the facts. The later steps read it, reports don't.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

SOURCE = "ws_dbxproject2.restaurant_bronze.live_orders"
TARGET = "ws_dbxproject2.restaurant_silver.live_orders_parsed"

# ---------- 1. What each source sends ----------
# Only the fields we use. Money in cents is DECIMAL(10,0): a whole number.

SHAPES = {
    "POS": """
        receipt_no STRING, status STRING, time STRING, branch STRING, customer_id STRING,
        total DECIMAL(10,2),
        items ARRAY<STRUCT<item_id STRING, size STRING, qty INT,
                           price DECIMAL(10,2), amount DECIMAL(10,2)>>""",
    "Glovo": """
        order_code STRING, state STRING, updated_at STRING, store_code STRING, customer_id STRING,
        order_amount DECIMAL(10,2),
        products ARRAY<STRUCT<product_code STRING, size STRING, quantity INT,
                              unit_price DECIMAL(10,2), subtotal DECIMAL(10,2)>>""",
    "Uber Eats": """
        id STRING, event STRING, event_time STRING, store STRUCT<external_id STRING>,
        customer_id STRING, total_cents DECIMAL(10,0),
        cart ARRAY<STRUCT<item_id STRING, size STRING, quantity INT,
                          unit_price_cents DECIMAL(10,0), line_total_cents DECIMAL(10,0)>>""",
    "Bolt Food": """
        order_ref STRING, order_status STRING, timestamp BIGINT, venue_id STRING,
        customer_id STRING, price STRUCT<amount DECIMAL(10,2)>,
        basket ARRAY<STRUCT<product STRUCT<id STRING, size STRING>, count INT,
                            price STRUCT<unit DECIMAL(10,2), line DECIMAL(10,2)>>>""",
}


def read_json(channel):
    """Read raw_message with this channel's shape. On other channels' messages it gives NULL."""
    return F.from_json(F.when(F.col("channel") == channel, F.col("raw_message")), SHAPES[channel])


# ---------- 2. Conversions ----------

def cents_to_kes(column):
    return f"CAST({column} / 100 AS DECIMAL(10,2))"


def to_nairobi(moment):
    """Turn a moment in UTC into the clock time in Nairobi, as the history has it."""
    return F.from_utc_timestamp(moment, "Africa/Nairobi")


def item_lines(items, item_id, size, quantity, unit_price, line_total):
    """Rename the fields of every item line. The line number is its place in the list, from 1."""
    return F.expr(f"""
        transform({items}, (line, position) -> named_struct(
            'line_number', position + 1,
            'item_id',     {item_id},
            'size',        {size},
            'quantity',    {quantity},
            'unit_price',  {unit_price},
            'line_total',  {line_total}))""")


# ---------- 3. The mapping: one column from four names ----------
# A message fills only its own channel's fields. coalesce takes the one that isn't NULL.
# Order in every list: POS, Glovo, Uber Eats, Bolt Food.

order_number = F.coalesce("pos.receipt_no", "glovo.order_code", "uber.id", "bolt.order_ref")

order_status = F.initcap(F.coalesce(                        # placed -> Placed, as in the history
    "pos.status", "glovo.state", "uber.event", "bolt.order_status"))

message_time = F.coalesce(
    F.try_to_timestamp("pos.time", F.lit("yyyy-MM-dd HH:mm:ss")),      # already Nairobi time
    to_nairobi(F.try_to_timestamp("glovo.updated_at")),                # UTC
    to_nairobi(F.try_to_timestamp("uber.event_time")),                 # +03:00, Spark makes it UTC
    to_nairobi(F.timestamp_seconds("bolt.timestamp")),                 # seconds since 1970, UTC
)

restaurant_id = F.coalesce(
    "pos.branch", "glovo.store_code", "uber.store.external_id", "bolt.venue_id")

customer_id = F.coalesce(
    "pos.customer_id", "glovo.customer_id", "uber.customer_id", "bolt.customer_id")

total_amount = F.coalesce(
    "pos.total", "glovo.order_amount", F.expr(cents_to_kes("uber.total_cents")),
    "bolt.price.amount")

items = F.coalesce(
    item_lines("pos.items", "line.item_id", "line.size", "line.qty",
               "line.price", "line.amount"),
    item_lines("glovo.products", "line.product_code", "line.size", "line.quantity",
               "line.unit_price", "line.subtotal"),
    item_lines("uber.cart", "line.item_id", "line.size", "line.quantity",
               cents_to_kes("line.unit_price_cents"), cents_to_kes("line.line_total_cents")),
    item_lines("bolt.basket", "line.product.id", "line.product.size", "line.count",
               "line.price.unit", "line.price.line"),
)

# POS-JH0471234567890, GLOVO-..., UBEREATS-..., BOLTFOOD-...
order_id = F.concat(F.upper(F.replace("channel", F.lit(" "), F.lit(""))), F.lit("-"), order_number)


# ---------- 4. The table ----------

@dp.table(
    name=TARGET,
    comment="Live orders in one common layout, one row per message. Read by the next silver steps.",
    table_properties={"quality": "silver"},
)
# These only count the messages that break them. Nothing is dropped.
@dp.expect("order number was read", "order_id IS NOT NULL")
@dp.expect("time was read", "message_time IS NOT NULL")
@dp.expect("known status",
           "order_status IS NOT NULL AND order_status IN ('Placed', 'Completed', 'Cancelled')")
def live_orders_parsed():
    return (
        spark.readStream.table(SOURCE)
        .withColumn("pos", read_json("POS"))
        .withColumn("glovo", read_json("Glovo"))
        .withColumn("uber", read_json("Uber Eats"))
        .withColumn("bolt", read_json("Bolt Food"))
        .select(
            order_id.alias("order_id"),
            "channel",
            order_number.alias("order_number"),
            order_status.alias("order_status"),
            message_time.alias("message_time"),
            restaurant_id.alias("restaurant_id"),
            customer_id.alias("customer_id"),
            total_amount.alias("total_amount"),
            items.alias("items"),
            # Where the message came from. quarantine_orders needs these.
            "raw_message", "partition", "offset", "event_time", "ingested_at",
        )
    )
