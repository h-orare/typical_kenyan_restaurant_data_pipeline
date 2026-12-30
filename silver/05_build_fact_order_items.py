"""Silver, step 5: one table with every order line, live and past. Pipeline code for Databricks.

    restaurant_bronze.historical_order_items  --(once)-------->  restaurant_silver.fact_order_items
    restaurant_silver.live_orders_checked     --(every run)--->
                      (good placed messages only)

One row is one line of an order, such as 2 lattes. A live order carries its lines as a list inside
the placed message, so the list is turned into rows here. The past orders already have one row
per line.

Item names are not here. They are joined from dim_menu_items when gold is built.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

HISTORY = "ws_dbxproject2.restaurant_bronze.historical_order_items"
CHECKED = "ws_dbxproject2.restaurant_silver.live_orders_checked"
TARGET = "ws_dbxproject2.restaurant_silver.fact_order_items"


def text(name):
    """Text without the length limits of the source, as in fact_orders."""
    return F.col(name).cast("string").alias(name)


def line_columns(lines):
    """The 7 columns of fact_order_items, plus version_time, which only decides what is newest."""
    return lines.select(
        text("order_id"),
        "line_number",
        text("item_id"),
        text("size"),
        "quantity",
        "unit_price",
        "line_total",
        "version_time",
    )


# ---------- 1. The two sources, in the same layout ----------

@dp.temporary_view()
def good_live_lines():
    return line_columns(
        spark.readStream.table(CHECKED)
        # Only the placed message has items. The second one just changes the status.
        .where("reason IS NULL AND order_status = 'Placed'")
        # One row per message becomes one row per line of its list.
        .select("order_id", F.col("message_time").alias("version_time"),
                F.explode("items").alias("line"))
        # line.* takes the fields out: line_number, item_id, size, quantity, and the two prices.
        .select("order_id", "version_time", "line.*")
    )


@dp.temporary_view()
def past_lines():
    # A past line has no time of its own. last_updated is when it was loaded into Azure SQL.
    return line_columns(
        spark.readStream.table(HISTORY)
        .withColumn("version_time", F.col("last_updated"))
    )


# ---------- 2. The table, filled by two flows ----------

dp.create_streaming_table(
    name=TARGET,
    comment="One row per line of an order, live and past. Join fact_orders for branch and status.",
    table_properties={"quality": "silver"},
)

# Every run: add the lines of new live orders.
dp.create_auto_cdc_flow(
    name="fact_order_items_live",
    target=TARGET,
    source="good_live_lines",
    keys=["order_id", "line_number"],       # an order sent twice lands on the same rows
    sequence_by="version_time",
    ignore_null_updates=True,               # must be the same on every flow into one table
    except_column_list=["version_time"],    # used for sorting, not stored
    stored_as_scd_type=1,
)

# One time: the lines of the two years of past orders. It runs again only if this name changes or
# after a full refresh of fact_order_items.
dp.create_auto_cdc_flow(
    name="fact_order_items_history",
    once=True,
    target=TARGET,
    source="past_lines",
    keys=["order_id", "line_number"],
    sequence_by="version_time",
    ignore_null_updates=True,
    except_column_list=["version_time"],
    stored_as_scd_type=1,
)
