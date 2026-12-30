"""Bronze: land the live orders as they arrived. Pipeline code for Databricks.

    Event Hubs, hub live-orders  -->  ws_dbxproject2.restaurant_bronze.live_orders

One row is one message. Nothing is parsed, cleaned or removed here: silver does that.
Triggered mode: each run reads the messages that arrived since the last run, then stops.

Needs the secret live-read-connection in the scope restaurant-pipeline: the connection string of
the hub's Listen policy.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

NAMESPACE = "ho-ns-dbxproject"
HUB = "live-orders"
TABLE = "ws_dbxproject2.restaurant_bronze.live_orders"

connection = dbutils.secrets.get(scope="restaurant-pipeline", key="live-read-connection")

# Event Hubs can be read as if it were Kafka, which Spark supports out of the box.
KAFKA_OPTIONS = {
    "kafka.bootstrap.servers": f"{NAMESPACE}.servicebus.windows.net:9093",
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="$ConnectionString" password="{connection}";'),
    "kafka.request.timeout.ms": "60000",
    "kafka.session.timeout.ms": "30000",
    "subscribe": HUB,
    "startingOffsets": "earliest",       # first run only: later runs continue where they stopped
    "includeHeaders": "true",            # the channel label travels in the message headers
    "failOnDataLoss": "true",            # stop with an error if messages expired before we read them
}


def label(name):
    """Read a label that the sender put on the message.

    The Azure library sends a label with its type in front: byte A1 (short text), one byte for the
    length, then the text. A label from a Kafka sender is the text alone. This reads both.
    A message without the label gets NULL.
    """
    value = f"get(filter(headers, h -> h.key = '{name}'), 0).value"
    return F.expr(f"""
        CASE WHEN hex(substring({value}, 1, 1)) = 'A1'
             THEN CAST(substring({value}, 3) AS STRING)
             ELSE CAST({value} AS STRING)
        END""")


@dp.table(
    name=TABLE,
    comment="Live orders from all four channels, one row per message, exactly as they arrived.",
    table_properties={
        "quality": "bronze",
        # Event Hubs forgets messages after 7 days, so a full refresh would lose the older ones.
        "pipelines.reset.allowed": "false",
    },
)
@dp.expect("known channel", "channel IN ('POS', 'Glovo', 'Uber Eats', 'Bolt Food')")   # counts only
def live_orders():
    return (
        spark.readStream
        .format("kafka")
        .options(**KAFKA_OPTIONS)
        .load()
        .select(
            label("channel").alias("channel"),
            F.col("value").cast("string").alias("raw_message"),
            F.col("timestamp").alias("event_time"),          # when Event Hubs received it, UTC
            "partition",
            "offset",                                        # partition + offset = the key
            F.current_timestamp().alias("ingested_at"),
        )
    )
