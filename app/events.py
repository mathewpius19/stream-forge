"""Turn Kafka records into validated purchase events or traceable rejections."""

from pyspark.sql import DataFrame, functions as F

# Include the partition column so the schema also works before the first day exists.
LAKE_SCHEMA = """
    record_kind STRING, reason STRING, raw_payload STRING, event_id STRING,
    customer_id STRING, event_time TIMESTAMP, amount_cents BIGINT, currency STRING,
    topic STRING, partition INT, offset BIGINT, broker_time TIMESTAMP, event_date DATE
"""
ID_PATTERN = r"^[A-Za-z][A-Za-z0-9_-]{0,63}$"
TIME_PATTERN = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$"
TIME_FORMAT = "yyyy-MM-dd'T'HH:mm:ssX"


def typed_field(name, data_type):
    """Require the original JSON type before Spark can coerce it during extraction."""
    value = F.try_variant_get("payload", "$." + name, "variant")
    return F.when(F.schema_of_variant(value) == data_type, value.cast(data_type))


def classify(records: DataFrame) -> DataFrame:
    """Keep source coordinates and preserve the original JSON for rejected rows."""
    rows = records.select(
        "topic", "partition", "offset", F.col("timestamp").alias("broker_time"),
        F.col("value").cast("string").alias("raw_payload"),
    ).withColumn("payload", F.try_parse_json("raw_payload"))

    rows = rows.select(
        "*", typed_field("event_id", "STRING").alias("event_id"),
        typed_field("customer_id", "STRING").alias("customer_id"),
        typed_field("amount_cents", "BIGINT").alias("amount_cents"),
        typed_field("currency", "STRING").alias("currency"),
        typed_field("event_time", "STRING").alias("time_text"),
    ).withColumn("event_time", F.try_to_timestamp("time_text", F.lit(TIME_FORMAT)))

    def matches(name, pattern):
        return F.coalesce(F.col(name).rlike(pattern), F.lit(False))

    reason = (
        F.when(F.col("payload").isNull() | ~F.schema_of_variant("payload").startswith("OBJECT<"),
               "malformed_record")
        .when(~matches("event_id", ID_PATTERN), "invalid_event_id")
        .when(~matches("customer_id", ID_PATTERN), "invalid_customer_id")
        .when(F.col("event_time").isNull() | ~matches("time_text", TIME_PATTERN), "invalid_event_time")
        .when(F.col("amount_cents").isNull() | (F.col("amount_cents") <= 0), "invalid_amount")
        .when(~matches("currency", "^[A-Z]{3}$"), "invalid_currency")
    )
    rows = rows.withColumn("reason", reason)
    accepted = F.col("reason").isNull()
    return rows.select(
        F.when(accepted, F.concat(F.lit("event:"), "event_id")).otherwise(
            F.concat_ws(":", F.lit("reject"), "topic", "partition", "offset")
        ).alias("dedup_key"),
        F.when(accepted, "accepted").otherwise("rejected").alias("record_kind"),
        "reason", F.when(~accepted, F.col("raw_payload")).alias("raw_payload"),
        "event_id", "customer_id", "event_time", "amount_cents", "currency",
        "topic", "partition", "offset", "broker_time",
        F.to_date(F.when(accepted, F.col("event_time")).otherwise(F.col("broker_time"))).alias("event_date"),
    )
