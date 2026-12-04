"""Run the lake writer or the PostgreSQL projection as a Structured Streaming query."""

import argparse
import os
import time

from pyspark.sql import SparkSession, functions as F

from app.events import LAKE_SCHEMA, classify
from app.postgres import project_batch


def spark_session(job):
    builder = (SparkSession.builder.appName(f"stream-forge-{job}")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "4")))
    if region := os.getenv("AWS_REGION"):
        builder = builder.config("spark.hadoop.fs.s3a.endpoint.region", region)
    if endpoint := os.getenv("S3_ENDPOINT"):
        builder = (builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
                   .config("spark.hadoop.fs.s3a.path.style.access", "true")
                   .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(endpoint.startswith("https://")).lower()))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def wait_for_manifest(spark, lake_path):
    # A file stream must attach to the sink root and discover its commit log.
    # Listing individual day partitions could include files from aborted batches.
    path = spark._jvm.org.apache.hadoop.fs.Path(lake_path.rstrip("/") + "/_spark_metadata")
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    print(f"Waiting for lake metadata at {lake_path}", flush=True)
    while not fs.exists(path):
        time.sleep(2)


def start_query(spark, job, available_now=False):
    lake = os.environ["LAKE_PATH"]
    checkpoint = os.environ["CHECKPOINT_ROOT"].rstrip("/") + "/" + job
    if job == "ingest":
        records = (spark.readStream.format("kafka")
                   .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
                   .option("subscribe", os.environ["KAFKA_TOPIC"])
                   .option("startingOffsets", "earliest")
                   .option("failOnDataLoss", "true")
                   .option("maxOffsetsPerTrigger", 10000).load())
        output = (classify(records).withWatermark("broker_time", "24 hours")
                  .dropDuplicatesWithinWatermark(["dedup_key"]).drop("dedup_key"))
        writer = (output.writeStream.format("parquet").partitionBy("event_date")
                  .option("path", lake))
    else:
        wait_for_manifest(spark, lake)
        accepted = (spark.readStream.schema(LAKE_SCHEMA).format("parquet").load(lake)
                    .where(F.col("record_kind") == "accepted"))
        writer = accepted.writeStream.foreachBatch(project_batch)

    writer = writer.queryName(job).outputMode("append").option("checkpointLocation", checkpoint)
    if available_now:
        return writer.trigger(availableNow=True).start()
    return writer.trigger(processingTime="5 seconds").start()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", choices=["ingest", "project"])
    parser.add_argument("--available-now", action="store_true", help="Drain the current input and exit.")
    args = parser.parse_args()
    spark = spark_session(args.job)
    try:
        start_query(spark, args.job, args.available_now).awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
