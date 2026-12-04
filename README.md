# StreamForge

StreamForge processes purchase events from Kafka with PySpark Structured Streaming. It validates each JSON payload, deduplicates event IDs, and writes date-partitioned Parquet to a data lake. A second stream reads committed Parquet files and inserts accepted purchases into PostgreSQL. The two streams have independent checkpoints, so a database outage can be recovered from the lake.

## Run locally

Install Docker with Compose v2. From the repository root:

```bash
docker compose up --build -d
docker compose run --rm producer
docker compose exec postgres psql -U streamforge -d streamforge \
  -c 'SELECT event_id, amount_cents, currency FROM purchase_events ORDER BY event_id;'
```

Spark takes a moment to start. Repeat the query after the first microbatch. The producer sends five messages. Two purchases reach PostgreSQL, one repeated purchase is deduplicated, and two rejections are recorded in Parquet.

| event_id | amount_cents | currency |
| --- | ---: | --- |
| order-001 | 1299 | USD |
| order-002 | 450 | USD |

The local demo uses a named volume for the lake. Inspect the day partitions with `docker compose exec ingest ls /data/lake`. Follow progress with `docker compose logs -f ingest project`. Stop with `docker compose down`. The Kafka log, lake, checkpoints and database are in persistent volumes.

## Purchase contract

```json
{"event_id":"order-001","customer_id":"customer-01","event_time":"2026-06-01T12:30:00Z","amount_cents":1299,"currency":"USD"}
```

Both IDs are strings of up to 64 characters. They start with an ASCII letter and may contain letters, digits, hyphens and underscores. Time uses UTC to whole seconds. Amounts are positive signed 64-bit integers in minor currency units. Currency is a three-letter uppercase string. Additional fields are ignored.

Every output row carries its Kafka topic, partition, offset and broker timestamp. Accepted purchases are partitioned by UTC event date. Rejections are partitioned by UTC broker date and retain the reason and original JSON text. Spark uses Kafka append time for the 24-hour deduplication watermark, so a historical purchase can be ingested today.

## Use Amazon S3

Choose an existing bucket and a **fresh prefix and checkpoint root** for the new stream. Supply AWS credentials through the environment or the runtime's IAM role. Both Spark jobs need access to the lake. The ingestion job writes data files and the Spark commit log.

```bash
export AWS_REGION=us-west-2
export LAKE_PATH=s3a://your-bucket/streamforge/purchases
export CHECKPOINT_ROOT=file:///data/checkpoints-s3
docker compose up --build -d
docker compose run --rm producer
```

The image includes the Kafka connector for Spark 4.0.4 and the S3A connector for its Hadoop 3.4.1 runtime. For an S3-compatible service, set `S3_ENDPOINT` to a URL reachable from the containers. Checkpoints default to a persistent local volume for this single-host deployment. Multiple hosts require checkpoint storage shared by the relevant Spark processes.

## Recovery and replay

- **Kafka to Parquet.** Spark checkpoints offsets and deduplication state. Its file sink keeps a commit log at the lake root. Keep the ingest checkpoint and lake together. Start a new ingestion from a fresh pair. Run a single writer for each pair.
- **Duplicate identity.** Producers must reuse an ID only for the same immutable purchase. Spark keeps bounded state, so an ID can appear in the lake again after state eviction. Records behind the broker-time watermark may be dropped. PostgreSQL retains a primary key on `event_id` for the lifetime of the row.
- **Parquet to PostgreSQL.** The projector reads the lake root through Spark's file source. Each nonempty Spark partition inserts in a PostgreSQL transaction. If the database commits and the driver fails before checkpointing, Spark retries the batch and the primary key absorbs repeated inserts. PostgreSQL can temporarily lag the lake. To rebuild an empty database, apply `sql/init.sql` and start the projector with a fresh projector checkpoint against the existing lake.
- **Restarts.** Use `docker compose restart ingest project` to resume the demo. Ingestion starts at the earliest retained Kafka offsets on its first run and resumes from checkpointed offsets afterward. An unavailable checkpointed Kafka offset fails the query so the gap is visible.

## Verify the pipeline

```bash
docker compose run --build --rm test
```

The tests start local Spark sessions, exercise the purchase contract, and run a recovery scenario against the configured Kafka broker, lake and PostgreSQL database. The recovery test uses its own topic and paths. It submits a duplicate after restarting ingestion, checks the Parquet day partitions and rejected payloads, then raises an intentional error after PostgreSQL commits. The test restarts the projector on the same checkpoint and checks the exact rows. An error containing `simulated failure after PostgreSQL commit` is expected during that test.
