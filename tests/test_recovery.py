"""Live contract and restart tests. Requires Kafka, PostgreSQL and the Spark connectors."""

import json
import os
import unittest
from unittest.mock import patch
from uuid import uuid4

import psycopg
from kafka.admin import KafkaAdminClient, NewTopic
from pyspark.sql.utils import StreamingQueryException

from app.pipeline import spark_session, start_query
from app.postgres import project_batch
from app.producer import publish, sample_messages


class RecoveryTest(unittest.TestCase):
    def test_restart_and_projection_replay(self):
        prefix = "test-" + uuid4().hex
        brokers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        # Sibling roots keep test data out of the demo lake and checkpoints.
        lake = os.environ["LAKE_PATH"].rstrip("/") + "-tests/" + prefix
        checkpoints = os.environ["CHECKPOINT_ROOT"].rstrip("/") + "-tests/" + prefix
        admin = KafkaAdminClient(bootstrap_servers=brokers)
        self.addCleanup(admin.close)
        admin.create_topics([NewTopic(prefix, 2, 1, topic_configs={
            "message.timestamp.type": "LogAppendTime"
        })])
        self.addCleanup(admin.delete_topics, [prefix])

        with patch.dict(os.environ, KAFKA_TOPIC=prefix, LAKE_PATH=lake, CHECKPOINT_ROOT=checkpoints):
            spark = spark_session("recovery-test")
            self.addCleanup(spark.stop)

            def drain(job):
                query = start_query(spark, job, available_now=True)
                try:
                    self.assertTrue(query.awaitTermination(120), f"{job} timed out")
                finally:
                    if query.isActive:
                        query.stop()

            def purchases():
                with psycopg.connect(os.environ["POSTGRES_DSN"]) as conn:
                    return conn.execute(
                        "SELECT event_id, amount_cents FROM purchase_events "
                        "WHERE event_id LIKE %s ORDER BY event_id", (prefix + "-%",)
                    ).fetchall()

            fixtures = sample_messages(prefix)
            # Match a fresh deployment: the projector attaches before any day partitions exist.
            manifest = spark._jvm.org.apache.hadoop.fs.Path(lake + "/_spark_metadata")
            manifest.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).mkdirs(manifest)
            projector = start_query(spark, "project")
            try:
                publish(fixtures, brokers, prefix)
                drain("ingest")
                projector.processAllAvailable()
            finally:
                projector.stop()
            self.assertEqual(purchases(), [(prefix + "-001", 1299), (prefix + "-002", 450)])

            # A fresh query with the same checkpoint must remember prior event IDs.
            new_event = {**json.loads(fixtures[0]), "event_id": prefix + "-004", "amount_cents": 999}
            publish([fixtures[0], json.dumps(new_event)], brokers, prefix)
            drain("ingest")
            lake_rows = spark.read.parquet(lake).collect()
            accepted = [r for r in lake_rows if r.record_kind == "accepted"]
            rejected = [r for r in lake_rows if r.record_kind == "rejected"]
            self.assertCountEqual([r.event_id for r in accepted], [
                prefix + "-001", prefix + "-002", prefix + "-004",
            ])
            self.assertEqual({str(r.event_date) for r in accepted}, {"2026-06-01", "2026-06-02"})
            self.assertCountEqual([r.reason for r in rejected], ["invalid_amount", "malformed_record"])
            self.assertCountEqual([r.raw_payload for r in rejected], fixtures[-2:])

            def fail_after_commit(frame, batch_id):
                project_batch(frame, batch_id)
                raise RuntimeError("simulated failure after PostgreSQL commit")

            with patch("app.pipeline.project_batch", fail_after_commit):
                with self.assertRaisesRegex(StreamingQueryException, "simulated failure after PostgreSQL commit"):
                    drain("project")
            expected = [(prefix + "-001", 1299), (prefix + "-002", 450), (prefix + "-004", 999)]
            self.assertEqual(purchases(), expected)
            drain("project")
            self.assertEqual(purchases(), expected)

        # Delete only this test's records after success. Preserve failures for inspection.
        with psycopg.connect(os.environ["POSTGRES_DSN"]) as conn:
            conn.execute("DELETE FROM purchase_events WHERE event_id LIKE %s", (prefix + "-%",))
        for root in (lake, checkpoints):
            path = spark._jvm.org.apache.hadoop.fs.Path(root)
            path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).delete(path, True)


if __name__ == "__main__":
    unittest.main()
