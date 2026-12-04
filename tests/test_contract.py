import json
import unittest
from datetime import datetime, timezone

from app.events import classify
from app.pipeline import spark_session
from app.producer import sample_messages


class ContractTest(unittest.TestCase):
    def test_invalid_fields_and_json_types(self):
        spark = spark_session("contract-test")
        self.addCleanup(spark.stop)
        purchase = json.loads(sample_messages()[0])
        cases = [
            (purchase, None),
            ({"future_field": True, **purchase}, None),
            ({**purchase, "event_id": True}, "invalid_event_id"),
            ({**purchase, "customer_id": ""}, "invalid_customer_id"),
            ({**purchase, "event_time": "2026-02-30T12:00:00Z"}, "invalid_event_time"),
            ({**purchase, "amount_cents": "1299"}, "invalid_amount"),
            ({**purchase, "amount_cents": 12.5}, "invalid_amount"),
            ({**purchase, "currency": "usd"}, "invalid_currency"),
            ([], "malformed_record"),
            (None, "malformed_record"),
            ({}, "invalid_event_id"),
        ]
        records = [
            ("purchases", 0, i, datetime.now(timezone.utc), json.dumps(payload))
            for i, (payload, _) in enumerate(cases)
        ]
        frame = spark.createDataFrame(records, "topic STRING, partition INT, offset LONG, timestamp TIMESTAMP, value STRING")
        reasons = classify(frame).select("offset", "reason").orderBy("offset").collect()
        self.assertEqual([row.reason for row in reasons], [reason for _, reason in cases])
