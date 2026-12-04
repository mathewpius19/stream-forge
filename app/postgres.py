"""Project accepted records into the operational store."""

import os
from itertools import chain, islice

import psycopg
from pyspark.sql import DataFrame

COLUMNS = ("event_id", "customer_id", "event_time", "amount_cents", "currency")
INSERT_EVENT = """
    INSERT INTO purchase_events (event_id, customer_id, event_time, amount_cents, currency)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (event_id) DO NOTHING
"""


def insert_partition(rows):
    first = next(rows, None)
    if first is None:
        return
    values = chain([first], rows)
    with psycopg.connect(os.environ["POSTGRES_DSN"], options="-c timezone=UTC") as conn:
        with conn.cursor() as cur:
            while chunk := list(islice(values, 500)):
                cur.executemany(INSERT_EVENT, chunk)


def project_batch(frame: DataFrame, batch_id: int) -> None:
    frame.select(*COLUMNS).foreachPartition(insert_partition)
