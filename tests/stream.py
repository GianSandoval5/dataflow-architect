"""Exercise a fresh broker, resume with zero new offsets, then settle a late payment."""

import os
from tempfile import TemporaryDirectory

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from flow.lake import reconcile
from flow.spark import session
from flow.stream import ingest

broker = os.getenv("TEST_KAFKA", "127.0.0.1:9092")
conf = {"bootstrap.servers": broker}
admin = AdminClient(conf)
for future in admin.create_topics(
    [NewTopic("df-" + s, 1, 1) for s in ("bank", "wallet")], request_timeout=60
).values():
    future.result()
producer = Producer(conf)
for side, values in {
    "wallet": ["A,2026-10-01,500", "A,2026-10-01,500", "B,2026-10-01,11"],
    "bank": ["A,2026-10-01,500"],
}.items():
    for raw in values:
        producer.produce("df-" + side, raw)
assert producer.flush(10) == 0
s = session(stream=True)
with TemporaryDirectory() as root:

    def snapshot(expected):
        events = ingest(s, broker, root)
        assert (
            events.count()
            == events.select("topic", "partition", "offset").distinct().count()
            == expected
        )
        return events

    snapshot(4)
    snapshot(4)
    producer.produce("df-bank", "B,2026-10-02,11")
    assert producer.flush(10) == 0
    events = snapshot(5)
    g, detail, meta = reconcile(s, events.select("source", "raw"), root + "/lake")
    assert detail.count() == 2 and detail.where("status='ok'").count() == 2
    assert g.first().duplicates == 1 and g.first().delta_cents == 0
    print("OK Kafka checkpoint, late settlement, duplicate, Delta and reconciliation")
s.stop()
