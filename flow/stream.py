"""Ingest Kafka microbatches with a durable checkpoint, then reconcile the event log."""

import argparse
from pathlib import Path

from pyspark.sql import functions as F

from .lake import reconcile
from .report import publish
from .spark import session


def ingest(spark, broker, root):
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", broker)
        .option("subscribe", "df-wallet,df-bank")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .load()
        .select(
            F.substring("topic", 4, 10).alias("source"),
            F.coalesce(F.col("value").cast("string"), F.lit("")).alias("raw"),
            "topic",
            "partition",
            "offset",
            "timestamp",
        )
    )
    query = (
        stream.writeStream.format("delta")
        .option("checkpointLocation", f"{root}/checkpoint")
        .trigger(availableNow=True)
        .start(f"{root}/log")
    )
    query.awaitTermination()
    return spark.read.format("delta").load(f"{root}/log")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--broker", default="127.0.0.1:9092")
    parser.add_argument("--work", type=Path, default=Path("work/kafka"))
    args = parser.parse_args()
    root = args.work.resolve()
    s = session(stream=True)
    try:
        events = ingest(s, args.broker, root)
        gold, detail, meta = reconcile(s, events.select("source", "raw"), root / "lake")
        publish(gold, detail, meta, root / "public")
    finally:
        s.stop()


if __name__ == "__main__":
    main()
