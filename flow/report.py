"""Publish the reconciled daily mart and a self-contained interactive report."""

import csv
import io
import json
import os
import re
from collections import defaultdict
from pathlib import Path

from sklearn.ensemble import IsolationForest


def outliers(records):
    features = defaultdict(lambda: [0, 0, 0])
    for row in records:
        v = features[row["day"]]
        v[0] += row["operations"]
        if row["status"] != "ok":
            v[1] += row["operations"]
        v[2] += row["absolute_cents"]
    if len(features) < 14:
        return []
    x = [[n, exceptions / n, cents / n] for n, exceptions, cents in features.values()]
    model = IsolationForest(random_state=42, contamination=0.07, n_jobs=1)
    labels = model.fit_predict(x)
    return [day for day, label in zip(features, labels) if label == -1]


def postgres(dsn, records):
    import psycopg

    with psycopg.connect(dsn) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS reconciliation_daily (
        day date, status text, operations bigint NOT NULL, duplicates bigint NOT NULL,
        wallet_cents bigint NOT NULL, bank_cents bigint NOT NULL, delta_cents bigint NOT NULL,
        absolute_cents bigint NOT NULL, PRIMARY KEY(day,status),
        CHECK(wallet_cents-bank_cents=delta_cents AND absolute_cents>=abs(delta_cents)))""")
        db.execute("LOCK TABLE reconciliation_daily IN EXCLUSIVE MODE")
        db.execute("DELETE FROM reconciliation_daily")
        with db.cursor() as cur:
            cur.executemany(
                """INSERT INTO reconciliation_daily VALUES
              (%(day)s,%(status)s,%(operations)s,%(duplicates)s,%(wallet_cents)s,
               %(bank_cents)s,%(delta_cents)s,%(absolute_cents)s)""",
                records,
            )


def atomic(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(data, encoding="utf-8")
    tmp.replace(path)


def publish(gold, detail, meta, output):
    output = Path(output)
    output.mkdir(exist_ok=True, parents=True)
    records = [r.asDict() for r in gold.orderBy("day", "status").collect()]
    preview = [
        r.asDict()
        for r in detail.where("status != 'ok'")
        .orderBy("day", "status", "id")
        .limit(50)
        .collect()
    ]
    meta = dict(meta, daily=records, examples=preview, anomalies=outliers(records))
    data = json.dumps(
        meta, default=str, ensure_ascii=False, separators=(",", ":")
    ).replace("<", "\\u003c")
    template = (Path(__file__).resolve().parents[1] / "web" / "index.html").read_text(
        encoding="utf-8"
    )
    html, matches = re.subn(r"/\*DATAFLOW\*/\s*null", lambda _: data, template)
    if matches != 1:
        raise ValueError("Plantilla de informe inválida")
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(records[0]))
    writer.writeheader()
    writer.writerows(records)
    if os.getenv("MART_DSN"):
        postgres(os.environ["MART_DSN"], records)
    atomic(output / "daily.csv", buf.getvalue())
    atomic(output / "report.json", data)
    atomic(output / "index.html", html)
    print(
        json.dumps(
            {
                **{k: v for k, v in meta.items() if k in ("input", "issues")},
                "operations": sum(r["operations"] for r in records),
                "duplicates": sum(r["duplicates"] for r in records),
                "matched": sum(r["operations"] for r in records if r["status"] == "ok"),
            }
        )
    )
