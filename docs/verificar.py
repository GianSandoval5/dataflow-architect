"""Independent check of the synthetic CSV files and the published daily JSON.

Run from the repository root with Python 3.12 and SQLite >=3.39.
This deliberately excludes only the fixture IDs planted by the generator.
"""

import csv
import json
import sqlite3
import sys
from pathlib import Path

ROOT = Path(sys.argv[1] if len(sys.argv) > 1 else "work/scale")
SQL = """
WITH compared AS (
 SELECT COALESCE(w.day,b.day) AS day,
    CASE WHEN w.cents IS NULL THEN 'bank_only'
         WHEN b.cents IS NULL THEN 'wallet_only'
         WHEN b.cents=w.cents THEN 'ok'
         ELSE 'mismatch' END AS status,
    IFNULL(w.cents,0) AS wallet_cents,
    IFNULL(b.cents,0) AS bank_cents,
    IFNULL(w.copies,0)+IFNULL(b.copies,0) AS duplicates
 FROM wallet w FULL OUTER JOIN bank b ON w.id=b.id
)
SELECT day,status,COUNT(*) AS operations,SUM(duplicates) AS duplicates,
    SUM(wallet_cents) AS wallet_cents,SUM(bank_cents) AS bank_cents,
    SUM(wallet_cents-bank_cents) AS delta_cents,
    SUM(ABS(wallet_cents-bank_cents)) AS absolute_cents
FROM compared
GROUP BY day,status ORDER BY day,status
"""


def verify(root):
    report = json.loads((root / "public/report.json").read_text(encoding="utf8"))
    if not report.get("demo"):
        raise ValueError("Esta comprobación requiere el generador sintético.")
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    for src in ("wallet", "bank"):
        db.execute(
            f"CREATE TABLE {src}(id TEXT PRIMARY KEY,day TEXT,cents INTEGER,copies INTEGER DEFAULT 0)"
        )
        with (root / "demo" / (src + ".csv")).open(encoding="utf8") as f:
            reader = csv.reader(f)
            next(reader)
            db.executemany(
                f"""INSERT INTO {src}(id,day,cents) VALUES (?,?,?)
                 ON CONFLICT(id) DO UPDATE SET copies=copies+1""",
                (
                    row
                    for row in reader
                    if row[0] not in {"BAD-AMOUNT", "BAD-DATE", "CONFLICT"}
                ),
            )
    for expected, observed in zip(db.execute(SQL), report["daily"], strict=True):
        if dict(expected) != observed:
            raise ValueError(f"Descuadre en {expected['day']} {expected['status']}")
    db.close()
    print("OK · SQLite y Spark coinciden en los", len(report["daily"]), "grupos.")


if __name__ == "__main__":
    verify(ROOT)
