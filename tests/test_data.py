import os
from pathlib import Path

import pytest

from flow import lake, report, sample
from flow.spark import session


@pytest.fixture(scope="module")
def spark():
    s = session()
    yield s
    s.stop()


def test_generator_limits(tmp_path):
    for n in (0, -1, 10000001):
        with pytest.raises(ValueError):
            sample.generate(tmp_path, n)


def test_reproducible(tmp_path):
    sample.generate(tmp_path, 1500)
    first = (tmp_path / "wallet.csv").read_bytes()
    sample.generate(tmp_path, 1500)
    assert first == (tmp_path / "wallet.csv").read_bytes()


def test_decimal_cents_and_dates(spark):
    values = [
        "a,2024-02-29,1",
        "b,2026-02-29,4",
        "=SUM,2025-01-01,1",
        "a,2025-01-01,123,",
        "b,2025-01-01,999999999999999999999",
        "d,2025-01-01,0.50",
        "e,2025-01-01,100000000",
        "x,2025-01-01,0",
    ]
    result = lake.normalized(
        spark.createDataFrame([("wallet", v) for v in values], ["source", "raw"])
    )
    assert [r.error for r in result.collect()] == [
        None,
        "invalid_day",
        "invalid_id",
        "columns",
        "invalid_amount",
        "invalid_amount",
        None,
        "invalid_amount",
    ]


def test_snapshot_and_retry(spark, tmp_path):
    w = tmp_path / "wallet.csv"
    b = tmp_path / "bank.csv"
    w.write_text(
        "id,day,cents\na,2026-03-01,500\na,2026-03-01,500\nb,2026-03-01,101\nc,2026-03-01,33\nx,2026-03-01,44\nd,2026-03-01,90\n=bad,2026-03-01,5\n"
    )
    b.write_text(
        "id,day,cents\na,2026-03-02,500\nb,2026-03-01,100\ne,2026-03-01,33\nx,2026-03-01,44\nx,2026-03-01,45\nd,2026-03-01,0\n"
    )
    for _ in range(2):
        gold, detail, meta = lake.run(spark, tmp_path, tmp_path / "lake")
        assert meta["issues"] == {"conflict": 3, "invalid_id": 1, "invalid_amount": 2}
        rows = {r.id: r for r in detail.collect()}
        assert sorted(rows) == list("abce")
        assert rows["a"].duplicates == 1 and rows["a"].status == "ok"
        assert str(rows["a"].day) == "2026-03-01"
        assert rows["b"].status == "mismatch" and rows["b"].delta_cents == 1
        assert rows["c"].status == "wallet_only" and rows["e"].status == "bank_only"
        totals = gold.collect()
        assert sum(r.delta_cents for r in totals) == 1
        assert sum(r.absolute_cents for r in totals) == 67
        report.publish(gold, detail, meta, tmp_path / "out")
        assert "/*DATAFLOW*/" not in (tmp_path / "out/index.html").read_text()
    b.write_text("id,day,cents\n")
    with pytest.raises(ValueError, match="ambos"):
        lake.run(spark, tmp_path, tmp_path / "lake")
    assert (
        spark.read.format("delta").load(str(tmp_path / "lake/gold/detail")).count() == 4
    )


def test_anomaly():
    daily = [
        dict(
            day=i,
            operations=100,
            status="mismatch",
            absolute_cents=2 if i < 29 else 9999999,
        )
        for i in range(30)
    ]
    assert report.outliers(daily[:13]) == []
    assert report.outliers(daily) == [29]


@pytest.mark.skipif(not os.getenv("TEST_DSN"), reason="Requires disposable PostgreSQL")
def test_payflow_and_rollback(tmp_path, monkeypatch):
    import psycopg

    from flow.payflow import export

    dsn = os.environ["TEST_DSN"]
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(
            "CREATE TABLE wallets(id int,kind text); CREATE TABLE journal(id int, sender int, posted_at timestamptz,cents bigint,seq int)"
        )
        db.execute(
            "INSERT INTO wallets VALUES(1,'fund'),(2,'demo'),(3,'contact'),(4,'person')"
        )
        db.execute(
            "INSERT INTO journal SELECT id,id,'2026-12-02T02:00:00Z',100,id FROM wallets"
        )
        export(dsn, tmp_path)
        assert Path(tmp_path, "wallet.csv").read_text().splitlines() == [
            "id,day,cents",
            "2,2026-12-01,100",
            "4,2026-12-01,100",
        ]
        item = dict(
            day="2026-12-01",
            status="ok",
            wallet_cents=100,
            bank_cents=100,
            operations=1,
            duplicates=0,
            delta_cents=0,
            absolute_cents=0,
        )
        report.postgres(dsn, [item])
        with pytest.raises(psycopg.errors.CheckViolation):
            report.postgres(dsn, [dict(item, delta_cents=1)])
        assert (
            db.execute("SELECT sum(wallet_cents) FROM reconciliation_daily").fetchone()[
                0
            ]
            == 100
        )
