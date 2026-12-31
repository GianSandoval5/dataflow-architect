"""Export only the three fields needed from the PayFlow journal."""

import os
from pathlib import Path

import psycopg

QUERY = """COPY (
    SELECT j.id, to_char(j.posted_at AT TIME ZONE 'America/Lima','YYYY-MM-DD') AS day, j.cents
    FROM public.journal j JOIN public.wallets w ON w.id=j.sender
    WHERE w.kind IN ('demo','person') ORDER BY j.seq
) TO STDOUT WITH (FORMAT CSV, HEADER)"""


def export(dsn, folder):
    folder = Path(folder)
    folder.mkdir(exist_ok=True, parents=True)
    temp = folder / "wallet.part"
    with psycopg.connect(dsn) as db:
        db.execute("SET TRANSACTION READ ONLY")
        with db.cursor().copy(QUERY) as stream, temp.open("wb") as out:
            for chunk in stream:
                out.write(chunk)
    temp.replace(folder / "wallet.csv")


if __name__ == "__main__":
    export(os.environ["PAYFLOW_DSN"], "work/import")
