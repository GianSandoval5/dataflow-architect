"""Manual Airflow DAG. Gate the local Gold export before archiving in RustFS."""

from datetime import datetime, timezone

from airflow.sdk import dag, task


@dag(
    dag_id="dataflow_archive",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
)
def dataflow_archive():
    @task
    def audit():
        import csv
        import hashlib
        import json
        from pathlib import Path

        folder = Path("/lake/public")
        buf = (folder / "daily.csv").read_bytes()
        rows = list(csv.DictReader(buf.decode().splitlines()))
        report = json.loads((folder / "report.json").read_text())
        if not rows or len(rows) != len(report["daily"]):
            raise ValueError("Incomplete export")
        for row, item in zip(rows, report["daily"]):
            if row != {k: str(v) for k, v in item.items()} or int(
                row["wallet_cents"]
            ) - int(row["bank_cents"]) != int(row["delta_cents"]):
                raise ValueError("Gold CSV and report diverge")
        return hashlib.sha256(buf).hexdigest()

    @task
    def archive(digest):
        import hashlib
        import os
        from pathlib import Path

        import boto3
        from botocore.config import Config
        from botocore.exceptions import ClientError

        data = Path("/lake/public/daily.csv").read_bytes()
        if hashlib.sha256(data).hexdigest() != digest:
            raise ValueError("Snapshot changed during audit")
        client = boto3.client(
            "s3",
            endpoint_url="http://storage:9000",
            region_name="us-east-1",
            aws_access_key_id="archive-admin",
            aws_secret_access_key=os.environ["ARCHIVE_SECRET"],
            config=Config(s3={"addressing_style": "path"}),
        )
        bucket = "dataflow-gold"
        try:
            client.head_bucket(Bucket=bucket)
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                raise
            client.create_bucket(Bucket=bucket)
        obj = {"Bucket": bucket, "Key": f"snapshots/{digest}/daily.csv"}
        client.put_object(**obj, Body=data, ContentType="text/csv")
        saved = client.get_object(**obj)["Body"].read()
        if saved != data:
            raise ValueError("Archive readback failed")
        print("Verified Gold snapshot", obj["Key"])
        return obj["Key"]

    archive(audit())


pipeline = dataflow_archive()
if __name__ == "__main__":
    result = pipeline.test()
    if result.state != "success":
        raise RuntimeError("Airflow failed")
