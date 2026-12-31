"""Same Spark transformations in local mode and Databricks. Values are PEN cents."""

from pyspark.sql import functions as F

HEADER = "id,day,cents"
STATES = ("ok", "mismatch", "wallet_only", "bank_only")


def raw(spark, folder):
    def read(source):
        return (
            spark.read.text(f"{folder}/{source}.csv")
            .where(F.col("value") != HEADER)
            .select(F.lit(source).alias("source"), F.col("value").alias("raw"))
        )

    return read("wallet").unionByName(read("bank"))


def normalized(bronze):
    parts = F.split("raw", ",", -1)
    item = F.get(parts, 0)
    day = F.get(parts, 1)
    cents = F.get(parts, 2)
    valid_id = item.rlike(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
    invalid = (
        F.when(~valid_id, "invalid_id")
        .when(F.size(parts) != 3, "columns")
        .when(
            ~day.rlike(r"^\d{4}-\d{2}-\d{2}$")
            | day.try_cast("date").isNull()
            | (day < "1900-01-01"),
            "invalid_day",
        )
        .when(
            ~cents.rlike(r"^[0-9]{1,9}$")
            | ~cents.try_cast("long").between(1, 100000000),
            "invalid_amount",
        )
    )
    return bronze.select(
        "*",
        F.when(valid_id, item).alias("id"),
        day.try_cast("date").alias("day"),
        cents.try_cast("long").alias("cents"),
        invalid.alias("error"),
    )


def silver(rows):
    # One group covers both sources. Withhold the entire ID if either side is ambiguous.
    def first_last(side):
        v = F.when(F.col("source") == side, F.struct("day", "cents"))
        return [F.min(v).alias(side), F.max(v).alias(side + "_last")]

    grouped = (
        rows.where("id is not null")
        .groupBy("id")
        .agg(
            *first_last("wallet"),
            *first_last("bank"),
            F.count("*").alias("lines"),
            F.max("error").alias("reason"),
        )
    )
    conflict = ~F.col("wallet").eqNullSafe(F.col("wallet_last")) | ~F.col(
        "bank"
    ).eqNullSafe(F.col("bank_last"))
    return grouped.withColumn(
        "reason", F.coalesce("reason", F.when(conflict, "conflict"))
    ).select(
        "id",
        "lines",
        "reason",
        F.col("wallet.day").alias("wallet_day"),
        F.col("bank.day").alias("bank_day"),
        F.col("wallet.cents").alias("wallet_cents"),
        F.col("bank.cents").alias("bank_cents"),
    )


def classify(valid):
    w, b = F.col("wallet_cents"), F.col("bank_cents")
    return (
        valid.withColumn("day", F.coalesce("wallet_day", "bank_day"))
        .withColumn(
            "status",
            F.when(w.isNull(), "bank_only")
            .when(b.isNull(), "wallet_only")
            .when(w != b, "mismatch")
            .otherwise("ok"),
        )
        .withColumn("delta_cents", F.coalesce(w, F.lit(0)) - F.coalesce(b, F.lit(0)))
        .withColumn(
            "duplicates",
            F.col("lines") - w.isNotNull().cast("int") - b.isNotNull().cast("int"),
        )
    )


def daily(detail):
    return detail.groupBy("day", "status").agg(
        F.count("*").alias("operations"),
        F.sum("duplicates").alias("duplicates"),
        F.sum(F.coalesce("wallet_cents", F.lit(0))).alias("wallet_cents"),
        F.sum(F.coalesce("bank_cents", F.lit(0))).alias("bank_cents"),
        F.sum("delta_cents").alias("delta_cents"),
        F.sum(F.abs("delta_cents")).alias("absolute_cents"),
    )


def run(spark, folder, lake):
    return reconcile(spark, raw(spark, folder), lake)


def reconcile(spark, events, lake):
    def materialize(df, table):
        path = f"{lake}/{table}"
        df.write.format("delta").mode("overwrite").save(path)
        return spark.read.format("delta").load(path)

    bronze = materialize(events, "bronze/events")
    counts = {r.source: r["count"] for r in bronze.groupBy("source").count().collect()}
    if set(counts) != {"wallet", "bank"}:
        raise ValueError("Se requieren ambos archivos con datos")
    rows = normalized(bronze)
    groups = silver(rows)
    rejected = groups.where("reason is not null").select("id", "reason")
    bad = (
        rows.join(rejected, "id", "left")
        .where("reason is not null or id is null")
        .select("source", "id", "raw", F.coalesce("error", "reason").alias("cause"))
    )
    quarantine = materialize(bad, "quarantine/events")
    valid = materialize(
        groups.where("reason is null").drop("reason"), "silver/payments"
    )
    detail = materialize(classify(valid), "gold/detail")
    summary = daily(detail)
    metrics = summary.agg(
        F.sum("operations").alias("ops"),
        F.sum("duplicates").alias("copies"),
        F.sum("wallet_cents").alias("w"),
        F.sum("bank_cents").alias("b"),
        F.sum("delta_cents").alias("diff"),
        F.sum(
            F.when(
                F.col("status").isin("ok", "mismatch"), F.col("operations")
            ).otherwise(0)
        ).alias("paired"),
        F.countDistinct("day").alias("days"),
    ).first()
    quality = {
        r.cause: r["count"] for r in quarantine.groupBy("cause").count().collect()
    }
    if not metrics.ops or metrics.days > 3660:
        raise ValueError("Se esperan datos válidos de hasta 3660 días")
    if metrics.w - metrics.b != metrics.diff:
        raise ValueError("Descuadre de importes")
    expected = metrics.ops + metrics.paired + metrics.copies + sum(quality.values())
    # Both matched and unequal-amount pairs have two source rows.
    if sum(counts.values()) != expected:
        raise ValueError("Descuadre de filas")
    gold = materialize(summary, "gold/daily")
    return gold, detail, {"input": counts, "issues": quality}
