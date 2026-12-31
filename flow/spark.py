"""Local Spark with verified, pre-fetched Delta jars. No Ivy downloads at run time."""

import os
from pathlib import Path

from pyspark.sql import SparkSession


def session():
    jars = sorted(Path(os.getenv("DF_JARS", "jars")).resolve().glob("delta-*.jar"))
    if len(jars) != 2:
        raise RuntimeError("Faltan los dos JAR de Delta. Ejecuta python -m flow.jars")
    spark = (
        SparkSession.builder.appName("DataFlow")
        .master("local[2]")
        .config("spark.jars", ",".join(str(x) for x in jars))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
