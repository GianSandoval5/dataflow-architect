"""Pack the exact tested PySpark engine into an importable source notebook."""

from pathlib import Path

root = Path(__file__).resolve().parents[1]
engine = (root / "flow/lake.py").read_text(encoding="utf8")
notebook = (
    """# Databricks notebook source
"""
    + engine
    + """
# COMMAND ----------
import json

dbutils.widgets.text("root","")
root = dbutils.widgets.get("root").rstrip("/")
if not root.startswith("abfss://dataflow@") or not root.endswith(".dfs.core.windows.net"):
    raise ValueError("Indica la raíz de ADLS Gen2")
for source in ("wallet","bank"):
    path = f"{root}/landing/{source}.csv"
    if spark.read.text(path).first().value != HEADER:
        raise ValueError(f"Cabecera inválida en {source}")
gold, _, checks = run(spark,root+"/landing",root+"/lake")
print(checks)
payload = json.dumps([row.asDict() for row in gold.orderBy("day","status").collect()],default=str)
if len(payload.encode("utf8")) > 1500000:
    raise ValueError("Resumen demasiado grande para esta ruta. Particiona el intervalo.")
dbutils.notebook.exit(payload)
"""
)
compile(notebook, "Reconcile.py", "exec")
target = root / "work/Reconcile.py"
target.parent.mkdir(exist_ok=True)
target.write_text(notebook, encoding="utf8")
print(target)
