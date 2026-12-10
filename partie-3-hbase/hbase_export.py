"""Prépare les commandes `put` HBase à partir de processed/ (jamais depuis raw, jamais une copie complète).

Usage : spark-submit hbase_export.py [base_hdfs]
Sortie : {base}/processed/hbase_puts/part-* (une commande `put` par ligne, à envoyer à `hbase shell -n`).
"""
import sys

from pyspark.sql import SparkSession, functions as F

BASE = sys.argv[1] if len(sys.argv) > 1 else "/user/hadoop/dora"
P = f"{BASE}/processed"
WINDOW_DAYS = 7
spark = SparkSession.builder.appName("hbase_export").config("spark.sql.shuffle.partitions", "4").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def put(table, rowkey, family_col, value, ts=None):
    """Une ligne `put` ; value est une colonne texte. ts : colonne de millisecondes pour les versions."""
    parts = [F.lit(f"put '{table}', '"), rowkey, F.lit(f"', '{family_col}', '"), value.cast("string"), F.lit("'")]
    if ts is not None:
        parts += [F.lit(", "), ts.cast("long").cast("string")]
    return F.concat(*parts).alias("cmd")


ev = spark.read.parquet(f"{P}/events")
max_date = ev.agg(F.max("event_date")).first()[0]
print("DERNIER_JOUR", max_date)

