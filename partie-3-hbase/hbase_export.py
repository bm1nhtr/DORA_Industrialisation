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

# 1. incidents : 1 ligne par incident, lien vers la partition HDFS qui contient le détail
inc = spark.read.parquet(f"{P}/incident_candidates")
rk_inc = F.concat(F.lit("incident#"), F.col("event_date").cast("string"), F.lit("#"), "incident_id")
link_inc = F.concat(F.lit(f"{P}/incident_candidates/event_date="), F.col("event_date").cast("string"))
incidents = None
for fam_col, val in [("identity:app_id", F.col("app_id")), ("identity:team_id", F.col("team_id")),
                     ("identity:hour", F.col("event_hour")), ("state:errors", F.col("errors")),
                     ("state:error_rate", F.col("error_rate")), ("links:hdfs", link_inc)]:
    c = inc.select(put("incidents", rk_inc, fam_col, val))
    incidents = c if incidents is None else incidents.union(c)

# 2. app_status : un `put` par jour et par application sur les 3 derniers jours, horodaté à la fin du jour (versions)
m = (spark.read.parquet(f"{P}/daily_app_metrics")
     .filter(F.col("event_date") > F.date_sub(F.lit(max_date), 3)))
ts_end = F.unix_timestamp(F.concat(F.col("event_date").cast("string"), F.lit(" 23:59:59"))) * 1000
status = None
for fam_col, val in [("state:error_rate", F.col("error_rate")), ("state:p95_response_ms", F.col("p95_response_ms")),
                     ("state:sla_breaches", F.col("sla_breaches")), ("audit:source_day", F.col("event_date"))]:
    c = m.select(put("app_status", F.col("app_id"), fam_col, val, ts_end))
    status = c if status is None else status.union(c)

