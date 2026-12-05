"""Projet DORA : logs bruts -> qualité -> enrichissement -> indicateurs -> Parquet + audit.

Usage : spark-submit dora_pipeline.py [base_hdfs]   (défaut /user/hadoop/dora)
La zone raw n'est jamais écrite. Les sorties vont dans processed/ et audit/.
"""
import json
import sys
import time
import uuid
from datetime import datetime

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

BASE = sys.argv[1] if len(sys.argv) > 1 else "/user/hadoop/dora"
RAW = f"{BASE}/raw/application_logs/*/*/*/*.csv"
REF = f"{BASE}/reference"

# Seuils d'incident choisis sur le 99e centile des 25 920 cellules (app, jour, heure)
MIN_5XX, MIN_RATE = 5, 0.20

# 30 colonnes, toutes lues en texte puis converties : une valeur illisible devient un rejet nommé
COLS = ("event_id event_ts event_date event_hour app_id team_id service_name environment region "
        "endpoint event_type severity status_code response_time_ms bytes_in bytes_out request_id "
        "trace_id session_id user_type channel dependency deployment_id build_version host pod_name "
        "retry_count error_code is_sla_breach message").split()

spark = (SparkSession.builder.appName("dora_pipeline")
         .config("spark.sql.shuffle.partitions", "8")  # 900 000 lignes : 200 partitions seraient vides
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
t0 = time.time()
run_id = uuid.uuid4().hex[:12]


def read_ref(name):
    return spark.read.option("header", True).csv(f"{REF}/{name}/{name}.csv")


# ---------- 1. lecture ----------
raw = (spark.read.option("header", True).option("mode", "PERMISSIVE")
       .schema(", ".join(f"{c} string" for c in COLS)).csv(RAW)
       .withColumn("raw_record", F.to_json(F.struct(*COLS)))  # texte d'origine, gardé pour l'audit des rejets
       .withColumn("_path", F.input_file_name())
       .withColumn("path_date", F.regexp_replace(
           F.regexp_extract("_path", r"year=(\d{4})/month=(\d{2})/day=(\d{2})", 0),
           r"year=(\d{4})/month=(\d{2})/day=(\d{2})", "$1-$2-$3")))
n_files = raw.select("_path").distinct().count()

typed = (raw
         .withColumn("event_date_s", F.col("event_date"))
         .withColumn("event_ts", F.col("event_ts").cast("timestamp"))
         .withColumn("event_date", F.col("event_date").cast("date"))
         .withColumn("event_hour", F.col("event_hour").cast("int"))
         .withColumn("status_code", F.col("status_code").cast("int"))
         .withColumn("response_time_ms", F.col("response_time_ms").cast("int"))
         .withColumn("bytes_in", F.col("bytes_in").cast("long"))
         .withColumn("bytes_out", F.col("bytes_out").cast("long"))
         .withColumn("retry_count", F.col("retry_count").cast("int"))
         .withColumn("is_sla_breach", F.col("is_sla_breach").cast("boolean")))

# ---------- 2. qualité : une raison par règle, la première qui échoue gagne ----------
apps, teams = read_ref("applications"), read_ref("teams")
sla = read_ref("sla_contracts").withColumn("sla_ms", F.col("sla_ms").cast("int")).select("app_id", "sla_ms")
budgets = read_ref("team_budgets")
deploys = read_ref("deployments").select("deployment_id", F.col("deployed_at").cast("timestamp").alias("deployed_at"))

rules = [
    F.when(F.col("event_id").isNull() | (F.trim("event_id") == ""), "event_id_manquant"),
    F.when(F.col("event_ts").isNull(), "event_ts_invalide"),
    F.when(F.col("app_id").isNull() | (F.trim("app_id") == ""), "app_id_manquant"),
    F.when(F.col("_app_known").isNull(), "app_id_inconnu"),
    F.when(~F.trim(F.coalesce(F.col("severity"), F.lit(""))).isin("INFO", "WARN", "ERROR"), "severity_invalide"),
    F.when(F.col("status_code").isNull() | ~F.col("status_code").between(100, 599), "status_code_invalide"),
    F.when(F.col("response_time_ms").isNull() | (F.col("response_time_ms") < 0), "response_time_invalide"),
    F.when(F.col("event_date").isNull() | (F.col("event_date_s") != F.col("path_date")), "date_differente_du_chemin"),
]
# Le doublon ne se cherche que parmi les lignes déjà valides : une ligne cassée qui partage un event_id
# ne doit pas faire passer pour doublon la ligne saine (le rang se calcule sur les lignes valides seulement)
checked = (typed
           .join(F.broadcast(apps.select("app_id", F.lit(True).alias("_app_known"))), "app_id", "left")
           .withColumn("_base_reason", F.coalesce(*rules))
           .withColumn("_dup_key", F.when(F.col("_base_reason").isNull(), F.col("event_id")))
           .withColumn("_dup_rank", F.when(F.col("_base_reason").isNull(),
                                           F.row_number().over(Window.partitionBy("_dup_key").orderBy("event_ts", "_path"))))
           .withColumn("rejection_reason", F.coalesce(F.col("_base_reason"),
                                                      F.when(F.col("_dup_rank") > 1, "event_id_en_double")))
           .cache())  # réutilisé par 4 écritures et les comptes : sans cache, 4 relectures du CSV

n_in = checked.count()
valid_raw = checked.filter(F.col("rejection_reason").isNull())
rejected = checked.filter(F.col("rejection_reason").isNotNull())
by_reason = {r["rejection_reason"]: r["count"] for r in rejected.groupBy("rejection_reason").count().collect()}
n_rej = sum(by_reason.values())

# ---------- 3. enrichissement (référentiels minuscules : broadcast, pas de shuffle des logs) ----------
events = (valid_raw
          .join(F.broadcast(apps.select("app_id", "app_name", "criticality", "tier")), "app_id", "left")
          .join(F.broadcast(teams.select("team_id", "team_name", "domain")), "team_id", "left")
          .join(F.broadcast(sla), "app_id", "left")
          .join(F.broadcast(deploys), "deployment_id", "left")
          .withColumn("is_error", F.col("status_code") >= 500)
          .withColumn("sla_breach_calc", F.col("response_time_ms") > F.col("sla_ms"))
          .withColumn("before_deploy", F.col("event_ts") < F.col("deployed_at"))
          .select(*COLS,
                  "app_name", "criticality", "tier", "team_name", "domain", "sla_ms", "deployed_at",
                  "is_error", "sla_breach_calc", "before_deploy"))

# contrôles de cohérence : comptés dans le résumé, jamais des rejets
checks = events.agg(
    F.sum(F.when(F.col("sla_breach_calc") != F.col("is_sla_breach"), 1).otherwise(0)).alias("sla_mismatch"),
    F.sum(F.when(F.col("before_deploy"), 1).otherwise(0)).alias("before_deploy"),
    F.sum(F.when(F.col("severity").eqNullSafe("ERROR") & F.col("error_code").isNull(), 1).otherwise(0)).alias("error_sans_code"),
).first()

# ---------- 4. indicateurs ----------
daily_app = (events.groupBy("event_date", "app_id", "team_id")
             .agg(F.count("*").alias("events"),
                  F.sum(F.col("is_error").cast("int")).alias("errors"),
                  F.round(F.avg(F.col("is_error").cast("int")), 4).alias("error_rate"),
                  F.round(F.avg("response_time_ms"), 1).alias("avg_response_ms"),
                  F.expr("percentile_approx(response_time_ms, 0.95)").alias("p95_response_ms"),
                  F.sum(F.col("sla_breach_calc").cast("int")).alias("sla_breaches"),
                  F.sum(F.col("is_sla_breach").cast("int")).alias("sla_breaches_flag")))

daily_team = (daily_app.groupBy("event_date", "team_id")
              .agg(F.sum("events").alias("events"), F.sum("errors").alias("errors"),
                   F.sum("sla_breaches").alias("sla_breaches"))
              .withColumn("error_rate", F.round(F.col("errors") / F.col("events"), 4))
              .join(F.broadcast(teams.select("team_id", "team_name")), "team_id", "left")
              .join(F.broadcast(budgets.select("team_id", F.col("annual_budget").cast("long"),
                                               F.col("run_budget").cast("long"))), "team_id", "left"))

incidents = (events.groupBy("event_date", "event_hour", "app_id", "team_id")
             .agg(F.count("*").alias("events"), F.sum(F.col("is_error").cast("int")).alias("errors"))
             .withColumn("error_rate", F.round(F.col("errors") / F.col("events"), 4))
             .filter((F.col("errors") >= MIN_5XX) & (F.col("error_rate") >= MIN_RATE))
             .withColumn("incident_id", F.concat_ws("-", "app_id", F.col("event_date").cast("string"),
                                                    F.lpad(F.col("event_hour").cast("string"), 2, "0"))))

# ---------- 5. écritures : un fichier Parquet par jour (repartition avant partitionBy) ----------
def write_parquet(df, name, part="event_date"):
    (df.repartition(part).write.mode("overwrite").partitionBy(part).parquet(f"{BASE}/processed/{name}"))


write_parquet(events, "events")
write_parquet(daily_app, "daily_app_metrics")
write_parquet(daily_team, "daily_team_metrics")
write_parquet(incidents, "incident_candidates")
n_inc = incidents.count()

rej_out = rejected.select("event_id", "app_id", "path_date", "rejection_reason", "raw_record")
(rej_out.repartition("path_date").write.mode("overwrite").partitionBy("path_date")
 .parquet(f"{BASE}/audit/rejected_logs"))

# ---------- 6. résumé d'exécution (ajout seulement) ----------
summary = {
    "run_id": run_id, "base": BASE, "input_files": n_files, "rows_in": n_in,
    "rows_valid": n_in - n_rej, "rows_rejected": n_rej,
    "rejected_by_reason": json.dumps(by_reason, sort_keys=True),
    "warn_sla_flag_mismatch": int(checks["sla_mismatch"] or 0),
    "warn_events_before_deploy": int(checks["before_deploy"] or 0),
    "info_error_without_code": int(checks["error_sans_code"] or 0),
    "incidents": n_inc, "min_5xx": MIN_5XX, "min_error_rate": MIN_RATE,
    "duration_s": round(time.time() - t0, 1), "run_ts": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    "run_date": datetime.now().strftime("%Y-%m-%d"),
}
(spark.createDataFrame([summary]).coalesce(1).write.mode("append").partitionBy("run_date")
 .parquet(f"{BASE}/audit/run_summary"))
print("RUN_SUMMARY", json.dumps(summary, ensure_ascii=False))
spark.stop()
