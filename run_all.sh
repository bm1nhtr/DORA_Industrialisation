#!/usr/bin/env bash
# Relance tout le projet DORA depuis le répertoire datalake/ fourni.
# Dans le conteneur : bash run_all.sh [base_hdfs]   (dossier projet copié dans /tmp/dora, datalake dans /tmp/datalake)
# Sur le cluster : changer BASE (/user/<compte>/datalake) et retirer --num-executors 1 --executor-memory 512m.
set -euo pipefail
cd "$(dirname "$0")"
BASE=${1:-/user/hadoop/dora}
DATALAKE=${DATALAKE:-/tmp/datalake}
SPARK="spark-submit --master yarn --deploy-mode client --num-executors 1 --executor-memory 512m --driver-memory 768m"
JDBC="jdbc:hive2://localhost:10000/default;auth=noSasl"

echo "== 1. HDFS : zones raw, reference (immuables), processed, audit"
hdfs dfs -mkdir -p "$BASE/processed" "$BASE/audit"
hdfs dfs -test -d "$BASE/raw" || hdfs dfs -put "$DATALAKE/raw" "$DATALAKE/reference" "$BASE/"

echo "== 2. Spark : qualité, enrichissement, indicateurs, Parquet, audit"
$SPARK partie-1-spark/dora_pipeline.py "$BASE" 2>&1 | grep RUN_SUMMARY

echo "== 3. Hive : tables externes (chemins adaptés à BASE)"
sed "s#/user/hadoop/dora#$BASE#g" partie-2-hive/01_tables.hql > /tmp/01_tables.hql
beeline -u "$JDBC" -n hadoop -f /tmp/01_tables.hql > /tmp/hive_ddl.log 2>&1
echo "partitions Hive : $(beeline -u "$JDBC" -n hadoop --silent=true --outputformat=tsv2 -e 'USE dora; SHOW PARTITIONS processed_events;' | grep -c event_date=)"
echo "dossiers HDFS   : $(hdfs dfs -ls "$BASE/processed/events" | grep -c event_date=)"

echo "== 4. HBase : tables, export des put depuis processed, chargement"
$SPARK partie-3-hbase/hbase_export.py "$BASE" 2>&1 | grep -E "DERNIER_JOUR|PUTS"
hbase shell -n partie-3-hbase/01_create.hb > /tmp/hbase_create.log 2>&1
{ hdfs dfs -cat "$BASE"/processed/hbase_puts/part-*.txt; echo exit; } > /tmp/puts.hb
hbase shell -n /tmp/puts.hb > /tmp/hbase_load.log 2>&1
printf 'count "incidents"\ncount "app_status"\ncount "recent_events", CACHE => 5000\ncount "request_index", CACHE => 5000\nexit\n' > /tmp/count.hb
hbase shell -n /tmp/count.hb 2>&1 | grep "row(s)"

echo "== Terminé. Démo : beeline -f partie-2-hive/02_requetes.hql, partie-2-hive/03_elagage.hql, hbase shell -n partie-3-hbase/02_demo.hb"
