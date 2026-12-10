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

