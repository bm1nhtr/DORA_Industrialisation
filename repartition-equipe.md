# Projet DORA — répartition des responsabilités

Le dépôt suit la chaîne de données. Une partie produit les données, une partie les expose pour l'analyse, une partie les expose pour les accès rapides et assemble la relance. Chaque partie tient son dossier.

## Responsabilités

| Partie | Dossier | Rôle | Livrable |
|---|---|---|---|
| Données et traitement | `partie-1-spark/` | HDFS, qualité, enrichissement, indicateurs, audit | application Spark, schémas, partitionnement, rejets, résumé d'exécution |
| Analyse | `partie-2-hive/` | tables externes, requêtes, élagage, lecture des indicateurs | DDL Hive, requêtes de l'énoncé, preuve de partition |
| Accès rapides et intégration | `partie-3-hbase/` et racine | modèle HBase, chargement, relance, documentation d'ensemble | tables HBase, RowKey, `run_all.sh`, architecture et limites |

Hive et HBase lisent les sorties de Spark. Elles ne dépendent pas l'une de l'autre. La zone `raw` reste immuable.

## Contrat de données

Spark écrit les jeux suivants. Les DDL Hive et l'export HBase s'appuient sur ces schémas.

| Sortie | Partition | Colonnes |
|---|---|---|
| `processed/events` | `event_date` | les 30 colonnes du log typées, puis `app_name`, `criticality`, `tier`, `team_name`, `domain`, `sla_ms`, `deployed_at`, `is_error`, `sla_breach_calc`, `before_deploy` |
| `processed/daily_app_metrics` | `event_date` | `app_id`, `team_id`, `events`, `errors`, `error_rate`, `avg_response_ms`, `p95_response_ms`, `sla_breaches`, `sla_breaches_flag` |
| `processed/daily_team_metrics` | `event_date` | `team_id`, `events`, `errors`, `sla_breaches`, `error_rate`, `team_name`, `annual_budget`, `run_budget` |
| `processed/incident_candidates` | `event_date` | `event_hour`, `app_id`, `team_id`, `events`, `errors`, `error_rate`, `incident_id` |
| `audit/rejected_logs` | `path_date` | `event_id`, `app_id`, `rejection_reason`, `raw_record` |
| `audit/run_summary` | `run_date` | `run_id`, comptes, avertissements, `duration_s`, `run_ts` |

Hive expose l'ensemble de ces sorties, ainsi que le brut et les référentiels. HBase est alimenté depuis `processed/events`, `processed/daily_app_metrics` et `processed/incident_candidates`.


