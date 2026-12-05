-- Tables externes : supprimer une table ne supprime jamais les fichiers HDFS.
-- Crée la base dora si elle n'existe pas encore : un espace qui regroupe nos tables
CREATE DATABASE IF NOT EXISTS dora;
-- Toutes les commandes suivantes s'appliquent à la base dora
USE dora;

-- ---------- raw : CSV partitionné year/month/day (convention colonne=valeur) ----------
-- Supprime l'ancienne description de la table pour pouvoir relancer le script
DROP TABLE IF EXISTS raw_application_logs;
-- EXTERNAL : Hive décrit des fichiers déjà présents dans HDFS, il ne les copie pas
CREATE EXTERNAL TABLE raw_application_logs (
	-- Identifiant, date et heure en texte (le brut n'est pas converti), application et équipe
	event_id STRING, event_ts STRING, event_date STRING, event_hour INT, app_id STRING, team_id STRING,
	-- Où l'événement s'est produit : service, environnement, région, point d'accès, type
	service_name STRING, environment STRING, region STRING, endpoint STRING, event_type STRING,
	-- Gravité, code HTTP, temps de réponse en millisecondes, octets reçus et envoyés
	severity STRING, status_code INT, response_time_ms INT, bytes_in BIGINT, bytes_out BIGINT,
	-- Identifiants de requête, de trace et de session, type d'utilisateur, canal
	request_id STRING, trace_id STRING, session_id STRING, user_type STRING, channel STRING,
	-- Dépendance appelée, déploiement et version en service, machine et pod
	dependency STRING, deployment_id STRING, build_version STRING, host STRING, pod_name STRING,
	-- Nombre de nouvelles tentatives, code d'erreur, drapeau de dépassement SLA d'origine, message
	retry_count INT, error_code STRING, is_sla_breach BOOLEAN, message STRING)
-- Une partition par dossier year=/month=/day= : un filtre sur la date évite de lire les autres jours
PARTITIONED BY (year STRING, month STRING, day STRING)
-- Format des fichiers : texte, une ligne par événement, colonnes séparées par des virgules
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
-- Dossier HDFS lu par la table
LOCATION '/user/hadoop/dora/raw/application_logs'
-- Déclare que la première ligne de chaque CSV est une en-tête (pour compter, voir HiveInputFormat)
TBLPROPERTIES ('skip.header.line.count'='1');
-- Parcourt les dossiers HDFS et enregistre les 90 partitions dans le catalogue Hive
MSCK REPAIR TABLE raw_application_logs;

-- ---------- reference : 6 CSV avec en-tête ----------
-- Petites tables qui décrivent les applications et les équipes, sans partition
-- Chacune suit le même schéma : supprimer, recréer avec ses colonnes, pointer vers son dossier
-- Applications : nom, équipe propriétaire, criticité, environnement d'exécution, niveau, région principale
DROP TABLE IF EXISTS ref_applications;
CREATE EXTERNAL TABLE ref_applications (app_id STRING, app_name STRING, team_id STRING, criticality STRING,
	runtime STRING, tier STRING, primary_region STRING)
-- CSV séparé par des virgules, lu comme du texte
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
-- Dossier du CSV, dont la ligne d'en-tête est déclarée
LOCATION '/user/hadoop/dora/reference/applications' TBLPROPERTIES ('skip.header.line.count'='1');

-- Équipes : nom, domaine métier, localisation
DROP TABLE IF EXISTS ref_teams;
CREATE EXTERNAL TABLE ref_teams (team_id STRING, team_name STRING, domain STRING, location STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '/user/hadoop/dora/reference/teams' TBLPROPERTIES ('skip.header.line.count'='1');

-- Budgets annuels par équipe : total, cloud, run (exploitation), conformité et part du run
DROP TABLE IF EXISTS ref_team_budgets;
CREATE EXTERNAL TABLE ref_team_budgets (team_id STRING, budget_year INT, currency STRING, annual_budget BIGINT,
	cloud_budget BIGINT, run_budget BIGINT, compliance_budget BIGINT, run_budget_ratio DOUBLE, budget_domain STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '/user/hadoop/dora/reference/team_budgets' TBLPROPERTIES ('skip.header.line.count'='1');

-- Services : application concernée, point d'accès, public visé, criticité
DROP TABLE IF EXISTS ref_services;
CREATE EXTERNAL TABLE ref_services (service_name STRING, app_id STRING, endpoint STRING, audience STRING,
	criticality STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '/user/hadoop/dora/reference/services' TBLPROPERTIES ('skip.header.line.count'='1');

-- Contrats SLA : temps de réponse maximal, disponibilité visée, RTO (délai de remise en service) et RPO (perte de données tolérée) en minutes
DROP TABLE IF EXISTS ref_sla_contracts;
CREATE EXTERNAL TABLE ref_sla_contracts (app_id STRING, sla_ms INT, availability_target DOUBLE,
	rto_minutes INT, rpo_minutes INT)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '/user/hadoop/dora/reference/sla_contracts' TBLPROPERTIES ('skip.header.line.count'='1');

-- Déploiements : application, version, date de mise en production, stratégie
DROP TABLE IF EXISTS ref_deployments;
CREATE EXTERNAL TABLE ref_deployments (deployment_id STRING, app_id STRING, build_version STRING,
	deployed_at STRING, strategy STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '/user/hadoop/dora/reference/deployments' TBLPROPERTIES ('skip.header.line.count'='1');

-- ---------- processed : Parquet écrit par Spark, partitionné par event_date ----------
-- Ces tables lisent les résultats calculés par la partie 1, Hive ne recalcule rien
-- Événements valides et enrichis, une ligne par événement
DROP TABLE IF EXISTS processed_events;
CREATE EXTERNAL TABLE processed_events (
	-- Colonnes d'origine, avec la date et l'heure converties en vrai horodatage
	event_id STRING, event_ts TIMESTAMP, event_hour INT, app_id STRING, team_id STRING,
	service_name STRING, environment STRING, region STRING, endpoint STRING, event_type STRING,
	severity STRING, status_code INT, response_time_ms INT, bytes_in BIGINT, bytes_out BIGINT,
	request_id STRING, trace_id STRING, session_id STRING, user_type STRING, channel STRING,
	dependency STRING, deployment_id STRING, build_version STRING, host STRING, pod_name STRING,
	retry_count INT, error_code STRING, is_sla_breach BOOLEAN, message STRING,
	-- Colonnes ajoutées par Spark : référentiels joints, seuil SLA, date de déploiement
	-- et trois indicateurs : is_error (code 500 ou plus), sla_breach_calc (réponse plus longue que sla_ms),
	-- before_deploy (événement antérieur au déploiement)
	app_name STRING, criticality STRING, tier STRING, team_name STRING, domain STRING, sla_ms INT,
	deployed_at TIMESTAMP, is_error BOOLEAN, sla_breach_calc BOOLEAN, before_deploy BOOLEAN)
-- La date sert de partition : elle vient du nom du dossier event_date=...
PARTITIONED BY (event_date DATE)
-- Parquet : format en colonnes et compressé, qui contient déjà les types
STORED AS PARQUET LOCATION '/user/hadoop/dora/processed/events';
-- Enregistre les partitions écrites par Spark
MSCK REPAIR TABLE processed_events;

-- Indicateurs par application et par jour : volume, erreurs, taux d'erreur, temps de réponse moyen,
-- 95e centile (approché), dépassements SLA recalculés et dépassements selon le drapeau d'origine
DROP TABLE IF EXISTS processed_daily_app_metrics;
CREATE EXTERNAL TABLE processed_daily_app_metrics (
	app_id STRING, team_id STRING, events BIGINT, errors BIGINT, error_rate DOUBLE, avg_response_ms DOUBLE,
	p95_response_ms INT, sla_breaches BIGINT, sla_breaches_flag BIGINT)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET LOCATION '/user/hadoop/dora/processed/daily_app_metrics';
MSCK REPAIR TABLE processed_daily_app_metrics;

-- Indicateurs par équipe et par jour, avec le nom de l'équipe et ses budgets annuel et de run
DROP TABLE IF EXISTS processed_daily_team_metrics;
CREATE EXTERNAL TABLE processed_daily_team_metrics (
	team_id STRING, events BIGINT, errors BIGINT, sla_breaches BIGINT, error_rate DOUBLE, team_name STRING,
	annual_budget BIGINT, run_budget BIGINT)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET LOCATION '/user/hadoop/dora/processed/daily_team_metrics';
MSCK REPAIR TABLE processed_daily_team_metrics;

-- Incidents candidats : une ligne par application et par heure qui dépasse les deux seuils
-- (au moins 5 réponses 5xx et au moins 20% d'erreurs)
DROP TABLE IF EXISTS processed_incident_candidates;
CREATE EXTERNAL TABLE processed_incident_candidates (
	event_hour INT, app_id STRING, team_id STRING, events BIGINT, errors BIGINT, error_rate DOUBLE,
	incident_id STRING)
PARTITIONED BY (event_date DATE)
STORED AS PARQUET LOCATION '/user/hadoop/dora/processed/incident_candidates';
MSCK REPAIR TABLE processed_incident_candidates;

-- ---------- audit ----------
-- Traces de l'exécution : ce qui a été rejeté et le bilan de chaque lancement
-- Lignes rejetées : identifiant, application, raison du rejet et ligne brute conservée
DROP TABLE IF EXISTS audit_rejected_logs;
CREATE EXTERNAL TABLE audit_rejected_logs (event_id STRING, app_id STRING, rejection_reason STRING, raw_record STRING)
-- Partition par la date lue dans le chemin du fichier, car la date de la ligne peut être invalide
PARTITIONED BY (path_date STRING)
STORED AS PARQUET LOCATION '/user/hadoop/dora/audit/rejected_logs';
MSCK REPAIR TABLE audit_rejected_logs;

-- Résumé d'exécution : chemin, durée, nombres de lignes lues, valides et rejetées, incidents,
-- seuils utilisés, avertissements et identifiant du lancement
DROP TABLE IF EXISTS audit_run_summary;
CREATE EXTERNAL TABLE audit_run_summary (
	base STRING, duration_s DOUBLE, incidents BIGINT, info_error_without_code BIGINT, input_files BIGINT,
	min_5xx BIGINT, min_error_rate DOUBLE, rejected_by_reason STRING, rows_in BIGINT, rows_rejected BIGINT,
	rows_valid BIGINT, run_id STRING, run_ts STRING, warn_events_before_deploy BIGINT,
	warn_sla_flag_mismatch BIGINT)
-- Une partition par jour de lancement, les anciens résumés sont conservés
PARTITIONED BY (run_date STRING)
STORED AS PARQUET LOCATION '/user/hadoop/dora/audit/run_summary';
MSCK REPAIR TABLE audit_run_summary;
