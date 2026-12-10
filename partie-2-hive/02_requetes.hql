USE dora;
-- Mode local : les calculs tournent dans un seul processus, sans réservation de tâches par YARN
-- Adapté ici (un conteneur, petites données). Sur un vrai cluster, retirer cette ligne
SET mapreduce.framework.name=local;
-- Les requêtes travaillent dans la base dora
-- Lit les fichiers sans les regrouper, pour que les en-têtes CSV ne soient pas comptés
SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat;

-- Q0 (partitions Hive contre dossiers HDFS) : à voir run_all.sh

-- Q1 : volume d'événements par jour
-- Additionne les événements de toutes les applications pour chaque date
SELECT event_date, SUM(events) AS events FROM processed_daily_app_metrics
GROUP BY event_date ORDER BY event_date;

-- Q2 : applications les plus en erreur sur 90 jours
-- Total des erreurs et des événements de chaque application, puis taux arrondi à 4 décimales
-- Les 5 applications avec le plus d'erreurs en nombre
SELECT app_id, SUM(errors) AS errors, SUM(events) AS events, ROUND(SUM(errors)/SUM(events), 4) AS error_rate
FROM processed_daily_app_metrics GROUP BY app_id ORDER BY errors DESC LIMIT 5;

-- Q3 : dépassements de SLA, valeur recalculée contre drapeau d'origine
-- calcule vient de la comparaison response_time_ms > sla_ms, drapeau vient de la colonne d'origine
-- Deux colonnes égales montrent que le drapeau d'origine est cohérent
SELECT app_id, SUM(sla_breaches) AS calcule, SUM(sla_breaches_flag) AS drapeau
FROM processed_daily_app_metrics GROUP BY app_id ORDER BY calcule DESC LIMIT 5;

-- Q4 : indicateurs par équipe, rapportés au budget de run
-- SUM additionne les jours, MAX garde le budget une seule fois car il est répété sur chaque ligne
-- Les équipes sont triées de la plus à la moins en erreur
SELECT team_name, SUM(events) AS events, SUM(errors) AS errors, SUM(sla_breaches) AS sla_breaches,
	MAX(run_budget) AS run_budget_eur
FROM processed_daily_team_metrics GROUP BY team_name ORDER BY errors DESC;

-- Q5 : incidents détectés par application
-- Compte les heures à incident de chaque application et la pire heure en erreurs 5xx
-- Les 5 applications les plus touchées
SELECT app_id, COUNT(*) AS incidents, MAX(errors) AS max_5xx_dans_une_heure
FROM processed_incident_candidates GROUP BY app_id ORDER BY incidents DESC LIMIT 5;

-- Q6 : dernier résumé d'exécution
-- Colonnes principales du bilan écrit par Spark
-- Tri par date d'exécution décroissante puis LIMIT 1 : seul le dernier lancement
SELECT run_id, rows_in, rows_valid, rows_rejected, rejected_by_reason, warn_sla_flag_mismatch,
	warn_events_before_deploy, incidents, duration_s
FROM audit_run_summary ORDER BY run_ts DESC LIMIT 1;
