USE dora;
-- Mode local : les calculs tournent dans un seul processus, sans réservation de tâches par YARN
-- Adapté ici (un conteneur, petites données). Sur un vrai cluster, retirer cette ligne
SET mapreduce.framework.name=local;
-- Les chiffres de analyse.md qui ne sortent pas de 02_requetes.hql
-- percentile est exact sur une colonne entière, chaque requête sur les événements prend quelques minutes

-- A1 : erreurs, dépassements SLA, écart avec le drapeau d'origine et événements avant déploiement
-- WITH ROLLUP ajoute une ligne de total, où le mois vaut NULL
SELECT substr(CAST(event_date AS STRING), 1, 7) AS mois,
	COUNT(*) AS evenements,
	SUM(IF(is_error, 1, 0)) AS erreurs,
	ROUND(100 * AVG(IF(is_error, 1, 0)), 2) AS taux_erreur_pct,
	SUM(IF(sla_breach_calc, 1, 0)) AS depassements_sla,
	ROUND(100 * AVG(IF(sla_breach_calc, 1, 0)), 2) AS depassements_pct,
	SUM(IF(sla_breach_calc != is_sla_breach, 1, 0)) AS ecarts_avec_drapeau,
	ROUND(100 * AVG(IF(before_deploy, 1, 0)), 1) AS avant_deploiement_pct
FROM processed_events
GROUP BY substr(CAST(event_date AS STRING), 1, 7) WITH ROLLUP;

-- A2 : codes d'erreur des réponses 5xx, et combien de ces lignes ont la gravité ERROR
SELECT COALESCE(error_code, '(sans code)') AS code,
	COUNT(*) AS erreurs,
	SUM(IF(severity = 'ERROR', 1, 0)) AS gravite_error
FROM processed_events
WHERE is_error
GROUP BY COALESCE(error_code, '(sans code)')
ORDER BY erreurs DESC;

-- A3 : par application, criticité (référentiel), SLA, temps médian, 95e centile, taux
SELECT app_id, criticality, sla_ms,
	percentile(response_time_ms, 0.5) AS mediane_ms,
	percentile(response_time_ms, 0.95) AS p95_ms,
	ROUND(100 * AVG(IF(sla_breach_calc, 1, 0)), 2) AS depassements_pct,
	ROUND(100 * AVG(IF(is_error, 1, 0)), 2) AS taux_erreur_pct
FROM processed_events
GROUP BY app_id, criticality, sla_ms
ORDER BY taux_erreur_pct DESC;

-- A4 : par équipe, taux d'erreur, taux de dépassement et budget de run
SELECT team_name, MAX(run_budget) AS budget_run,
	ROUND(100 * SUM(errors) / SUM(events), 2) AS taux_erreur_pct,
	ROUND(100 * SUM(sla_breaches) / SUM(events), 2) AS depassements_pct
FROM processed_daily_team_metrics
GROUP BY team_name
ORDER BY taux_erreur_pct DESC;

-- A5 : par heure de la journée, cellules (application, jour, heure), taux d'erreur et incidents
-- La sous-requête fabrique une ligne par cellule, la règle d'incident est la même que dans Spark
SELECT event_hour,
	COUNT(*) AS cellules,
	ROUND(100 * SUM(errors) / SUM(events), 2) AS taux_erreur_pct,
	SUM(IF(errors >= 5 AND errors / events >= 0.2, 1, 0)) AS incidents
FROM (
	SELECT app_id, event_date, event_hour, COUNT(*) AS events, SUM(IF(is_error, 1, 0)) AS errors
	FROM processed_events
	GROUP BY app_id, event_date, event_hour
) cellule
GROUP BY event_hour WITH ROLLUP;

-- A6 : incidents et jours touchés par mois, la ligne NULL donne le total
SELECT substr(CAST(event_date AS STRING), 1, 7) AS mois, COUNT(*) AS incidents,
	COUNT(DISTINCT event_date) AS jours_avec_incident
FROM processed_incident_candidates
GROUP BY substr(CAST(event_date AS STRING), 1, 7) WITH ROLLUP;

-- A7 : jours les plus chargés, six lignes pour voir les égalités
SELECT event_date, COUNT(*) AS incidents
FROM processed_incident_candidates
GROUP BY event_date
ORDER BY incidents DESC, event_date
LIMIT 6;

-- A8 : incidents par application
SELECT app_id, COUNT(*) AS incidents
FROM processed_incident_candidates
GROUP BY app_id
ORDER BY incidents DESC;
