USE dora;
-- Mode local : les calculs tournent dans un seul processus, sans réservation de tâches par YARN
-- Adapté ici (un conteneur, petites données). Sur un vrai cluster, retirer cette ligne
SET mapreduce.framework.name=local;
-- L'élagage : Hive ne lit que les partitions utiles au filtre
-- Les requêtes travaillent dans la base dora
-- Même réglage de lecture que dans 02_requetes.hql
SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat;

-- Requête filtrée par partition : EXPLAIN DEPENDENCY liste les partitions lues (une seule)
-- EXPLAIN DEPENDENCY n'exécute pas la requête, il affiche les tables et partitions qu'elle lirait
-- Le filtre event_date = '2025-12-01' vise une seule partition, is_error garde les erreurs
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM processed_events WHERE event_date = '2025-12-01' AND is_error;

-- Même requête sans filtre sur la partition : toutes les partitions sont lues
-- La comparaison avec la précédente prouve l'élagage : 90 partitions contre 1
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM processed_events WHERE is_error;

-- Temps de chaque version (beeline affiche la durée sous le résultat)
-- La première requête compte les erreurs d'un seul jour, la seconde celles des 90 jours
-- Comparer les deux durées affichées
SELECT COUNT(*) AS erreurs_un_jour FROM processed_events WHERE event_date = '2025-12-01' AND is_error;
SELECT COUNT(*) AS erreurs_90_jours FROM processed_events WHERE is_error;
