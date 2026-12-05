# Partie 2 : Hive (tables externes, requêtes, élagage)

> **Responsable : William (analyse).** Livrables : tables externes, requêtes, interprétation des indicateurs, preuve de l'élagage.

Expose `raw`, les référentiels et les résultats de Spark en tables externes, puis répond aux requêtes de l'énoncé. Prérequis : la partie 1 a écrit `processed/` et `audit/`.

Fichiers : `01_tables.hql` (13 tables), `02_requetes.hql` (6 analyses), `03_elagage.hql` (filtre contre pas de filtre), `04_analyse.hql` (8 requêtes qui donnent les chiffres de `../analyse.md`), `incidents_hasard.py` (incidents attendus par hasard, bibliothèque standard), `resultats/`.

## Hive

- Tables **externes** : supprimer une table ne supprime pas les fichiers HDFS.
- `raw_application_logs` pointe vers l'arborescence `year=/month=/day=` qui suit la convention `colonne=valeur`, donc `MSCK REPAIR TABLE` retrouve les 90 partitions. L'en-tête CSV est déclaré avec `skip.header.line.count`, voir l'avertissement ci-dessous.
- ⚠️ **Compter les tables CSV demande `SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat;`**. Avec le réglage par défaut (`CombineHiveInputFormat`), constaté sur Hive, les en-têtes sont comptés : 900 090 lignes au lieu de 900 000 en brut (une de trop par fichier) et 13 applications au lieu de 12. Le réglage vaut pour la session `beeline`. `02_requetes.hql` et `03_elagage.hql` le posent déjà, une requête tapée à la main doit le poser aussi.
- Les tables de `processed` sont en Parquet, partitionnées par `event_date`.
- Preuve que les partitions correspondent aux dossiers : `SHOW PARTITIONS` donne 90, `hdfs dfs -ls` donne 90.
- Preuve de l'élagage : `EXPLAIN DEPENDENCY` liste une seule partition avec le filtre `event_date = '2025-12-01'` et 90 sans. Temps mesurés : 18,2 s contre 218,0 s.

## Hive : tables externes et requêtes

```bash
docker cp partie-2-hive tp-hadoop:/tmp/dora/partie-2-hive
beeline -u "jdbc:hive2://localhost:10000/default;auth=noSasl" -n hadoop -f partie-2-hive/01_tables.hql
```

Crée la base `dora` et 13 tables externes (1 brute, 6 référentiels, 4 de `processed`, 2 d'audit), avec `MSCK REPAIR TABLE` pour retrouver les partitions. L'utilisateur est `hadoop` et pas `root` : avec `root`, Hive refuse l'accès à `/tmp/hadoop-yarn` ("Permission denied ... access=EXECUTE").

```bash
beeline -u "jdbc:hive2://localhost:10000/default;auth=noSasl" -n hadoop --silent=true --outputformat=tsv2 \
  -e "USE dora; SHOW TABLES;"
```

Liste les tables pour vérifier qu'elles existent toutes.

```bash
beeline ... -e "USE dora; SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat;
  SELECT COUNT(*) FROM raw_application_logs;
  SELECT COUNT(*), MIN(event_ts), MAX(event_ts) FROM processed_events;
  SELECT COUNT(*) FROM processed_incident_candidates;"
```

Compte les lignes. Le réglage `HiveInputFormat` évite que l'en-tête CSV soit mal ignoré quand Hive regroupe plusieurs fichiers (correctif du TP 6). Résultats : 900 000 en brut, 900 000 en `processed`, 309 incidents, dates du 2025-12-01 au 2026-02-28.

```bash
beeline ... -e "USE dora; SHOW PARTITIONS processed_events;" | grep -c event_date=
hdfs dfs -ls /user/hadoop/dora/processed/events | grep -c event_date=
```

Compare les partitions Hive et les dossiers HDFS. Résultat : 90 et 90.

```bash
beeline -u "jdbc:hive2://localhost:10000/default;auth=noSasl" -n hadoop --outputformat=table -f partie-2-hive/02_requetes.hql
beeline -u "jdbc:hive2://localhost:10000/default;auth=noSasl" -n hadoop --outputformat=table -f partie-2-hive/03_elagage.hql
```

Les six requêtes d'analyse (volume par jour, applications en erreur, SLA, équipes, incidents, résumé d'exécution), puis la démonstration d'élagage. Chaque agrégation sur 90 partitions prend environ 4 minutes parce que Hive passe par MapReduce avec 2 Go de YARN.

Élagage mesuré :

| Requête | Partitions lues | Durée |
|---|---|---|
| `WHERE event_date = '2025-12-01' AND is_error` | 1 (`EXPLAIN DEPENDENCY`) | 18,2 s, 798 erreurs |
| `WHERE is_error` sans filtre de partition | 90 | 218,0 s, 71 619 erreurs |

## Chiffres de l'analyse

```bash
beeline -u "jdbc:hive2://localhost:10000/default;auth=noSasl" -n hadoop --outputformat=table -f partie-2-hive/04_analyse.hql
python3 partie-2-hive/incidents_hasard.py /tmp/datalake
```

La première commande donne les erreurs par mois et par code, les temps médians et les 95e centiles par application, les taux par équipe et par heure et la répartition des incidents. Compter environ 5 minutes. La seconde calcule le nombre d'incidents attendu si les erreurs tombaient au hasard (359,7 contre 309 observés). Elle lit les CSV du dossier `datalake` avec la bibliothèque standard de Python.