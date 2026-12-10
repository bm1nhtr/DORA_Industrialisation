# Partie 2 : Hive (tables externes, requêtes, élagage)

> **Responsable : William (analyse).** Livrables : tables externes, requêtes, interprétation des indicateurs, preuve de l'élagage.

Expose `raw`, les référentiels et les résultats de Spark en tables externes, puis répond aux requêtes de l'énoncé. Prérequis : la partie 1 a écrit `processed/` et `audit/`.

Fichiers : `01_tables.hql` (13 tables), `02_requetes.hql` (6 analyses), `03_elagage.hql` (filtre contre pas de filtre), `04_analyse.hql` (8 requêtes qui donnent les chiffres de [`analyse.md`](analyse.md)), `incidents_hasard.py` (incidents attendus par hasard, bibliothèque standard), `resultats/`.

## Démarrage rapide

Prérequis : Docker Desktop démarré, le conteneur `tp-hadoop`, et la partie 1 déjà exécutée (`/user/hadoop/dora/processed` et `audit` existent dans HDFS). Les commandes sont pour **PowerShell**. `<dossier-du-depot>` est la racine de ce dépôt, celle qui contient `partie-2-hive/`.

```powershell
cd "<dossier-du-depot>"
docker start tp-hadoop
docker exec tp-hadoop bash -lc "until nc -z localhost 10000; do hdfs dfsadmin -safemode leave >/dev/null 2>&1; sleep 2; done; echo HIVE_OPEN"
docker exec tp-hadoop bash -lc "rm -rf /tmp/dora/partie-2-hive && mkdir -p /tmp/dora/partie-2-hive"
docker cp .\partie-2-hive\. tp-hadoop:/tmp/dora/partie-2-hive/
docker exec tp-hadoop bash -lc "cd /tmp/dora && beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop -f partie-2-hive/01_tables.hql"
docker exec tp-hadoop bash -lc "cd /tmp/dora && beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop --silent=true --outputformat=tsv2 -e 'USE dora; SHOW TABLES;'"
(docker exec tp-hadoop bash -lc "hdfs dfs -ls /user/hadoop/dora/processed/events" | Select-String "event_date=").Count
(docker exec tp-hadoop bash -lc "beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop --silent=true --outputformat=tsv2 -e 'USE dora; SHOW PARTITIONS processed_events;'" | Select-String "event_date=").Count
docker exec tp-hadoop bash -lc "cd /tmp/dora && python3 partie-2-hive/incidents_hasard.py /tmp/datalake"
```

Ce bloc dure environ 1 minute après le démarrage du conteneur. Il doit afficher `HIVE_OPEN`, les 13 tables de la base `dora`, `90` puis `90` (partitions HDFS et Hive), et `total : observés 309, attendus 359.7`. `docker start` démarre le conteneur s'il est arrêté, puis la deuxième commande attend HiveServer2 (port 10000) en sortant HDFS du safe mode (lecture seule au démarrage). Sans cette sortie, le script de démarrage du conteneur peut échouer à sa première écriture dans HDFS et le conteneur redémarre en boucle, donc `HIVE_OPEN` ne s'affiche jamais. Si la commande s'arrête sans afficher `HIVE_OPEN`, la relancer. `01_tables.hql` recrée les tables externes, les fichiers HDFS de la partie 1 restent en place. Ce sont les commandes des sections plus bas, sans leur explication.

Les requêtes d'analyse sont longues, mais leurs sorties sont déjà enregistrées dans `resultats/`. Pour les lire tout de suite, sans lancer Hive :

```powershell
Get-Content .\partie-2-hive\resultats\incidents-hasard.txt -Encoding UTF8
Get-Content .\partie-2-hive\resultats\hive-analyse.txt -Encoding UTF8
Get-Content .\partie-2-hive\resultats\hive-requetes.txt -Encoding UTF8
```

`incidents-hasard.txt` fait 42 lignes (incidents observés et attendus), `hive-analyse.txt` 130 lignes (sorties de `04_analyse.hql`) et `hive-requetes.txt` 583 lignes (sorties de `02_requetes.hql` et `03_elagage.hql`, dont la liste des 90 partitions). Les mêmes sorties, mises en page, sont dans les captures `screenshots/05` à `23`. Pour relancer les requêtes, depuis le même dossier :

```powershell
docker exec tp-hadoop bash -lc "cd /tmp/dora && beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop --silent=true --outputformat=tsv2 -e 'USE dora; SET mapreduce.framework.name=local; SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat; SELECT COUNT(*) FROM raw_application_logs; SELECT COUNT(*), MIN(event_ts), MAX(event_ts) FROM processed_events; SELECT COUNT(*) FROM processed_incident_candidates;'"
docker exec tp-hadoop bash -lc "cd /tmp/dora && beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop --outputformat=table -f partie-2-hive/02_requetes.hql"
docker exec tp-hadoop bash -lc "cd /tmp/dora && beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop --outputformat=table -f partie-2-hive/03_elagage.hql"
docker exec tp-hadoop bash -lc "cd /tmp/dora && beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop --outputformat=table -f partie-2-hive/04_analyse.hql"
```

| Commande                        | Durée en mode local | Résultat attendu          |
| ------------------------------- | ------------------- | ------------------------- |
| Comptage avec `HiveInputFormat` | environ 15 s | 900 000, 900 000, 309     |
| `02_requetes.hql`               | environ 40 s        | 6 tableaux                |
| `03_elagage.hql`                | environ 10 s        | 1 partition lue contre 90 |
| `04_analyse.hql`                | environ 20 s        | 8 tableaux                |

### Pourquoi le mode local

Les trois fichiers de requêtes et la commande de comptage commencent par `SET mapreduce.framework.name=local;`. Le calcul reste du MapReduce, mais il tourne dans un seul processus au lieu d'attendre que YARN réserve et démarre des tâches. Le conteneur est la seule machine et les données sont petites (75 Mo en Parquet), il n'y a donc rien à répartir.

Avec YARN, une requête sur les 90 partitions durait environ 4 minutes et `02_requetes.hql` environ 20 minutes. Les tableaux obtenus en mode local sont les mêmes (seuls changent l'identifiant et la durée du dernier run Spark dans Q6). YARN reste installé et démarré. Sur un vrai cluster, retirer cette ligne pour répartir le calcul entre les machines.

## Vérifier dans le navigateur

Les nombres (900 000, 309, 90 et 90) s'affichent dans le terminal. Les pages suivantes montrent que Hive a tourné.

| Port | Page |
|---|---|
| http://localhost:10002 | HiveServer2 : requêtes lancées et leur durée. Pas le tableau de résultats. |
| http://localhost:8088 | YARN : jobs MapReduce de Hive, pendant la requête. La liste se vide au redémarrage du conteneur. |
| http://localhost:9870 | NameNode : fichiers de `/user/hadoop/dora` que les tables lisent. |

## Arborescence

```text
partie-2-hive/
├── README.md                explication, commandes, captures
├── analyse.md               indicateurs observés et interprétation
├── 01_tables.hql            13 tables externes (raw, 6 référentiels, 4 processed, 2 audit)
├── 02_requetes.hql          6 requêtes de l'énoncé (Q1 à Q6)
├── 03_elagage.hql           preuve de l'élagage des partitions
├── 04_analyse.hql           8 requêtes qui donnent les chiffres de analyse.md
├── incidents_hasard.py      incidents attendus par hasard (bibliothèque standard)
├── resultats/
│   ├── hive-requetes.txt    sorties de 02_requetes.hql et 03_elagage.hql
│   ├── hive-analyse.txt     sorties de 04_analyse.hql
│   └── incidents-hasard.txt sortie de incidents_hasard.py
└── screenshots/             24 captures des étapes (01 à 23, plus 14b)
```

## Hive

- Tables **externes** : supprimer une table ne supprime pas les fichiers HDFS.
- `raw_application_logs` pointe vers l'arborescence `year=/month=/day=` qui suit la convention `colonne=valeur`, donc `MSCK REPAIR TABLE` retrouve les 90 partitions. L'en-tête CSV est déclaré avec `skip.header.line.count`, voir l'avertissement ci-dessous.
- ⚠️ **Compter les tables CSV demande `SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat;`**. Avec le réglage par défaut (`CombineHiveInputFormat`), constaté sur Hive, les en-têtes sont comptés : 900 090 lignes au lieu de 900 000 en brut (une de trop par fichier) et 13 applications au lieu de 12. Le réglage vaut pour la session `beeline`. `02_requetes.hql` et `03_elagage.hql` le posent déjà, une requête tapée à la main doit le poser aussi.
- Les tables de `processed` sont en Parquet, partitionnées par `event_date`.
- Preuve que les partitions correspondent aux dossiers : `SHOW PARTITIONS` donne 90, `hdfs dfs -ls` donne 90.
- Preuve de l'élagage : `EXPLAIN DEPENDENCY` liste une seule partition avec le filtre `event_date = '2025-12-01'` et 90 sans. Temps mesurés en mode local : 1,3 s contre 3,5 s (18,2 s contre 218,0 s avec YARN).

## Hive : tables externes et requêtes

```powershell
cd "<dossier-du-depot>"
docker exec tp-hadoop bash -lc "cd /tmp/dora && beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop -f partie-2-hive/01_tables.hql"
```

Crée la base `dora` et 13 tables externes (1 brute, 6 référentiels, 4 de `processed`, 2 d'audit), avec `MSCK REPAIR TABLE` pour retrouver les partitions. L'utilisateur est `hadoop` et pas `root` : avec `root`, Hive refuse l'accès à `/tmp/hadoop-yarn` ("Permission denied ... access=EXECUTE").

```powershell
cd "<dossier-du-depot>"
docker exec tp-hadoop bash -lc "cd /tmp/dora && beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop --silent=true --outputformat=tsv2 -e 'USE dora; SHOW TABLES;'"
```

Liste les tables pour vérifier qu'elles existent toutes.

```powershell
cd "<dossier-du-depot>"
docker exec tp-hadoop bash -lc "cd /tmp/dora && beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop --silent=true --outputformat=tsv2 -e 'USE dora; SET mapreduce.framework.name=local; SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat; SELECT COUNT(*) FROM raw_application_logs; SELECT COUNT(*), MIN(event_ts), MAX(event_ts) FROM processed_events; SELECT COUNT(*) FROM processed_incident_candidates;'"
```

Compte les lignes. Le réglage `HiveInputFormat` évite que l'en-tête CSV soit mal ignoré quand Hive regroupe plusieurs fichiers. Résultats : 900 000 en brut, 900 000 en `processed`, 309 incidents, dates du 2025-12-01 au 2026-02-28.

```powershell
cd "<dossier-du-depot>"
(docker exec tp-hadoop bash -lc "hdfs dfs -ls /user/hadoop/dora/processed/events" | Select-String "event_date=").Count
(docker exec tp-hadoop bash -lc "beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop --silent=true --outputformat=tsv2 -e 'USE dora; SHOW PARTITIONS processed_events;'" | Select-String "event_date=").Count
```

Compare les partitions Hive et les dossiers HDFS. Résultat : 90 et 90.

```powershell
cd "<dossier-du-depot>"
docker exec tp-hadoop bash -lc "cd /tmp/dora && beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop --outputformat=table -f partie-2-hive/02_requetes.hql"
docker exec tp-hadoop bash -lc "cd /tmp/dora && beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop --outputformat=table -f partie-2-hive/03_elagage.hql"
```

Les six requêtes d'analyse (volume par jour, applications en erreur, SLA, équipes, incidents, résumé d'exécution), puis la démonstration d'élagage. Les deux fichiers tournent en mode local, expliqué plus haut.

Élagage mesuré :

| Requête                                        | Partitions lues          | Durée                   |
| ---------------------------------------------- | ------------------------ | ----------------------- |
| `WHERE event_date = '2025-12-01' AND is_error` | 1 (`EXPLAIN DEPENDENCY`) | 1,3 s, 798 erreurs      |
| `WHERE is_error` sans filtre de partition      | 90                       | 3,5 s, 71 619 erreurs   |

## Chiffres de l'analyse

```powershell
cd "<dossier-du-depot>"
docker exec tp-hadoop bash -lc "cd /tmp/dora && beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop --outputformat=table -f partie-2-hive/04_analyse.hql"
docker exec tp-hadoop bash -lc "cd /tmp/dora && python3 partie-2-hive/incidents_hasard.py /tmp/datalake"
```

La première commande donne les erreurs par mois et par code, les temps médians et les 95e centiles par application, les taux par équipe et par heure et la répartition des incidents. La seconde calcule le nombre d'incidents attendu si les erreurs tombaient au hasard (359,7 contre 309 observés). Elle lit les CSV du dossier `datalake` avec la bibliothèque standard de Python.

## Captures

Les images 01 à 04 sont des captures du navigateur. Les images 05 à 23 montrent les commandes PowerShell et leur sortie.

### HDFS et interfaces web

Captures du navigateur sur le conteneur local

HDFS : partitions du brut

![HDFS : partitions du brut](screenshots/01-hdfs-raw-partitions.png)



HDFS : les 90 dossiers de processed/events

![HDFS : les 90 dossiers de processed/events](screenshots/02-hdfs-processed-partitions.png)



HiveServer2 : requêtes exécutées et leurs durées

![HiveServer2 : requêtes exécutées et leurs durées](screenshots/03-hiveserver2-accueil.png)



YARN : jobs MapReduce lancés par Hive (exécution sur YARN, avant le passage en mode local)

![YARN : jobs MapReduce lancés par Hive](screenshots/04-yarn-jobs-hive.png)



### Tables et partitions

Les 13 tables externes

![Les 13 tables externes](screenshots/05-tables-hive.png)



Contrôle des volumes

![Contrôle des volumes](screenshots/06-comptages.png)



90 partitions Hive pour 90 dossiers HDFS

![90 partitions Hive pour 90 dossiers HDFS](screenshots/07-partitions-hive-hdfs.png)



### Requêtes d'analyse

Q1 : volume d'événements par jour

![Q1 : volume d'événements par jour](screenshots/08-requete-q1.png)



Q2 : applications les plus en erreur

![Q2 : applications les plus en erreur](screenshots/09-requete-q2.png)



Q3 : dépassements de SLA

![Q3 : dépassements de SLA](screenshots/10-requete-q3.png)



Q4 : indicateurs par équipe

![Q4 : indicateurs par équipe](screenshots/11-requete-q4.png)



Q5 : incidents par application

![Q5 : incidents par application](screenshots/12-requete-q5.png)



Q6 : dernier résumé d'exécution

![Q6 : dernier résumé d'exécution](screenshots/13-requete-q6.png)



### Élagage de partitions

Partitions lues avec et sans filtre

![Partitions lues avec et sans filtre](screenshots/14-elagage-partitions-lues.png)



Durées avec et sans filtre

![Durées avec et sans filtre](screenshots/14b-elagage-durees.png)



### Chiffres de analyse.md

A1 : erreurs et SLA par mois

![A1 : erreurs et SLA par mois](screenshots/15-analyse-a1.png)



A2 : codes d'erreur

![A2 : codes d'erreur](screenshots/16-analyse-a2.png)



A3 : temps de réponse par application

![A3 : temps de réponse par application](screenshots/17-analyse-a3.png)



A4 : taux par équipe

![A4 : taux par équipe](screenshots/18-analyse-a4.png)



A5 : incidents par heure

![A5 : incidents par heure](screenshots/19-analyse-a5.png)



A6 : incidents par mois

![A6 : incidents par mois](screenshots/20-analyse-a6.png)



A7 : jours les plus chargés

![A7 : jours les plus chargés](screenshots/21-analyse-a7.png)



A8 : incidents par application

![A8 : incidents par application](screenshots/22-analyse-a8.png)



Incidents observés et attendus par hasard

![Incidents observés et attendus par hasard](screenshots/23-incidents-hasard.png)
