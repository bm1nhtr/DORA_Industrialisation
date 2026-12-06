# Partie 2 : Hive (tables externes, requêtes, élagage)

> **Responsable : William (analyse).** Livrables : tables externes, requêtes, interprétation des indicateurs, preuve de l'élagage.

Expose `raw`, les référentiels et les résultats de Spark en tables externes, puis répond aux requêtes de l'énoncé. Prérequis : la partie 1 a écrit `processed/` et `audit/`.

Fichiers : `01_tables.hql` (13 tables), `02_requetes.hql` (6 analyses), `03_elagage.hql` (filtre contre pas de filtre), `04_analyse.hql` (8 requêtes qui donnent les chiffres de [`analyse.md`](analyse.md)), `incidents_hasard.py` (incidents attendus par hasard, bibliothèque standard), `resultats/`.

## Démarrage rapide

Prérequis : Docker Desktop démarré, le conteneur `tp-hadoop` et la partie 1 déjà exécutée (`/user/hadoop/dora/processed` et `audit` existent dans HDFS). Dans Git Bash, depuis ce dossier `partie-2-hive/` :

```bash
export MSYS_NO_PATHCONV=1
docker start tp-hadoop                       # puis attendre que HDFS réponde (2 minutes environ)
docker exec tp-hadoop bash -lc 'rm -rf /tmp/dora/partie-2-hive && mkdir -p /tmp/dora/partie-2-hive'
docker cp . tp-hadoop:/tmp/dora/partie-2-hive/
docker exec tp-hadoop bash -lc 'cd /tmp/dora && beeline -u "jdbc:hive2://localhost:10000/default;auth=noSasl" -n hadoop -f partie-2-hive/01_tables.hql'
docker exec tp-hadoop bash -lc 'beeline -u "jdbc:hive2://localhost:10000/default;auth=noSasl" -n hadoop --silent=true --outputformat=tsv2 -e "USE dora; SHOW TABLES;"'
```

Le dernier appel doit lister les 13 tables de la base `dora`. Pour la suite, remplacer `01_tables.hql` par `02_requetes.hql` (6 analyses), `03_elagage.hql` (1 partition lue contre 90) ou `04_analyse.hql` (8 requêtes). Chaque agrégation sur 90 partitions prend environ 4 minutes. `incidents_hasard.py` se lance dans le conteneur avec `python3 partie-2-hive/incidents_hasard.py /tmp/datalake`.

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

## Captures

Les images 01 à 04 sont des captures du navigateur. Les images 05 à 23 reprennent la sortie réelle des commandes, mise en page automatiquement. Cliquer sur un titre pour ouvrir l'image.

### HDFS et interfaces web

Captures du navigateur sur le conteneur local

<details>
<summary>HDFS : partitions du brut</summary>

![HDFS : partitions du brut](screenshots/01-hdfs-raw-partitions.png)

</details>

<details>
<summary>HDFS : les 90 dossiers de processed/events</summary>

![HDFS : les 90 dossiers de processed/events](screenshots/02-hdfs-processed-partitions.png)

</details>

<details>
<summary>HiveServer2 : requêtes exécutées et leurs durées</summary>

![HiveServer2 : requêtes exécutées et leurs durées](screenshots/03-hiveserver2-accueil.png)

</details>

<details>
<summary>YARN : jobs MapReduce lancés par Hive</summary>

![YARN : jobs MapReduce lancés par Hive](screenshots/04-yarn-jobs-hive.png)

</details>

### Tables et partitions

<details>
<summary>Les 13 tables externes</summary>

![Les 13 tables externes](screenshots/05-tables-hive.png)

</details>

<details>
<summary>Contrôle des volumes</summary>

![Contrôle des volumes](screenshots/06-comptages.png)

</details>

<details>
<summary>90 partitions Hive pour 90 dossiers HDFS</summary>

![90 partitions Hive pour 90 dossiers HDFS](screenshots/07-partitions-hive-hdfs.png)

</details>

### Requêtes d'analyse

<details>
<summary>Q1 : volume d'événements par jour</summary>

![Q1 : volume d'événements par jour](screenshots/08-requete-q1.png)

</details>

<details>
<summary>Q2 : applications les plus en erreur</summary>

![Q2 : applications les plus en erreur](screenshots/09-requete-q2.png)

</details>

<details>
<summary>Q3 : dépassements de SLA</summary>

![Q3 : dépassements de SLA](screenshots/10-requete-q3.png)

</details>

<details>
<summary>Q4 : indicateurs par équipe</summary>

![Q4 : indicateurs par équipe](screenshots/11-requete-q4.png)

</details>

<details>
<summary>Q5 : incidents par application</summary>

![Q5 : incidents par application](screenshots/12-requete-q5.png)

</details>

<details>
<summary>Q6 : dernier résumé d'exécution</summary>

![Q6 : dernier résumé d'exécution](screenshots/13-requete-q6.png)

</details>

### Élagage de partitions

<details>
<summary>Partitions lues avec et sans filtre</summary>

![Partitions lues avec et sans filtre](screenshots/14-elagage-partitions-lues.png)

</details>

<details>
<summary>Durées avec et sans filtre</summary>

![Durées avec et sans filtre](screenshots/14b-elagage-durees.png)

</details>

### Chiffres de analyse.md

<details>
<summary>A1 : erreurs et SLA par mois</summary>

![A1 : erreurs et SLA par mois](screenshots/15-analyse-a1.png)

</details>

<details>
<summary>A2 : codes d'erreur</summary>

![A2 : codes d'erreur](screenshots/16-analyse-a2.png)

</details>

<details>
<summary>A3 : temps de réponse par application</summary>

![A3 : temps de réponse par application](screenshots/17-analyse-a3.png)

</details>

<details>
<summary>A4 : taux par équipe</summary>

![A4 : taux par équipe](screenshots/18-analyse-a4.png)

</details>

<details>
<summary>A5 : incidents par heure</summary>

![A5 : incidents par heure](screenshots/19-analyse-a5.png)

</details>

<details>
<summary>A6 : incidents par mois</summary>

![A6 : incidents par mois](screenshots/20-analyse-a6.png)

</details>

<details>
<summary>A7 : jours les plus chargés</summary>

![A7 : jours les plus chargés](screenshots/21-analyse-a7.png)

</details>

<details>
<summary>A8 : incidents par application</summary>

![A8 : incidents par application](screenshots/22-analyse-a8.png)

</details>

<details>
<summary>Incidents observés et attendus par hasard</summary>

![Incidents observés et attendus par hasard](screenshots/23-incidents-hasard.png)

</details>
