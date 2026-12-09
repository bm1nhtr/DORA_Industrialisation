# Conduite de la partie Spark

## Contexte

Le sujet demande de construire une chaîne de traitement des logs du système DORA. Les logs et les tables de référence sont déjà fournis. Le groupe doit laisser les données d'origine intactes, calculer les résultats avec Spark, puis permettre de consulter ces résultats avec Hive et de les rechercher rapidement avec HBase.

Cette partie couvre le calcul Spark. Hive et HBase viennent ensuite, sur ce que Spark a écrit.

### Données fournies

L'enseignant fournit le répertoire `datalake/`.

| Jeu de données | Emplacement |
|---|---|
| Docker | `datalake/` |
| Cluster | `<lien_donnees_tp08_cluster>` |

| Répertoire | Contenu attendu |
|---|---|
| `datalake/raw/application_logs/` | logs applicatifs partitionnés par date |
| `datalake/reference/applications/` | référentiel des applications |
| `datalake/reference/teams/` | référentiel des équipes responsables |
| `datalake/reference/team_budgets/` | référentiel budgétaire par équipe |
| `datalake/reference/services/` | référentiel des services et endpoints |
| `datalake/reference/sla_contracts/` | objectifs SLA, disponibilité, RTO et RPO |
| `datalake/reference/deployments/` | versions et stratégies de déploiement |

Les logs contiennent notamment :

| Type d'information | Exemples de colonnes |
|---|---|
| Identification | `event_id`, `request_id`, `trace_id`, `session_id` |
| Temps | `event_ts`, `event_date`, `event_hour` |
| Application | `app_id`, `team_id`, `service_name`, `environment`, `region` |
| Technique | `endpoint`, `host`, `pod_name`, `dependency`, `build_version` |
| Mesures | `status_code`, `response_time_ms`, `bytes_in`, `bytes_out`, `retry_count` |
| Métier et qualité | `severity`, `error_code`, `is_sla_breach`, `message` |

Le référentiel budgétaire par équipe contient notamment :

| Type d'information | Exemples de colonnes |
|---|---|
| Identification | `team_id`, `budget_year`, `budget_domain` |
| Montants | `annual_budget`, `cloud_budget`, `run_budget`, `compliance_budget` |
| Analyse | `currency`, `run_budget_ratio` |

### Volume

| Environnement | Volume minimal |
|---|---|
| Docker local | au moins 10 jours et 10 000 événements par jour |
| Cluster Hadoop | au moins 30 jours et 50 000 événements par jour |

Le jeu Docker de ce dépôt :

| Période | Volume |
|---|---:|
| Décembre 2025 | 310 000 événements |
| Janvier 2026 | 310 000 événements |
| Février 2026 | 280 000 événements |

Soit 900 000 événements sur 90 jours. C'est le jeu lu par le job de cette partie.

### Zones

| Zone | Rôle |
|---|---|
| `raw` | données brutes fournies |
| `reference` | référentiels fournis |
| `processed` | résultats produits par les traitements Spark |
| `audit` | rejets, contrôles et traces d'exécution |

## Partie 1

`raw/` et `reference/` viennent de l'enseignant. Au départ ils sont sur le disque Windows, pas encore sur HDFS. Les déposer sur HDFS se fait avec `hdfs dfs -put`, avant Spark. Le job Spark ne copie pas les fichiers. Il lit seulement `/user/hadoop/dora/raw` et `/user/hadoop/dora/reference`.

Le sujet demande `/user/<identifiant>/datalake`. Sur ce Docker, `<identifiant>` est `hadoop`, donc `/user/hadoop` est le préfixe attendu. Le pipeline utilise `dora` à la place de `datalake` : les données sont sous `/user/hadoop/dora`.

Après la lecture, le job calcule et écrit dans `processed/` : les logs enrichis du nom d'application et du délai SLA, les indicateurs par jour pour chaque application, les indicateurs par jour pour chaque équipe, et 309 heures considérées comme des incidents.

`audit/` contient deux choses. Une ligne qui viole l'une des neuf règles (identifiant manquant, date fausse, application inconnue, …) va dans `audit/rejected_logs`. Sur les données fournies par l'enseignant, ce nombre vaut 0. Une ligne de synthèse de l'exécution va dans `audit/run_summary` : combien de lignes ont été lues, combien ont été rejetées, combien d'incidents.

Une ligne lente, ou une ligne `ERROR` sans code d'erreur, reste une ligne valide. Elle reste dans `processed/`. Le job se contente de compter ces lignes et d'écrire le nombre dans la synthèse. Il ne les envoie pas dans `rejected_logs`.

La section suivante lance le job sur les 900 000 lignes. La section d'après rejoue le même job sur un fichier de 50 lignes, dans un autre dossier HDFS. Les logs d'origine restent en place.

## Lancer le pipeline

Deux moments. La première fois, on dépose les données, on copie le job, on le lance, puis on lit le résultat. Plus tard, on rouvre le conteneur et on regarde les mêmes dossiers. Les fichiers y sont déjà. On relance Spark seulement pour ajouter une nouvelle ligne à `audit/run_summary`.

### 1. Démarrer le conteneur

Docker Desktop doit déjà tourner. Sinon `docker` répond `failed to connect to the docker API`. Cette commande répond par un numéro de version quand Docker est prêt :

```powershell
docker info --format "{{.ServerVersion}}"
```

Ensuite :

```powershell
docker start tp-hadoop
docker inspect tp-hadoop --format "health={{.State.Health.Status}} restarts={{.RestartCount}}"
```

Répéter la deuxième commande jusqu'à ce que `restarts` ne change plus. Cette partie a besoin de HDFS et de YARN. Le statut `health` décrit l'image entière. On passe à l'étape 2 quand le safe mode est quitté et que la commande suivante affiche `PART1_PORTS_OPEN`.

```powershell
docker exec tp-hadoop bash -lc "until hdfs dfsadmin -safemode get; do sleep 2; done; hdfs dfsadmin -safemode leave"
docker exec tp-hadoop bash -lc "nc -z localhost 9000 && nc -z localhost 9870 && nc -z localhost 8088 && echo PART1_PORTS_OPEN"
```

La première commande attend le NameNode, puis quitte le safe mode. `9000` est le NameNode, `9870` sa page web, `8088` la page YARN.

### 2. Voir ce qui est déjà sur HDFS

```powershell
docker exec tp-hadoop bash -lc "hdfs dfs -ls /user/hadoop/dora"
```

Cette commande affiche le dossier. Elle sert à choisir la suite.

- La réponse liste `raw` et `reference` : les données sont déjà déposées. Pour relancer le calcul, passer à l'étape 4. Pour revoir le résultat, passer à l'étape 6.
- La réponse est `No such file` : faire l'étape 3.

Le même dossier se voit dans le navigateur. Ouvrir http://localhost:9870, cliquer sur **Utilities**, puis **Browse the file system**, et saisir :

```text
/user/hadoop/dora
```

Entrer dans `raw`, puis `application_logs`, `year=2025`, `month=12`, `day=01` pour ouvrir le CSV d'une journée. La page et `hdfs dfs -ls` lisent le même chemin.

![NameNode en local : dossiers sous /user/hadoop/dora](img/1.png)

*Figure 1. Exemple en local, sur http://localhost:9870 : `audit`, `processed`, `raw` et `reference` sous `/user/hadoop/dora`.*

Au retour, l'heure affichée sur `raw` est celle du dépôt. L'heure sur `processed` est celle de la dernière écriture Spark.

### 3. Déposer les logs, la première fois

```powershell
docker cp "c:\Users\minhm\OneDrive - Efrei\S7_BigdataFrameWork\big-data\tp\08-dora-industrialisation\datalake" tp-hadoop:/tmp/datalake
docker exec tp-hadoop bash -lc "hdfs dfs -mkdir -p /user/hadoop/dora && hdfs dfs -put /tmp/datalake/raw /tmp/datalake/reference /user/hadoop/dora/ && hdfs dfs -ls /user/hadoop/dora"
```

La première ligne copie le datalake Windows dans le conteneur. La seconde crée `/user/hadoop/dora` et y envoie `raw` et `reference` ensemble. Tant que `raw` est listé à l'étape 2, ce dépôt reste valable. Un lancement Spark suivant réécrit `processed` et ajoute une ligne à `audit/run_summary`.

### 4. Copier le job dans le conteneur

```powershell
docker exec tp-hadoop bash -lc "mkdir -p /tmp/dora/partie-1-spark"
docker cp "<dossier-du-depot>\partie-1-spark\dora_pipeline.py" tp-hadoop:/tmp/dora/partie-1-spark/dora_pipeline.py
```

`mkdir` prépare le dossier. `docker cp` y place `dora_pipeline.py`. Spark exécute ce fichier, celui qui est dans le conteneur. Si le conteneur est neuf, refaire ces deux commandes. Si le fichier est déjà dans `/tmp/dora/partie-1-spark`, passer à l'étape 5.

### 5. Lancer Spark

Juste après la commande, ouvrir http://localhost:8088. C'est la page YARN des jobs en cours. Cliquer sur `dora_pipeline`. Pendant le calcul, http://localhost:4040 montre le détail Spark. Cette page se ferme à la fin du job.

```powershell
docker exec tp-hadoop bash -lc "cd /tmp/dora && spark-submit --master yarn --deploy-mode client --num-executors 1 --executor-memory 512m --driver-memory 768m partie-1-spark/dora_pipeline.py /user/hadoop/dora"
```

Le job lit `raw` et `reference`, puis écrit `processed/` et `audit/`. Sur 900 000 lignes, il dure environ trois minutes. La fin est la ligne `RUN_SUMMARY` dans le terminal. Y lire `rows_in` 900000, `rows_rejected` 0, `incidents` 309.

![YARN en local : job dora_pipeline terminé](img/2.png)

*Figure 2. Exemple en local, sur http://localhost:8088 : le job `dora_pipeline` est `FINISHED` / `SUCCEEDED`. Les heures de la page sont en `+0100` (17:14 à 17:17).*

![NameNode en local : audit/run_summary](img/3.png)

*Figure 3. Exemple en local, sur http://localhost:9870 : `audit/run_summary`. Le dossier `run_date=2026-12-05` est modifié à 17:17.*

Le conteneur tourne en UTC. La ligne `RUN_SUMMARY` prend `datetime.now()` dans le conteneur, donc elle écrit `16:17:52`.

La page `localhost:9870` s'ouvre sur Windows, au fuseau `+01:00`. HDFS stocke un seul instant. La page ajoute une heure à l'affichage, d'où `17:17`. La page YARN ci-dessus fait de même : la fin du job y est `17:17:53 +0100`.

Vérification faite à part : le conteneur annonçait `16:51 UTC`, Windows `17:51 +01:00`. L'écart est d'une heure, le même que sur ces deux pages. Ce ne sont pas deux exécutions.

Exemple de ligne en fin de job sur le jeu complet :

```text
RUN_SUMMARY {"run_id": "51a03aa09f97", "base": "/user/hadoop/dora", "input_files": 90, "rows_in": 900000, "rows_valid": 900000, "rows_rejected": 0, "rejected_by_reason": "{}", "warn_sla_flag_mismatch": 0, "warn_events_before_deploy": 428554, "info_error_without_code": 35647, "incidents": 309, "min_5xx": 5, "min_error_rate": 0.2, "duration_s": 203.7, "run_ts": "2026-12-05 16:17:52", "run_date": "2026-12-05"}
```

Ce résultat est copié dans `resultats/audit-run-summary.txt`.

### 6. Revoir le résultat

Spark reste arrêté. Les fichiers écrits au lancement sont toujours sur HDFS.

```powershell
docker exec tp-hadoop bash -lc "hdfs dfs -ls /user/hadoop/dora; echo '---'; hdfs dfs -ls /user/hadoop/dora/processed"
```

Dans le navigateur, rouvrir http://localhost:9870, **Utilities**, **Browse the file system**, chemin `/user/hadoop/dora`.

- `raw` garde les logs d'origine.
- `processed` contient `events`, `daily_app_metrics`, `daily_team_metrics`, `incident_candidates`.
- `audit` contient `rejected_logs` et `run_summary`.

L'horloge du conteneur est UTC. `run_ts` dans `RUN_SUMMARY` est écrit avec cette heure. La page 9870 affiche l'heure de Windows, UTC+1. Le même instant y apparaît donc une heure plus tard : `16:17:52` dans le terminal, `17:17` sur la page.

## Essai sur dora_test

Ce second lancement laisse `/user/hadoop/dora` intact. Le fichier de 50 lignes va dans `/user/hadoop/dora_test`, et le même job lit ce chemin.

### 1. Créer le fichier de 50 lignes

`make_damaged.py` lit une journée de logs réels, garde 40 lignes saines, ajoute 10 lignes abîmées, et écrit un nouveau fichier. Parmi ces 10 lignes, une a `severity` vide et une autre a `severity` à `FATAL`.

```powershell
python "<dossier-du-depot>\partie-1-spark\make_damaged.py" "c:\Users\minhm\OneDrive - Efrei\S7_BigdataFrameWork\big-data\tp\08-dora-industrialisation\datalake\raw\application_logs\year=2025\month=12\day=01\application_logs.csv" "$env:TEMP\damaged.csv"
```

Le terminal affiche `50 lignes, 10 défauts, attendu 10 rejets sur 50`.

### 2. Copier ce fichier dans le conteneur

```powershell
docker cp "$env:TEMP\damaged.csv" tp-hadoop:/tmp/damaged.csv
```

### 3. Le déposer dans un dossier HDFS à part

Le job compare `app_id` aux tables de `reference`. On copie donc `reference` depuis `/user/hadoop/dora`.

```powershell
docker exec tp-hadoop bash -lc "hdfs dfs -rm -r -f /user/hadoop/dora_test; hdfs dfs -mkdir -p /user/hadoop/dora_test/raw/application_logs/year=2025/month=12/day=01; hdfs dfs -put /tmp/damaged.csv /user/hadoop/dora_test/raw/application_logs/year=2025/month=12/day=01/application_logs.csv; hdfs dfs -cp /user/hadoop/dora/reference /user/hadoop/dora_test/reference"
```

Pour le voir : http://localhost:9870, **Utilities**, **Browse the file system**, chemin :

```text
/user/hadoop/dora_test/raw/application_logs/year=2025/month=12/
```

![NameNode en local : dora et dora_test](img/4.png)

*Figure 4. Exemple en local, sur http://localhost:9870 : `/user/hadoop` contient `dora` et `dora_test`. Le jeu d'origine reste en place.*

### 4. Lancer le job sur ce dossier

Spark exécute le fichier qui est dans le conteneur, pas celui qui vient d'être modifié sur Windows. On recopie donc `dora_pipeline.py` avant le lancement. Le chemin final est `/user/hadoop/dora_test`.

```powershell
docker cp "<dossier-du-depot>\partie-1-spark\dora_pipeline.py" tp-hadoop:/tmp/dora/partie-1-spark/dora_pipeline.py
docker exec tp-hadoop bash -lc "cd /tmp/dora && spark-submit --master yarn --deploy-mode client --num-executors 1 --executor-memory 512m --driver-memory 768m partie-1-spark/dora_pipeline.py /user/hadoop/dora_test"
```

Sur 50 lignes, le job dure environ une minute. La ligne `RUN_SUMMARY` porte `rows_in` 50, `rows_valid` 40, `rows_rejected` 10. Dans `rejected_by_reason`, `severity_invalide` vaut 2 : la valeur `FATAL` et la cellule vide. `event_id_en_double` vaut 1. Les sept autres raisons valent 1.

```text
RUN_SUMMARY {"run_id": "cec5b8c758a4", "base": "/user/hadoop/dora_test", "input_files": 1, "rows_in": 50, "rows_valid": 40, "rows_rejected": 10, "rejected_by_reason": "{\"app_id_inconnu\": 1, \"app_id_manquant\": 1, \"date_differente_du_chemin\": 1, \"event_id_en_double\": 1, \"event_id_manquant\": 1, \"event_ts_invalide\": 1, \"response_time_invalide\": 1, \"severity_invalide\": 2, \"status_code_invalide\": 1}", "warn_sla_flag_mismatch": 0, "warn_events_before_deploy": 40, "info_error_without_code": 3, "incidents": 0, "min_5xx": 5, "min_error_rate": 0.2, "duration_s": 15.5, "run_ts": "2026-12-05 20:42:22", "run_date": "2026-12-05"}
```

Pour revoir ce résultat plus tard, rouvrir le conteneur et le NameNode suffit. Le chemin à ouvrir sur http://localhost:9870 est `/user/hadoop/dora_test`. Le jeu complet reste sous `/user/hadoop/dora`.

![NameNode en local : CSV du jeu dora_test](img/5.png)

*Figure 5. Exemple en local, sur http://localhost:9870 : le CSV abîmé, `application_logs.csv`, sous `/user/hadoop/dora_test/raw/application_logs/year=2025/month=12/day=01`.*

## Travail en groupe

HDFS est dans le conteneur de chaque machine. Les dossiers `processed/` d'un PC restent sur ce PC. Sur une autre machine, on dépose `raw` et `reference`, puis on lance `dora_pipeline.py`. Hive et HBase lisent ensuite ces dossiers, sur la machine où le job a tourné.
