# Partie 1 : HDFS et Spark (qualité, enrichissement, indicateurs, audit)


Charge le Data Lake dans HDFS puis traite les 900 000 événements avec Spark. Produit les Parquet de `processed/` et l'audit. Les parties 2 (Hive) et 3 (HBase) lisent ce que cette partie écrit.

Fichiers : `partie-1-spark/dora_pipeline.py` (job principal), `make_damaged.py` (jeu abîmé pour tester les rejets), `resultats/`.

Pour suivre le déroulé étape par étape, avec les captures d'écran de chaque page (NameNode, YARN, audit, jeu abîmé), lire [`code-of-conduct.md`](code-of-conduct.md).

## Arborescence du dépôt

```text
.
├── .gitignore
├── Self.md                              notes de parcours, en dehors du rendu
└── partie-1-spark/
    ├── README.md                        ce document
    ├── code-of-conduct.md               conduite de la partie, captures commentées
    ├── dora_pipeline.py                 job Spark
    ├── make_damaged.py                  fabrique le jeu de 50 lignes (40 saines, 10 abîmées)
    ├── img/
    │   ├── 1.png                        NameNode, /user/hadoop/dora
    │   ├── 2.png                        YARN, job dora_pipeline terminé
    │   ├── 3.png                        NameNode, audit/run_summary
    │   ├── 4.png                        NameNode, dora et dora_test
    │   └── 5.png                        NameNode, CSV du jeu dora_test
    └── resultats/
        ├── arborescence-hdfs.txt        tailles mesurées sous /user/hadoop/dora
        └── audit-run-summary.txt        copie de la ligne RUN_SUMMARY
```

## Quick start

Un seul passage : déposer les données, copier le job, le lancer. Le terminal affiche `RUN_SUMMARY` au bout d'environ trois minutes. Les nombres attendus sont `rows_in` 900000, `rows_rejected` 0, `incidents` 309.

Ouvrir le terminal à la racine de ce dépôt, celle qui contient `partie-1-spark/`. Le chemin du dossier `datalake` se récupère comme dans le README à la racine. On le colle une fois dans `$datalake`. Les commandes suivantes réutilisent cette variable.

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

### 2. Déposer raw et reference sur HDFS

```powershell
$datalake = ""   # exemple : C:\Users\moi\big-data\tp\08-dora-industrialisation\datalake
docker cp "$datalake" tp-hadoop:/tmp/datalake
docker exec tp-hadoop bash -lc "hdfs dfs -mkdir -p /user/hadoop/dora && hdfs dfs -put /tmp/datalake/raw /tmp/datalake/reference /user/hadoop/dora/ && hdfs dfs -ls /user/hadoop/dora"
```

La première commande copie le datalake Windows dans le conteneur. La seconde crée `/user/hadoop/dora` et y envoie `raw` et `reference`.

Le sujet demande `/user/<identifiant>/datalake`. Sur ce Docker, `<identifiant>` est `hadoop`, donc `/user/hadoop` est le préfixe attendu. Le pipeline utilise `dora` à la place de `datalake` : les données sont sous `/user/hadoop/dora` parce que `datalake` est trop general.

### 3. Copier le job dans le conteneur

```powershell
docker exec tp-hadoop bash -lc "mkdir -p /tmp/dora/partie-1-spark"
docker cp .\partie-1-spark\dora_pipeline.py tp-hadoop:/tmp/dora/partie-1-spark/dora_pipeline.py
```

Spark n'exécute que le fichier présent dans le conteneur.

### 4. Lancer le pipeline

```powershell
docker exec tp-hadoop bash -lc "cd /tmp/dora && spark-submit --master yarn --deploy-mode client --num-executors 1 --executor-memory 512m --driver-memory 768m partie-1-spark/dora_pipeline.py /user/hadoop/dora"
```

Le job lit `/user/hadoop/dora/raw` et `/user/hadoop/dora/reference`, puis écrit `processed/` et `audit/`.

## Vérifier sur les ports locaux

Ouvrir ces pages dans le navigateur. Elles lisent le conteneur Docker de la machine.

| Port | Page | Quand l'ouvrir |
|---|---|---|
| http://localhost:8088 | YARN, jobs depuis le dernier démarrage du ResourceManager | juste après `spark-submit`. Cliquer sur `dora_pipeline`. |
| http://localhost:18080 | Spark History Server, jobs déjà terminés | pour revoir un job après un redémarrage du conteneur. |
| http://localhost:4040 | détail Spark de ce job | pendant le calcul. La page se ferme quand le job se termine. |
| http://localhost:9870 | NameNode, fichiers HDFS | après la ligne `RUN_SUMMARY`, pour voir ce qui a été écrit. |

La page `8088` ne garde la liste qu'en mémoire. Au redémarrage du conteneur, le ResourceManager repart à vide et la liste est vide. Les Parquet écrits restent sur HDFS. Les jobs Spark passés se rouvrent sur `18080`.

Sur le NameNode : **Utilities**, puis **Browse the file system**, chemin :

```text
/user/hadoop/dora
```

`raw` garde les logs d'origine. `processed` contient `events`, `daily_app_metrics`, `daily_team_metrics` et `incident_candidates`. `audit` contient `rejected_logs` et `run_summary`.

Pour un jour de logs bruts : `raw`, puis `application_logs`, `year=2025`, `month=12`, `day=01`.

L'heure du conteneur est UTC, donc `run_ts` dans `RUN_SUMMARY` est en UTC. Les pages `9870`, `8088` et `18080` s'ouvrent sur Windows (`+01:00`) et affichent une heure de plus. `16:17:52` dans le terminal et `17:17` sur la page sont le même instant.

## Les zones HDFS

| Zone | Contenu | Qui écrit |
|---|---|---|
| `raw` | logs CSV partitionnés `year=/month=/day=` | personne après le chargement |
| `reference` | 6 CSV (applications, équipes, budgets, services, SLA, déploiements) | personne après le chargement |
| `processed` | Parquet : `events`, `daily_app_metrics`, `daily_team_metrics`, `incident_candidates` | Spark |
| `audit` | `rejected_logs`, `run_summary` | Spark (ajout seulement pour le résumé) |

Le job ne modifie pas `raw`. Hive et HBase lisent ensuite `processed/` et `audit/`. Cette partie ne construit pas les tables HBase.

## Le job Spark pas à pas (`partie-1-spark/dora_pipeline.py`)

1. **Lecture** : les 90 CSV sont lus avec un schéma explicite de 30 colonnes, toutes en texte. Pas d'`inferSchema`, parce que l'inférence relit les fichiers et peut typer une colonne autrement d'un jour à l'autre. Le chemin du fichier (`input_file_name`) donne la date du dossier.
2. **Conversion** : `event_ts` devient un timestamp, `status_code` et `response_time_ms` des entiers, `is_sla_breach` un booléen. Une valeur illisible devient `null`, ce qui déclenche un rejet nommé au lieu de faire planter le job.
3. **Qualité** : huit règles dans une liste, la première qui échoue donne la raison du rejet : `event_id_manquant`, `event_ts_invalide`, `app_id_manquant`, `app_id_inconnu`, `severity_invalide`, `status_code_invalide`, `response_time_invalide`, `date_differente_du_chemin`. `severity_invalide` couvre une valeur hors `INFO`, `WARN`, `ERROR`, y compris une cellule vide : à la lecture, une cellule vide devient `null`, et `isin` sur `null` ne rejette pas la ligne. Une neuvième règle, `event_id_en_double`, ne s'applique qu'aux lignes déjà valides, sinon une ligne cassée qui partage un `event_id` ferait passer la ligne saine pour un doublon.
4. **Cache** : le DataFrame contrôlé est mis en cache, car quatre écritures et plusieurs comptes le réutilisent. Sans cache, Spark relirait les CSV à chaque action.
5. **Enrichissement** : jointures `broadcast` avec les référentiels. Ils font quelques dizaines de lignes, donc on envoie une copie à chaque executor au lieu de faire un shuffle des 900 000 lignes.
6. **Contrôles de cohérence** : recalcul de `response_time_ms > sla_ms` comparé à `is_sla_breach`, comptage des événements antérieurs au `deployed_at` de leur déploiement, comptage des `ERROR` sans code. Ils vont dans le résumé comme avertissements, jamais en rejet, parce que 47,6 % des lignes précèdent leur déploiement, ce qui est une particularité du jeu de données et pas une ligne invalide.
7. **Indicateurs** : par jour et par application (événements, erreurs, taux d'erreur, latence moyenne, percentile 95 par `percentile_approx`, dépassements SLA), puis par équipe avec le budget.
8. **Incidents** : par application et par heure, incident si au moins 5 réponses 5xx et un taux d'erreur d'au moins 20 %. Le choix de ces seuils est chiffré dans la section suivante.
9. **Écriture** : `repartition("event_date")` puis `partitionBy("event_date")` en Parquet, ce qui donne un fichier par jour. `partitionOverwriteMode=dynamic` permet de réécrire un jour sans toucher aux autres.
10. **Audit** : les rejets partent dans `audit/rejected_logs` avec leur raison et l'enregistrement d'origine en JSON. Le résumé (identifiant de run, comptes, avertissements, durée) s'ajoute à `audit/run_summary`.

## Pourquoi ces indicateurs

L'énoncé demande des « indicateurs opérationnels » sans en fixer la formule. Chaque indicateur répond à une requête que l'énoncé impose à Hive.

| Indicateur | Raison du choix |
|---|---|
| `events` | volume d'événements par jour |
| `errors`, `error_rate` | applications les plus en erreur. Le taux compare des applications de volumes différents, ce que le nombre seul ne permet pas |
| `avg_response_ms` | vue générale du temps de réponse |
| `p95_response_ms` | lenteurs que la moyenne cache : 5 % des requêtes sont plus lentes que cette valeur |
| `sla_breaches` | dépassements de SLA |
| `daily_team_metrics` | indicateurs par équipe, avec le budget |

## Schéma et rejets

Les 30 colonnes du log sont d'abord lues en texte. Le tableau donne le type après conversion. Une valeur illisible devient `null`. Seules les règles de la dernière colonne rejettent la ligne.

| Colonne | Type | Contrôle |
|---|---|---|
| `event_id` | texte | vide ou absent : `event_id_manquant`. Doublon parmi les lignes déjà valides : `event_id_en_double` |
| `event_ts` | timestamp | `null` : `event_ts_invalide` |
| `event_date` | date | `null`, ou date différente du dossier `year=/month=/day=` : `date_differente_du_chemin` |
| `event_hour` | entier | aucun rejet |
| `app_id` | texte | vide ou absent : `app_id_manquant`. Absent du référentiel applications : `app_id_inconnu` |
| `team_id` | texte | aucun rejet |
| `service_name` | texte | aucun rejet |
| `environment` | texte | aucun rejet |
| `region` | texte | aucun rejet |
| `endpoint` | texte | aucun rejet |
| `event_type` | texte | aucun rejet |
| `severity` | texte | autre que `INFO`, `WARN`, `ERROR`, y compris une cellule vide : `severity_invalide` |
| `status_code` | entier | `null` ou hors 100–599 : `status_code_invalide` |
| `response_time_ms` | entier | `null` ou négatif : `response_time_invalide` |
| `bytes_in` | entier long | aucun rejet |
| `bytes_out` | entier long | aucun rejet |
| `request_id` | texte | aucun rejet |
| `trace_id` | texte | aucun rejet |
| `session_id` | texte | aucun rejet |
| `user_type` | texte | aucun rejet |
| `channel` | texte | aucun rejet |
| `dependency` | texte | aucun rejet |
| `deployment_id` | texte | aucun rejet |
| `build_version` | texte | aucun rejet |
| `host` | texte | aucun rejet |
| `pod_name` | texte | aucun rejet |
| `retry_count` | entier | aucun rejet |
| `error_code` | texte | aucun rejet, même quand `severity` vaut `ERROR` |
| `is_sla_breach` | booléen | aucun rejet |
| `message` | texte | aucun rejet |

Les six CSV de `reference/` sont déposés tels quels. Le job n'en lit que cinq, tous en texte d'après leur en-tête. Il ne caste que les colonnes utilisées dans un calcul.

| Fichier | Colonnes lues par le job | Type imposé |
|---|---|---|
| `applications` | `app_id`, `app_name`, `criticality`, `tier` | texte |
| `teams` | `team_id`, `team_name`, `domain` | texte |
| `sla_contracts` | `app_id`, `sla_ms` | `sla_ms` en entier |
| `deployments` | `deployment_id`, `deployed_at` | `deployed_at` en timestamp |
| `team_budgets` | `team_id`, `annual_budget`, `run_budget` | les deux montants en entier long |
| `services` | aucune | le fichier est sur HDFS, le job ne le lit pas |

Trois contrôles restent des avertissements dans `run_summary`, pas des rejets : l'écart entre `is_sla_breach` et `response_time_ms > sla_ms`, un événement antérieur à `deployed_at`, et une ligne `ERROR` sans `error_code`.

## Partitionnement et performance

| Décision | Choix | Raison chiffrée |
|---|---|---|
| Partition de `processed` | `event_date` seul | les requêtes filtrent par date, 90 dossiers |
| Pas de `app_id` en partition | colonne simplement filtrable | 12 applications × 90 jours = 1 080 dossiers de 833 lignes en moyenne, soit des petits fichiers qui ralentissent HDFS et Hive |
| Format | Parquet | 75 Mo contre 293,5 Mo de CSV, lecture par colonnes, filtres poussés dans les fichiers |
| Partitions de shuffle | 8 au lieu de 200 | 900 000 lignes en local, 200 partitions seraient presque vides |
| Mémoire | 1 executor de 512 Mo | le NodeManager n'a que 2 Go, l'ApplicationMaster en prend 896 Mo |

Un essai avec `--executor-memory 1g` et `--num-executors 2` est resté bloqué : un executor de 1 Go, avec son surcoût, ne rentre plus à côté de l'ApplicationMaster. Avec 512 Mo, un seul executor tient (896 + 896 = 1 792 Mo). Le job dure environ 205 s.

## Pourquoi ces seuils d'incident

Sur les 25 920 cellules (application, jour, heure) le taux d'erreur médian est de 7,5 % et le 99e centile de 20,4 %, avec 7 réponses 5xx au 99e centile. Un taux seul s'emballe sur les cellules de 16 événements (2 erreurs font déjà 12,5 %). Un nombre seul ignore le volume. La règle combinée (au moins 5 réponses 5xx et au moins 20 %) retient 309 cellules (1,19 %), contre 322 pour le taux seul et 616 pour 7 réponses 5xx. Le seuil tombe donc sur les environ 1 % de cellules les plus mauvaises.

## Jeu abîmé : tester les règles de rejet

`make_damaged.py` lit une journée de logs réels, garde 40 lignes saines et ajoute 10 lignes abîmées. Le terminal doit afficher `50 lignes, 10 défauts, attendu 10 rejets sur 50`. Deux de ces lignes portent sur `severity` : une valeur `FATAL`, et une cellule vide. Les autres couvrent `event_id_manquant`, `event_ts_invalide`, `app_id_manquant`, `app_id_inconnu`, `status_code_invalide`, `response_time_invalide`, `date_differente_du_chemin` et `event_id_en_double`.

Le fichier part dans `/user/hadoop/dora_test`, à part du jeu complet. `reference` est copié depuis `/user/hadoop/dora`, parce que le job s'en sert pour reconnaître un `app_id` inconnu. Spark exécute le fichier qui est dans le conteneur, donc on recopie `dora_pipeline.py` avant le lancement. Le chemin final est `/user/hadoop/dora_test`.

```powershell
python .\partie-1-spark\make_damaged.py "$datalake\raw\application_logs\year=2025\month=12\day=01\application_logs.csv" "$env:TEMP\damaged.csv"
docker cp "$env:TEMP\damaged.csv" tp-hadoop:/tmp/damaged.csv
docker cp .\partie-1-spark\dora_pipeline.py tp-hadoop:/tmp/dora/partie-1-spark/dora_pipeline.py
docker exec tp-hadoop bash -lc "hdfs dfs -rm -r -f /user/hadoop/dora_test; hdfs dfs -mkdir -p /user/hadoop/dora_test/raw/application_logs/year=2025/month=12/day=01; hdfs dfs -put /tmp/damaged.csv /user/hadoop/dora_test/raw/application_logs/year=2025/month=12/day=01/application_logs.csv; hdfs dfs -cp /user/hadoop/dora/reference /user/hadoop/dora_test/reference"
docker exec tp-hadoop bash -lc "cd /tmp/dora && spark-submit --master yarn --deploy-mode client --num-executors 1 --executor-memory 512m --driver-memory 768m partie-1-spark/dora_pipeline.py /user/hadoop/dora_test"
```

Sur ce jeu, `severity_invalide` doit compter 2 et `event_id_en_double` doit compter 1. La cellule vide est rejetée avant le contrôle de doublon. Un essai précédent comptait le doublon aussi sur les lignes déjà cassées : une ligne abîmée qui partageait un `event_id` avec une ligne saine faisait rejeter la ligne saine. Le rang de doublon ne se calcule plus que parmi les lignes déjà valides.

Si une commande bloque, `code-of-conduct.md` reprend le même enchaînement, avec les captures et le détail de chaque étape.
