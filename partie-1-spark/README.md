# Partie 1 : HDFS et Spark (qualité, enrichissement, indicateurs, audit)


Charge le Data Lake dans HDFS puis traite les 900 000 événements avec Spark. Produit les Parquet de `processed/` et l'audit. Les parties 2 (Hive) et 3 (HBase) lisent ce que cette partie écrit.

Fichiers : `partie-1-spark/dora_pipeline.py` (job principal), `make_damaged.py` (jeu abîmé pour tester les rejets), `resultats/`.

## Arborescence du dépôt

```text
.
├── .gitignore
├── Self.md                              notes de parcours, en dehors du rendu
└── partie-1-spark/
    ├── README.md                        ce document
    ├── code-of-conduct.md               conduite de la partie, captures commentées
    ├── dora_pipeline.py                 job Spark
    ├── make_damaged.py                  fabrique le jeu de 49 lignes (40 saines, 9 abîmées)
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

## Arborescence HDFS

Après le chargement et un passage du pipeline, HDFS contient ceci sous `/user/hadoop/dora`. Spark lit `raw/` et `reference/`. Il écrit `processed/` et `audit/`. Il ne modifie pas les logs d'origine.

```text
/user/hadoop/dora/
├── raw/application_logs/                 293,5 Mo    90 CSV, un dossier par jour (year=/month=/day=)
├── reference/                              6,1 Ko    6 CSV (applications, équipes, budgets, services, SLA, déploiements)
├── processed/
│   ├── events/                            75,0 Mo    Parquet, un fichier par event_date
│   ├── daily_app_metrics/                300,0 Ko
│   ├── daily_team_metrics/               237,7 Ko
│   └── incident_candidates/              201,4 Ko    309 heures retenues
└── audit/
    ├── rejected_logs/                          0    aucune ligne rejetée sur le jeu fourni
    └── run_summary/                        8,8 Ko    une ligne de synthèse par exécution
```

Les tailles viennent de `resultats/arborescence-hdfs.txt`. La ligne `RUN_SUMMARY` du même passage est recopiée dans `resultats/audit-run-summary.txt`.

## Quick start

Un seul passage : déposer les données, copier le job, le lancer. Le terminal affiche `RUN_SUMMARY` au bout d'environ trois minutes. Les nombres attendus sont `rows_in` 900000, `rows_rejected` 0, `incidents` 309.

### 1. Démarrer le conteneur

```powershell
docker start tp-hadoop
docker inspect tp-hadoop --format "health={{.State.Health.Status}} restarts={{.RestartCount}}"
```

Répéter la deuxième commande jusqu'à lire `healthy`. Le statut reste `starting` environ deux minutes.

S'il reste `starting` après un arrêt puis un redémarrage :

```powershell
docker exec tp-hadoop bash -lc "hdfs dfsadmin -safemode leave"
```

Relancer `docker inspect` et attendre `healthy`.

### 2. Déposer raw et reference sur HDFS

```powershell
docker cp "c:\Users\minhm\OneDrive - Efrei\S7_BigdataFrameWork\big-data\tp\08-dora-industrialisation\datalake" tp-hadoop:/tmp/datalake
docker exec tp-hadoop bash -lc "hdfs dfs -mkdir -p /user/hadoop/dora && hdfs dfs -put /tmp/datalake/raw /tmp/datalake/reference /user/hadoop/dora/ && hdfs dfs -ls /user/hadoop/dora"
```

La première commande copie le datalake Windows dans le conteneur. La seconde crée `/user/hadoop/dora` et y envoie `raw` et `reference`.

### 3. Copier le job dans le conteneur

```powershell
docker exec tp-hadoop bash -lc "mkdir -p /tmp/dora/partie-1-spark"
docker cp "<dossier-du-depot>\partie-1-spark\dora_pipeline.py" tp-hadoop:/tmp/dora/partie-1-spark/dora_pipeline.py
```

Spark n'exécute que le fichier présent dans le conteneur.

### 4. Lancer le pipeline

```powershell
docker exec tp-hadoop bash -lc "cd /tmp/dora && spark-submit --master yarn --deploy-mode client --num-executors 1 --executor-memory 512m --driver-memory 768m partie-1-spark/dora_pipeline.py /user/hadoop/dora"
```

Le job lit `/user/hadoop/dora/raw` et `/user/hadoop/dora/reference`, puis écrit `processed/` et `audit/`.

## Vérifier sur les ports locaux

Ouvrir ces pages dans le navigateur. Les trois lisent le conteneur Docker de la machine.

| Port | Page | Quand l'ouvrir |
|---|---|---|
| http://localhost:8088 | YARN, jobs en cours | juste après `spark-submit`. Cliquer sur `dora_pipeline`. |
| http://localhost:4040 | détail Spark de ce job | pendant le calcul. La page se ferme quand le job se termine. |
| http://localhost:9870 | NameNode, fichiers HDFS | après la ligne `RUN_SUMMARY`, pour voir ce qui a été écrit. |

Sur le NameNode : **Utilities**, puis **Browse the file system**, chemin :

```text
/user/hadoop/dora
```

`raw` garde les logs d'origine. `processed` contient `events`, `daily_app_metrics`, `daily_team_metrics` et `incident_candidates`. `audit` contient `rejected_logs` et `run_summary`.

Pour un jour de logs bruts : `raw`, puis `application_logs`, `year=2025`, `month=12`, `day=01`.

L'heure du conteneur est UTC, donc `run_ts` dans `RUN_SUMMARY` est en UTC. Les pages `9870` et `8088` s'ouvrent sur Windows (`+01:00`) et affichent une heure de plus. `16:17:52` dans le terminal et `17:17` sur la page sont le même instant.

## Les zones HDFS

| Zone | Contenu | Qui écrit |
|---|---|---|
| `raw` | logs CSV partitionnés `year=/month=/day=` | personne après le chargement |
| `reference` | 6 CSV (applications, équipes, budgets, services, SLA, déploiements) | personne après le chargement |
| `processed` | Parquet : `events`, `daily_app_metrics`, `daily_team_metrics`, `incident_candidates`, plus `hbase_puts` (texte) | Spark |
| `audit` | `rejected_logs`, `run_summary` | Spark (ajout seulement pour le résumé) |

## Le job Spark pas à pas (`partie-1-spark/dora_pipeline.py`)

1. **Lecture** : les 90 CSV sont lus avec un schéma explicite de 30 colonnes, toutes en texte. Pas d'`inferSchema`, parce que l'inférence relit les fichiers et peut typer une colonne autrement d'un jour à l'autre. Le chemin du fichier (`input_file_name`) donne la date du dossier.
2. **Conversion** : `event_ts` devient un timestamp, `status_code` et `response_time_ms` des entiers, `is_sla_breach` un booléen. Une valeur illisible devient `null`, ce qui déclenche un rejet nommé au lieu de faire planter le job.
3. **Qualité** : huit règles dans une liste, la première qui échoue donne la raison du rejet : `event_id_manquant`, `event_ts_invalide`, `app_id_manquant`, `app_id_inconnu`, `severity_invalide`, `status_code_invalide`, `response_time_invalide`, `date_differente_du_chemin`. Une neuvième, `event_id_en_double`, ne s'applique qu'aux lignes déjà valides, sinon une ligne cassée qui partage un `event_id` ferait passer la ligne saine pour un doublon (défaut trouvé pendant le test).
4. **Cache** : le DataFrame contrôlé est mis en cache, car quatre écritures et plusieurs comptes le réutilisent. Sans cache, Spark relirait les CSV à chaque action.
5. **Enrichissement** : jointures `broadcast` avec les 6 référentiels. Ils font quelques dizaines de lignes, donc on envoie une copie à chaque executor au lieu de faire un shuffle des 900 000 lignes ([[variable-de-diffusion-et-jointure-broadcast]]).
6. **Contrôles de cohérence** : recalcul de `response_time_ms > sla_ms` comparé à `is_sla_breach`, comptage des événements antérieurs au `deployed_at` de leur déploiement, comptage des `ERROR` sans code. Ils vont dans le résumé comme avertissements, jamais en rejet, parce que 47,6% des lignes précèdent leur déploiement, ce qui est une particularité du jeu de données et pas une ligne invalide.
7. **Indicateurs** : par jour et par application (événements, erreurs, taux d'erreur, latence moyenne, percentile 95 par `percentile_approx`, dépassements SLA), puis par équipe avec le budget.
8. **Incidents** : par application et par heure, incident si au moins 5 réponses 5xx et un taux d'erreur d'au moins 20%. Choix chiffré, voir section 5.
9. **Écriture** : `repartition("event_date")` puis `partitionBy("event_date")` en Parquet, ce qui donne un fichier par jour. `partitionOverwriteMode=dynamic` permet de réécrire un jour sans toucher aux autres.
10. **Audit** : les rejets partent dans `audit/rejected_logs` avec leur raison et l'enregistrement d'origine en JSON. Le résumé (identifiant de run, comptes, avertissements, durée) s'ajoute à `audit/run_summary`.

## Partitionnement et performance

| Décision | Choix | Raison chiffrée |
|---|---|---|
| Partition de `processed` | `event_date` seul | les requêtes filtrent par date, 90 dossiers |
| Pas de `app_id` en partition | colonne simplement filtrable | 12 * 90 = 1 080 dossiers de 833 lignes en moyenne, soit des petits fichiers qui ralentissent HDFS et Hive ([[partitions-spark-et-partitionnement-physique]]) |
| Format | Parquet | 75 Mo contre 293,5 Mo de CSV, lecture par colonnes, filtres poussés dans les fichiers ([[format-colonne-parquet-et-orc]]) |
| Partitions de shuffle | 8 au lieu de 200 | 900 000 lignes en local, 200 partitions seraient presque vides |
| Mémoire | 1 executor de 512 Mo | le NodeManager n'a que 2 Go, l'ApplicationMaster en prend 896 Mo |

## Pourquoi ces seuils d'incident

Sur les 25 920 cellules (application, jour, heure) le taux d'erreur médian est de 7,5% et le 99e centile de 20,4%, avec 7 réponses 5xx au 99e centile. Un taux seul s'emballe sur les cellules de 16 événements (2 erreurs font déjà 12,5%). Un nombre seul ignore le volume. La règle combinée (au moins 5 réponses 5xx et au moins 20%) retient 309 cellules (1,19%), contre 322 pour le taux seul et 616 pour 7 réponses 5xx. Le seuil tombe donc sur les environ 1% de cellules les plus mauvaises.

## HDFS : charger le Data Lake

```bash
docker cp "raw/courses/Big Data Frameworks I/td08-datalake" tp-hadoop:/tmp/datalake
```

Copie le répertoire `datalake/` (294 Mo) de l'hôte vers le disque du conteneur.

```bash
hdfs dfs -mkdir -p /user/hadoop/dora/processed /user/hadoop/dora/audit
hdfs dfs -put /tmp/datalake/raw /tmp/datalake/reference /user/hadoop/dora/
hdfs dfs -ls /user/hadoop/dora
hdfs dfs -du -s -h /user/hadoop/dora/raw /user/hadoop/dora/reference
hdfs dfs -ls -R /user/hadoop/dora/raw | grep -c csv
```

Crée les zones `processed` et `audit`, dépose `raw` et `reference` tels que livrés, puis contrôle. Résultat : 293,5 Mo en `raw`, 6,1 Ko en `reference`, 90 fichiers CSV. Le chemin est `/user/hadoop/dora` et non `/user/hadoop/datalake` parce que ce dernier contenait déjà le résultat du TP 2.

## Spark : le pipeline

```bash
docker exec tp-hadoop mkdir -p /tmp/dora
docker cp partie-1-spark/dora_pipeline.py tp-hadoop:/tmp/dora/dora_pipeline.py
docker cp partie-3-hbase/hbase_export.py tp-hadoop:/tmp/dora/hbase_export.py
```

Copie les deux jobs dans le conteneur.

```bash
spark-submit --master yarn --deploy-mode client \
  --num-executors 1 --executor-memory 512m --driver-memory 768m \
  partie-1-spark/dora_pipeline.py [base_hdfs]
```

Lance le pipeline sur YARN. Le premier essai avec `--executor-memory 1g --num-executors 2` est resté bloqué à 10% : l'ApplicationMaster prend 896 Mo sur les 2048 Mo du NodeManager, et un executor de 1 Go avec son surcoût (1408 Mo) ne rentre plus. Avec 512 Mo, un seul executor tient (896 + 896 = 1792 Mo). Le job dure environ 205 s.

```bash
yarn application -list
yarn application -kill application_1794428181989_0001
yarn application -status application_1794428181989_0001
```

Diagnostic du blocage : liste les applications et leur progression, lit l'état, puis tue l'application bloquée.

Résultat du run sur 90 jours (ligne `RUN_SUMMARY`) : 900 000 lignes lues, 900 000 valides, 0 rejet, 0 écart sur `is_sla_breach`, 428 554 événements avant déploiement, 35 647 `ERROR` sans code, 309 incidents.

```bash
hdfs dfs -ls -R /user/hadoop/dora/processed/events | grep -c "parquet$"
hdfs dfs -du -s -h /user/hadoop/dora/processed/events
```

Compte les fichiers Parquet et leur taille. Résultat : 90 fichiers (un par jour) pour 75 Mo, contre 293 Mo de CSV.

## Jeu abîmé : tester les règles de rejet

```bash
python3 partie-1-spark/make_damaged.py /tmp/datalake/raw/application_logs/year=2025/month=12/day=01/application_logs.csv damaged.csv
H=/user/hadoop/dora_test
hdfs dfs -mkdir -p $H/raw/application_logs/year=2025/month=12/day=01
hdfs dfs -put damaged.csv $H/raw/application_logs/year=2025/month=12/day=01/application_logs.csv
hdfs dfs -cp /user/hadoop/dora/reference $H/reference
spark-submit --master yarn --deploy-mode client --num-executors 1 --executor-memory 512m --driver-memory 768m \
  partie-1-spark/dora_pipeline.py $H
```

Fabrique un jour de 49 lignes (40 saines, 9 avec chacune un défaut différent), le dépose dans une base HDFS séparée `dora_test` et lance le même pipeline dessus. Le premier essai a rejeté 10 lignes au lieu de 9 : une ligne cassée qui partage son `event_id` avec une ligne saine faisait passer la saine pour un doublon. Le rang de doublon se calcule maintenant uniquement parmi les lignes déjà valides. Résultat final : 9 rejets, un par règle (`event_id_manquant`, `event_ts_invalide`, `app_id_manquant`, `app_id_inconnu`, `severity_invalide`, `status_code_invalide`, `response_time_invalide`, `date_differente_du_chemin`, `event_id_en_double`).

## Profiler les données (hôte, avant tout traitement)

Script Python jetable (pandas) lancé sur `raw/courses/Big Data Frameworks I/td08-datalake` pour mesurer les 900 000 lignes avant d'écrire les règles de qualité.

```bash
python scan.py
```

Contrôles faits : 90 fichiers, 30 colonnes, aucun doublon de `event_id` ni de `request_id`, aucun champ obligatoire vide, `ERROR` identique aux codes 5xx, 25 920 cellules (application, jour, heure), taux d'erreur médian 7,5% et 99e centile 20,4%, 47,6% des événements avant le `deployed_at` du déploiement cité. Les mêmes valeurs sont ressorties de Spark ensuite.
