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

Le sujet demande `/user/<identifiant>/datalake`. Sur ce Docker, `<identifiant>` est `hadoop`, donc `/user/hadoop` est le préfixe attendu. Le pipeline utilise `dora` à la place de `datalake` : les données sont sous `/user/hadoop/dora`.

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
