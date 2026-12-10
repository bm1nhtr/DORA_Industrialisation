# Projet DORA

Chaîne Big Data de cold storage pour les logs applicatifs du contexte DORA : HDFS, Spark, Hive et HBase.

Le jeu compte 90 jours et 900 000 événements sur Docker. La zone brute reste telle que livrée. Spark calcule à côté.

## Objectif

- déposer les logs et les référentiels dans un Data Lake HDFS ;
- contrôler, enrichir et agréger les données avec Spark ;
- exposer le brut, les référentiels et les résultats dans Hive ;
- servir quelques accès par clé dans HBase ;
- conserver les rejets et un résumé d'exécution.

## Architecture

```text
datalake/ (raw, reference)
        |
        v
HDFS /user/hadoop/dora  ->  Spark  ->  processed/ (Parquet) et audit/

Hive   tables externes sur raw, reference, processed et audit
HBase  chargé depuis processed/ (events, daily_app_metrics, incident_candidates)
```

Hive et HBase lisent les sorties de Spark et ne dépendent pas l'un de l'autre. La zone `raw` n'est jamais modifiée.

## Données

Ce dépôt ne contient pas les fichiers sources. Les logs et les référentiels sont dans le dossier `datalake/` de cette référence : [tp/08-dora-industrialisation](https://github.com/elomedah/big-data/tree/main/tp/08-dora-industrialisation).

Ce dossier (`raw/` et `reference/`) est la valeur de `$datalake` dans le démarrage rapide.

## Arborescence

Chaque partie détaille ses propres fichiers. Ici, seulement ce qui sert à lancer la chaîne.

```text
.
├── README.md                          ce document
├── repartition-equipe.md              qui fait quelle partie
├── run_all.sh                         relance HDFS, Spark, Hive puis HBase
├── projet-dora-presentation-3x3.pdf   présentation du projet
├── partie-1-spark/
│   ├── README.md                      dépôt HDFS et job Spark
│   ├── dora_pipeline.py               qualité, enrichissement, indicateurs, audit
│   └── make_damaged.py                jeu de 50 lignes pour les rejets
├── partie-2-hive/
│   ├── README.md                      tables externes et requêtes
│   ├── 01_tables.hql                  13 tables
│   ├── 02_requetes.hql                requêtes de la chaîne
│   ├── 03_elagage.hql                 1 partition lue contre 90
│   ├── 04_analyse.hql                 chiffres de l'analyse
│   └── incidents_hasard.py            incidents observés contre le hasard
└── partie-3-hbase/
    ├── README.md                      recherches par clé
    ├── hbase_export.py                commandes put à partir de processed/
    ├── 01_create.hb                   crée les 4 tables
    └── 02_demo.hb                     les accès de la démonstration
```

## Démarrage rapide

Les fichiers ne sont pas dans ce dépôt. D'abord les enregistrer sur la machine :

```text
git clone https://github.com/elomedah/big-data.git
```

Le clone crée un dossier `big-data` à l'endroit où la commande a été lancée. Dedans, le dossier utile est `tp/08-dora-industrialisation/datalake` (`raw` et `reference`). Copier le chemin complet de ce dossier, puis le coller dans la première ligne du bloc : `$datalake` sous Windows, `datalake` sous Linux et macOS.

Ouvrir ensuite le terminal dans ce dépôt-ci. Docker doit déjà tourner.

Windows, PowerShell :

```powershell
$datalake = ""   # exemple : C:\Users\moi\big-data\tp\08-dora-industrialisation\datalake
docker start tp-hadoop
docker exec tp-hadoop bash -lc "until nc -z localhost 9000 && nc -z localhost 8088 && nc -z localhost 10000 && nc -z localhost 16010 && nc -z localhost 16030; do hdfs dfsadmin -safemode leave >/dev/null 2>&1; sleep 2; done; echo CHAIN_OPEN"
docker exec tp-hadoop bash -lc "rm -rf /tmp/dora /tmp/datalake && mkdir -p /tmp/dora"
docker cp "$datalake" tp-hadoop:/tmp/datalake
docker cp . tp-hadoop:/tmp/dora/
docker exec tp-hadoop bash -lc "cd /tmp/dora && bash run_all.sh"
```

Linux et macOS :

```bash
datalake=""   # exemple : /home/moi/big-data/tp/08-dora-industrialisation/datalake
docker start tp-hadoop
docker exec tp-hadoop bash -lc 'until nc -z localhost 9000 && nc -z localhost 8088 && nc -z localhost 10000 && nc -z localhost 16010 && nc -z localhost 16030; do hdfs dfsadmin -safemode leave >/dev/null 2>&1; sleep 2; done; echo CHAIN_OPEN'
docker exec tp-hadoop bash -lc 'rm -rf /tmp/dora /tmp/datalake && mkdir -p /tmp/dora'
docker cp "$datalake" tp-hadoop:/tmp/datalake
docker cp . tp-hadoop:/tmp/dora/
docker exec tp-hadoop bash -lc 'cd /tmp/dora && bash run_all.sh'
```

`CHAIN_OPEN` : HDFS, YARN, Hive et HBase répondent. La fin du script affiche `RUN_SUMMARY`, `90` et `90`, `PUTS 106013`, puis 309, 12, 20 803 et 20 803. Pour une seule partie, suivre son README.

## Chemin HDFS

Le sujet demande `/user/<identifiant>/datalake`. Sur ce Docker, `<identifiant>` est `hadoop`. La chaîne écrit sous `/user/hadoop/dora`. La raison du dernier dossier est dans le README de la partie 1.
