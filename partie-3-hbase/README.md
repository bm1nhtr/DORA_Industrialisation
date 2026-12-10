# Partie 3 : HBase et relance de la chaîne

HBase répond aux recherches ciblées par clé, celles pour lesquelles Hive lancerait un job sur des partitions entières. Cette partie lit les sorties de la partie 1 dans `processed/`, jamais la zone `raw/`, et ne contient pas de copie complète des données : 42 000 lignes environ dans HBase, contre 900 000 événements dans HDFS.

Elle fournit aussi `run_all.sh`, à la racine du dépôt, qui relance toute la chaîne.

## Fichiers

| Fichier | Rôle |
|---|---|
| `hbase_export.py` | job Spark qui lit `processed/` et écrit une commande `put` par cellule dans `processed/hbase_puts/` |
| `01_create.hb` | crée les 4 tables, relançable (suppression puis recréation) |
| `02_demo.hb` | les 4 accès rapides de la démonstration |
| `resultats/hbase-demo.txt` | sortie de `02_demo.hb` |
| `resultats/run_all.log` | sortie d'une relance complète de la chaîne |
| `../run_all.sh` | relance HDFS, Spark, Hive puis HBase |

## Cas d'accès retenus

| Question | Table | Accès |
|---|---|---|
| Retrouver un incident par son identifiant | `incidents` | `get` sur la RowKey exacte |
| Dernier statut connu d'une application, et son évolution sur 3 jours | `app_status` | `get`, puis `get` avec `VERSIONS => 3` |
| Derniers événements en erreur ou hors SLA d'une application | `recent_events` | `scan` borné par `STARTROW` et `STOPROW` |
| Retrouver une requête par `request_id` | `request_index` | `get`, puis `get` sur la ligne pointée dans `recent_events` |

## Modèle HBase

| Table | RowKey | Familles : colonnes | Lignes | Source |
|---|---|---|---|---|
| `incidents` | `incident#<date>#<incident_id>` | `identity` : app_id, team_id, hour · `state` : errors, error_rate · `links` : hdfs | 309 | `processed/incident_candidates` |
| `app_status` | `<app_id>` | `state` (5 versions) : error_rate, p95_response_ms, sla_breaches · `audit` : source_day | 12 | `processed/daily_app_metrics`, 3 derniers jours |
| `recent_events` | `<app_id>#<9999999999999 - heure en ms, sur 13 chiffres>#<event_id>` | `event` : severity, status_code, response_time_ms · `links` : day | 20 803 | `processed/events`, 7 derniers jours |
| `request_index` | `<request_id>` | `links` : recent_rowkey | 20 803 | mêmes lignes que `recent_events` |

## Choix de conception

- **La RowKey commence par ce que l'utilisateur connaît.** HBase ne trouve vite une ligne que par sa RowKey ou par le début de celle-ci. `recent_events` commence par `app_id`, donc un scan lit uniquement les lignes d'une application.
- **Temps inversé.** HBase range les RowKeys par ordre croissant. Avec `9999999999999 - heure en millisecondes`, l'événement le plus récent a le plus petit nombre et sort en premier : `LIMIT => 3` donne les 3 derniers. Le nombre est complété à 13 chiffres pour que l'ordre alphabétique suive l'ordre numérique.
- **Versions dans `app_status`.** Les 3 derniers jours écrivent dans la même cellule, chacun avec une version horodatée à 23:59:59 du jour. La famille `state` garde 5 versions : un `get` simple renvoie le dernier jour, `VERSIONS => 3` renvoie les trois.
- **Table d'index pour `request_id`.** Le `request_id` n'est pas au début de la RowKey de `recent_events`. `request_index` associe chaque `request_id` à la RowKey de `recent_events` : deux lectures par clé au lieu d'un parcours complet.
- **Pas de copie complète.** `recent_events` ne garde que les erreurs (code 500 ou plus) et les dépassements SLA des 7 derniers jours, soit 20 803 lignes sur 70 000 événements. Une réponse peut avoir le code 200 et dépasser son SLA (277 ms pour un SLA de 250 ms sur `payment-api`). La colonne `incidents:links:hdfs` pointe vers la partition HDFS qui contient le détail.
- **Pas de salage.** Les 12 préfixes d'application répartissent les écritures : de 1 662 à 1 805 lignes par application dans `recent_events`.
- **Familles sobres.** Trois familles au plus par table, et des versions seulement sur `app_status:state`, là où elles servent.

Les fenêtres de 3 et 7 jours partent du dernier jour présent dans les données (2026-02-28), pas de la date d'exécution.

## Chargement

1. `hbase_export.py` lit `processed/` et écrit 106 013 commandes `put` : 309 × 6 pour `incidents`, 12 × 3 × 4 pour `app_status`, 20 803 × 4 pour `recent_events`, 20 803 pour `request_index`.
2. `01_create.hb` recrée les 4 tables.
3. `hbase shell -n` exécute les commandes. Durée mesurée : 89 s.

## Résultats

Comptes après chargement : 309 lignes dans `incidents`, 12 dans `app_status`, 20 803 dans `recent_events` et 20 803 dans `request_index`.

| Accès de `02_demo.hb` | Résultat | Durée |
|---|---|---|
| `get` d'un incident | risk-engine, 01/12/2025 à 7 h : 6 erreurs, taux 0,2, lien HDFS | 0,35 s |
| `get` du statut de `payment-api` | taux d'erreur 0,081, p95 822 ms, 246 dépassements SLA le 28/02 | 0,010 s |
| 3 versions du taux d'erreur | 0,0764 (26/02), 0,0716 (27/02), 0,081 (28/02) | 0,006 s |
| `scan` des 3 derniers événements de `payment-api` | 3 lignes, la plus récente en premier | 0,025 s |
| `get` d'un `request_id`, puis de la ligne pointée | une ligne de `risk-engine` du 22/02 | 0,008 s et 0,005 s |

Pour comparaison, la requête Hive la plus ciblée du projet (un seul jour) prend 18,2 s.

## Relancer la chaîne : `run_all.sh`

```bash
bash run_all.sh [base_hdfs]
```

Le script s'arrête à la première erreur et enchaîne :

1. HDFS : crée `processed/` et `audit/`, et ne charge `raw/` et `reference/` que s'ils sont absents, donc la zone brute n'est jamais réécrite ;
2. Spark : `partie-1-spark/dora_pipeline.py`, puis affichage du résumé d'exécution ;
3. Hive : `partie-2-hive/01_tables.hql` avec le chemin de base, puis comparaison du nombre de partitions Hive et de dossiers HDFS (90 et 90) ;
4. HBase : export, création des tables, chargement, puis comptage des 4 tables.

Base par défaut : `/user/hadoop/dora`. Sur le cluster, passer le chemin du compte en argument et retirer `--num-executors 1 --executor-memory 512m`, réglés pour les 2 Go de YARN du conteneur.

## Limites

- HBase ne couvre que les 7 derniers jours d'erreurs et de dépassements SLA : un événement normal ou plus ancien se cherche dans Hive.
- `request_index` doit être rechargé avec `recent_events`. Si deux événements partageaient un `request_id`, seul le dernier serait gardé (aucun doublon dans ces données).
- Le chargement passe par `hbase shell`, une commande à la fois. Sur un gros volume, un chargement en masse (`ImportTsv` ou fichiers HFile) serait plus rapide.
- Les tables sont créées sans découpage préalable et commencent avec une seule région. Sur un cluster, un découpage par préfixe d'application (`SPLITS`) répartirait les écritures dès le départ.
- Les clés de `02_demo.hb` sont celles du jeu Docker. Sur un autre jeu, il faut d'abord lire une clé existante, par exemple avec `scan` et `LIMIT => 1`.
- Chaque relance recrée les tables : l'historique des versions de `app_status` se limite aux 3 jours chargés.
