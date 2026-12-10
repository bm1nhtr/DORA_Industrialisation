# Analyse : indicateurs observés et interprétation technique

Période du 2025-12-01 au 2026-02-28, 900 000 événements, 12 applications, 6 équipes. Les chiffres viennent de Hive, sur les tables écrites par Spark, avec [`02_requetes.hql`](02_requetes.hql) et [`04_analyse.hql`](04_analyse.hql). La comparaison avec le hasard vient de [`incidents_hasard.py`](incidents_hasard.py), lancé sur les CSV d'origine. Les sorties sont dans [`resultats/`](resultats/). Le jeu de données est synthétique, les conclusions valent pour lui seul.

## Erreurs

| Mesure | Valeur |
|---|---|
| Réponses 5xx | 71 619, soit 7,96% |
| Application au taux le plus haut | `payment-api`, 8,35% |
| Application au taux le plus bas | `mobile-backend`, 7,70% |
| Taux par mois (décembre, janvier, février) | 7,98%, 7,93%, 7,96% |
| `ERROR` sans `error_code` | 35 647, soit 49,8% des erreurs |
| `TIMEOUT`, `DEPENDENCY_DOWN`, `HTTP_500`, `VALIDATION_ERROR` | 9 013, 9 003, 8 983, 8 973 |

Les applications sont très proches les unes des autres, avec 0,65 point entre la première et la dernière, et le taux ne bouge presque pas d'un mois à l'autre. `payment-api` arrive en tête et le référentiel des applications la classe comme critique, elle serait donc la première à examiner.

La moitié des erreurs n'a pas de code. Sur ces lignes on sait qu'une requête a échoué sans savoir pourquoi. Avant de chercher une cause, il faudrait corriger la journalisation côté applications.

## Dépassements de SLA

267 149 événements dépassent leur SLA, soit 29,7%. Le recalcul `response_time_ms > sla_ms` donne le même résultat que la colonne `is_sla_breach` sur toutes les lignes.

| Application | SLA | Temps médian | 95e centile | Dépassements |
|---|---|---|---|---|
| `auth-service` | 250 ms | 197 ms | 805 ms | 29,46% |
| `billing-worker` | 500 ms | 394 ms | 1 630 ms | 29,66% |
| `identity-portal` | 900 ms | 704 ms | 2 850 ms | 29,45% |
| `crm-sync` | 1 500 ms | 1 179 ms | 4 803 ms | 29,59% |
| `mobile-backend` | 500 ms | 397 ms | 1 582 ms | 30,05% |

Toutes les applications dépassent leur SLA entre 29,1% et 30,05% du temps, avec des contrats allant de 250 à 1 500 ms. Dans les cinq lignes ci-dessus, le temps médian vaut environ 0,79 fois le SLA. Notre lecture est que le générateur du jeu de données a réglé les temps de réponse sur le contrat de chaque application. Le taux de dépassement ne permet donc pas de les départager ici. Sur des données réelles, un tel taux serait une alerte générale.

## Équipes et budgets

| Équipe | Taux d'erreur | Dépassements SLA | Budget de run |
|---|---|---|---|
| Payments | 8,20% | 29,67% | 420 000 |
| Support | 8,03% | 29,74% | 180 000 |
| Risk | 8,02% | 29,81% | 520 000 |
| Data Platform | 7,91% | 29,86% | 610 000 |
| Mobile | 7,83% | 29,57% | 300 000 |
| Identity | 7,76% | 29,45% | 360 000 |

Aucun lien ne ressort entre budget et qualité : Support a le plus petit budget et Data Platform le plus grand, avec 0,12 point d'écart sur le taux d'erreur. Six équipes ne suffisent pas pour conclure davantage.

## Incidents

309 heures sur 25 920 (application, jour, heure) remplissent la règle, soit 1,19%.

| Mesure | Valeur |
|---|---|
| Par mois (décembre, janvier, février) | 109, 108, 92 |
| Jours avec au moins un incident | 86 sur 90 |
| Jours les plus chargés, 8 incidents chacun | 2025-12-07, 2026-01-07, 2026-01-17, 2026-02-07 |
| Applications les plus touchées | `metrics-api` 43, `fraud-detector` 37, `risk-engine` 35 |
| Application la moins touchée | `auth-service` 7 |
| Heure la plus touchée | 17 h, 34 incidents |
| Heure sans incident | 9 h |

`metrics-api` a le plus d'incidents alors que son taux d'erreur moyen (7,78%) est sous la moyenne générale. Ses erreurs se concentrent davantage sur certaines heures. Une moyenne sur 90 jours cache ce comportement, ce qui justifie la détection heure par heure.

Le contraste entre 17 h (34 incidents) et 9 h (aucun) est net, alors que le taux d'erreur global de ces deux heures reste proche de la moyenne (8,23% à 17 h, 7,88% à 9 h). Nous n'avons pas d'explication. La comparaison ci-dessous montre que cet écart est loin de ce que donnerait le hasard.

### Comparaison avec le hasard

Nous avons calculé le nombre d'incidents attendu si chaque requête échouait indépendamment des autres, au taux moyen de son application (loi binomiale sur chacune des 25 920 heures). Ce modèle donne environ 360 incidents, et nous en observons 309. Le total n'est donc pas supérieur à ce que produirait le hasard. La règle désigne des heures à examiner, elle ne prouve pas une panne.

La répartition s'écarte en revanche du modèle :

| Cas | Observés | Attendus par hasard |
|---|---|---|
| `metrics-api` | 43 | 26,4 |
| `fraud-detector` | 37 | 30,7 |
| `auth-service` | 7 | 29,8 |
| 17 h | 34 | 15,5 |
| 9 h | 0 | 14,9 |

## Interprétation technique

| Observation | Ce qu'elle dit de la chaîne |
|---|---|
| Parquet : 75 Mo contre 293,5 Mo de CSV | le format en colonnes divise la place par 3,9 |
| Filtre sur la date : 18,2 s contre 218,0 s avec YARN, 1,3 s contre 3,5 s en mode local | le partitionnement par `event_date` évite de lire 89 partitions sur 90 |
| Une agrégation Hive prend environ 4 minutes avec YARN, quelques secondes en mode local | sur un seul conteneur, l'organisation par YARN coûte plus que le calcul. Les accès immédiats passent par HBase |
| 47,6% des événements précèdent leur déploiement | la colonne `deployment_id` ne permet pas d'attribuer une erreur à une version |
| 0 rejet sur 90 jours | les données fournies sont propres, les règles sont vérifiées sur le jeu abîmé |

## Que ferait-on ensuite

1. Rendre `error_code` obligatoire pour les réponses `ERROR`
2. Examiner les heures d'incident de `metrics-api` et celles de 17 h à partir de `incident_candidates`
3. Vérifier avec la source des données la cohérence entre `deployment_id` et la date des événements
