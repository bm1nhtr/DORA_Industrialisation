# Projet DORA

Chaîne Big Data de cold storage pour les logs applicatifs du contexte DORA : HDFS, Spark, Hive et HBase.

Le dépôt reprend le jeu `datalake/` du projet (90 jours, 900 000 événements sur Docker) et le transforme sans modifier la zone brute.

## Objectif

- déposer les logs et les référentiels dans un Data Lake HDFS ;
- contrôler, enrichir et agréger les données avec Spark ;
- exposer le brut, les référentiels et les résultats dans Hive ;
- servir quelques accès par clé dans HBase ;
- conserver les rejets et un résumé d'exécution.

