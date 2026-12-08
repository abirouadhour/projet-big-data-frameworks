# Projet 08 – Industrialisation du fil rouge DORA

Chaîne Big Data complète sur le jeu de données `datalake/` du cours
(Master 2 – Hadoop, Spark, Hive, HBase) :

- **HDFS** : Data Lake organisé en zones `raw`, `reference`, `processed`, `audit` ;
- **Spark** : lecture typée, contrôles qualité, enrichissement, indicateurs, détection d'incidents ;
- **Hive** : tables externes partitionnées sur les données brutes, les référentiels et les résultats ;
- **HBase** : accès rapides ciblés (incident, request_id, dernier statut, SLA récents) ;
- **Audit** : rejets, résumé d'exécution, traçabilité.

Sujet : <https://github.com/elomedah/big-data/tree/main/tp/08-dora-industrialisation>

## Groupe

| Membre | Rôle principal |
|---|---|
| _à compléter_ | |
| _à compléter_ | |
| _à compléter_ | |

## Organisation du dépôt

```text
.
├── README.md               # vue d'ensemble et exécution
├── docs/                   # architecture, schémas, partitionnement, qualité, HBase, limites, analyse
├── scripts/                # chargement HDFS, exécution complète, démo
├── spark/
│   ├── jobs/               # points d'entrée spark-submit
│   └── src/dora_pipeline/  # code réutilisable (schemas, io, quality, transforms, metrics)
├── hive/                   # DDL des tables externes, réparation des partitions, requêtes
├── hbase/                  # création des tables, chargement, exemples get/scan
├── results/                # sorties d'exécution, captures, exemples de requêtes
└── presentation/           # support et script de la démonstration (10 min)
```

## Exécution (Docker)

> Section complétée au fur et à mesure de l'avancement.

1. Démarrer l'environnement du TP 01 (`docker compose up -d` dans `tp/01-big-data-hadoop`) ;
2. Copier le répertoire `datalake/` fourni (non versionné) dans le conteneur, puis le charger dans `/user/hadoop/datalake` (détails et équivalent PowerShell : [docs/01_chargement_hdfs.md](docs/01_chargement_hdfs.md)) :
   ```bash
   bash scripts/00_copy_to_container.sh <chemin/vers/datalake>
   docker exec -it --user hadoop tp-hadoop bash /home/hadoop/projet08/scripts/01_load_hdfs.sh
   ```
3. Lancer le pipeline Spark (90 jours, environ 4 minutes ; détails : [docs/02_spark.md](docs/02_spark.md)) :
   ```bash
   docker exec -it --user hadoop tp-hadoop bash /home/hadoop/projet08/scripts/02_run_spark.sh --start-date 2025-12-01 --end-date 2026-02-28
   ```
   Preuve des rejets sur le jeu de test séparé (`tests/datalake_test_qualite/`, données volontairement fausses) :
   ```bash
   docker exec -it --user hadoop tp-hadoop bash /home/hadoop/projet08/scripts/03_load_test_qualite.sh
   docker exec -it --user hadoop -e BASE_PATH=/user/hadoop/datalake_test_qualite tp-hadoop bash /home/hadoop/projet08/scripts/02_run_spark.sh --process-date 2026-03-01
   ```
4. Créer la base Hive `dora_p08` (15 tables externes, partitions réparées et contrôlées, rejouable) puis lancer les requêtes d'analyse (détails : [docs/03_hive.md](docs/03_hive.md)) :
   ```bash
   docker exec -it --user hadoop tp-hadoop bash /home/hadoop/projet08/scripts/04_create_hive.sh
   docker exec -it --user hadoop tp-hadoop bash /home/hadoop/projet08/scripts/05_hive_queries.sh
   ```
   Résultats : `results/phase3/q*.txt`. Pour le jeu de test : `-e DB=dora_p08_test -e BASE_PATH=/user/hadoop/datalake_test_qualite` sur le premier script.
5. Charger les 3 tables HBase (7 derniers jours, export Spark puis ImportTsv, comptes contrôlés, rejouable, environ 2 min) puis lancer les 5 cas d'accès get/scan (détails : [docs/04_hbase.md](docs/04_hbase.md)) :
   ```bash
   docker exec -it --user hadoop tp-hadoop bash /home/hadoop/projet08/scripts/06_load_hbase.sh
   docker exec -it --user hadoop tp-hadoop bash /home/hadoop/projet08/scripts/07_hbase_access.sh
   ```
   Résultats : `results/phase4/`. Fenêtre différente : `-e HBASE_DAYS=3` sur le premier script.

Les données `datalake/` ne sont pas versionnées : elles sont fournies par l'enseignant.
