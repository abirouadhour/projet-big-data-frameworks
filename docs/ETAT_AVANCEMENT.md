# État d'avancement – Projet 08 (mis à jour le 8 décembre 2026, soir)

## 1. Phases terminées

| Phase | Contenu | Commits (branche `main`) | Doc |
|---|---|---|---|
| 0 – Environnement et plan | vérification Docker, profilage des données, plan et choix validés | `8060743` | [00_phase0_plan_et_choix.md](00_phase0_plan_et_choix.md) |
| 1 – Chargement HDFS | `/user/hadoop/datalake/{raw,reference,processed,audit}`, contrôle MD5 + fsck, snapshot `raw/.snapshot/chargement_initial` | `ad003ca` | [01_chargement_hdfs.md](01_chargement_hdfs.md) |
| 2 – Pipeline Spark | 90 jours en 254 s, 1 fichier par partition, 466 incidents, jeu de test : 21 valides + 10 rejets | `c8a8cbd` | [02_spark.md](02_spark.md) |
| 3 – Hive | base `dora_p08`, 15 tables externes, 90 partitions Hive = 90 dossiers HDFS, 6 fichiers de requêtes (dont EXPLAIN) en 2 min 33 | `ee8c6fd` (scripts) + `fee0567` (doc et résultats) | [03_hive.md](03_hive.md) |
| 4 – HBase | namespace `dora_p08`, 3 tables (466 incidents, 70 000 événements sur 7 jours, index léger de 70 000 request_id), comptes HBase = TSV, 5 cas d'accès en 6 à 420 ms recoupés avec Hive | `94e496b` (code et traces) + commit suivant (doc) | [04_hbase.md](04_hbase.md) |

## 2. Reste à faire

| Phase | Contenu attendu |
|---|---|
| 5 – Documentation et analyse | architecture, schémas, partitionnement, qualité, HBase, limites, analyse des résultats (données synthétiques, cycles de 10 jours, disponibilité ~92 %) |
| 6 – Présentation et démo | support, script de démo de 10 min réparti entre 3 personnes, fiche de questions/réponses pour l'oral ; compléter le tableau « Groupe » du README |

## 3. Décisions validées par abir

- Partitionnement : `event_date` seul en processed et audit ; la table Hive brute garde `year/month/day`. Filtre par application ou équipe via le tri Parquet par `app_id` (démontré dans Q6).
- Qualité : rejets (ligne inutilisable, dans `audit/rejects`) séparés des warnings (ligne gardée, colonnes `warn_*`) ; jeu de test piégé hors de `raw/`, dans `/user/hadoop/datalake_test_qualite`, CSV régénéré et non versionné.
- Contrôle d'audit `deployed_at > event_ts` : 428 554 événements (47,6 %), même chiffre dans Spark et dans Hive.
- Seuils d'incidents paramétrables par arguments (`--incident-error-rate 0.20`, `--incident-sla-rate 0.50`, fenêtre 60 min, 20 événements minimum), calés juste au-dessus du 99e centile observé.
- Docker : YARN limité à 2 Go, donc 1 exécuteur Spark de 640 Mo ; sur le cluster, `NUM_EXECUTORS=4 EXECUTOR_CORES=2 EXECUTOR_MEMORY=2g` et `--shuffle-partitions 24`.
- Hive : tables toutes externes, scripts `DROP` + `CREATE` rejouables ; dans les requêtes, `HiveInputFormat` (sinon l'en-tête CSV est compté), mode local et `auto.convert.join=false` (spécifiques au conteneur).
- HBase : 7 jours, ImportTsv, 3 tables, aucune RowKey commençant par la date, lien HDFS/Hive par ligne, limites expliquées ; pas de TTL appliqué (données de février), fenêtre gérée par le script rejouable, commande `alter ... TTL => 604800` de production documentée ; `request_index` est un index léger (pointeur `app_events_key` + `event_date` + `hdfs_path`), sans copie de l'événement.
- Méthode : un commit lisible par phase, accord d'abir avant chaque push, point de 3 à 5 lignes en fin de phase. Ne jamais écrire dans `raw/`.

## 4. Vérifier l'environnement demain matin (PowerShell, puis conteneur)

```powershell
cd C:\Users\abiro\Downloads\big-data-main\tp\01-big-data-hadoop
docker compose ps                     # tp-hadoop doit être "running" ; sinon : docker compose up -d
docker exec -it --user hadoop tp-hadoop bash
```

Dans le conteneur :

```bash
jps                                                     # NameNode, DataNode, ResourceManager, NodeManager, RunJar (Hive), HMaster...
hdfs dfsadmin -safemode get                             # attendu : Safe mode is OFF
hdfs dfsadmin -report | head -20                        # 1 DataNode vivant, espace disponible
yarn node -list                                         # 1 nœud RUNNING
yarn application -list                                  # 0 application en cours
hdfs dfs -count /user/hadoop/datalake/raw               # attendu : 97  90  306867228
hdfs snapshotDiff /user/hadoop/datalake/raw chargement_initial .   # attendu : aucune différence
hdfs dfs -ls /user/hadoop/datalake/processed            # 5 dossiers produits par Spark (+ hbase_export)
/opt/hive/bin/beeline -u "jdbc:hive2://localhost:10000/default;auth=noSasl" -n hadoop \
  -e "SHOW TABLES IN dora_p08; SELECT COUNT(*) FROM dora_p08.incidents;"   # 15 tables ; 466
echo "status" | hbase shell -n                          # 1 active master, 1 server
echo "list_namespace_tables 'dora_p08'" | hbase shell -n   # 3 tables
```

Si HDFS est vide ou la base Hive absente après un redémarrage, tout se reconstruit depuis le
README : étapes 2 (chargement HDFS), 3 (Spark, ~4 min), 4 (Hive, ~1 min) et 5 (HBase, ~2 min).
En cas de panne : `docker compose logs`, puis `hdfs dfsadmin -report` avant toute correction.

## 5. Prochain pas exact

Phase 5 – Documentation et analyse : architecture avec schéma, schémas, partitionnement, qualité, audit, HBase, limites (Docker 2 Go / 1 exécuteur, données synthétiques, TTL non appliqué), analyse des indicateurs avec interprétation technique, README final (Docker de A à Z, puis cluster), en s'appuyant sur `results/phase2` à `phase4`.
