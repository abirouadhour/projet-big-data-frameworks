# État d'avancement – Projet 08 (mis à jour le 8 décembre 2026, soir)

## 1. Phases terminées

| Phase | Contenu | Commits (branche `main`) | Doc |
|---|---|---|---|
| 0 – Environnement et plan | vérification Docker, profilage des données, plan et choix validés | `4e0f7c6` | [00_phase0_plan_et_choix.md](00_phase0_plan_et_choix.md) |
| 1 – Chargement HDFS | `/user/hadoop/datalake/{raw,reference,processed,audit}`, contrôle MD5 + fsck, snapshot `raw/.snapshot/chargement_initial` | `51414b1` | [01_chargement_hdfs.md](01_chargement_hdfs.md) |
| 2 – Pipeline Spark | 90 jours en 254 s, 1 fichier par partition, 466 incidents, jeu de test : 21 valides + 10 rejets | `c7ccd0e` | [02_spark.md](02_spark.md) |
| 3 – Hive | base `dora_p08`, 15 tables externes, 90 partitions Hive = 90 dossiers HDFS, 6 fichiers de requêtes (dont EXPLAIN) en 2 min 33 | `fdbcc19` (scripts) + `4a0fbc2` (doc et résultats) | [03_hive.md](03_hive.md) |
| 4 – HBase | namespace `dora_p08`, 3 tables (466 incidents, 70 000 événements sur 7 jours, index léger de 70 000 request_id), comptes HBase = TSV, 5 cas d'accès en 6 à 420 ms recoupés avec Hive | `901e440` (code et traces) + `96a94f9` (doc) | [04_hbase.md](04_hbase.md) |
| 5 – Documentation et analyse | architecture avec schéma, schémas, partitionnement, qualité, audit, HBase, limites ; analyse des indicateurs (job Spark reproductible) ; README de relance Docker A à Z et cluster ; chaîne complète `scripts/run_all.sh` testée | `7092ba2`, `9763529`, `2e11548`, `b2401d4` | [05_architecture.md](05_architecture.md), [06_analyse.md](06_analyse.md) |
| Revue avant phase 6 | matrice de conformité au sujet ([CONFORMITE.md](CONFORMITE.md)) ; 5 améliorations validées par abir : contrôles bloquants, rejeu exact d'un jour (purge des partitions + `SYNC PARTITIONS`), projet paramétrable pour le cluster (`DB`, `HBASE_NS`, dates et clés lues dans les données, section README), traces régénérées par une seule exécution de `run_all.sh` (739 s, code retour 0), code de profilage réécrit ; justification des petits fichiers (S13) | `3799546` (Spark), `cd82f56` (scripts), `5e97b47` (Hive et HBase) + les commits « Revue avant phase 6 (4/4) » (docs `c8d3e56`, `2ef054c`, `b0c805c`, `52294f4` ; traces `023e3c2`, `a8dea62`, `97646e4`, `7898ff8`) | [CONFORMITE.md](CONFORMITE.md) |

## 2. Reste à faire

| Phase | Contenu attendu |
|---|---|
| 6 – Présentation et démo | support, script de démo de 10 min réparti entre 3 personnes, fiche de questions/réponses pour l'oral ; compléter le tableau « Groupe » du README |

## 3. Décisions validées par abir

- Partitionnement : `event_date` seul en processed et audit ; la table Hive brute garde `year/month/day`. Filtre par application ou équipe via le tri Parquet par `app_id` (démontré dans Q6).
- Qualité : rejets (ligne inutilisable, dans `audit/rejects`) séparés des warnings (ligne gardée, colonnes `warn_*`) ; jeu de test piégé hors de `raw/`, dans `/user/hadoop/datalake_test_qualite`, CSV régénéré et non versionné.
- Contrôle d'audit `deployed_at > event_ts` : 428 554 événements (47,6 %), même chiffre dans Spark et dans Hive.
- Seuils d'incidents paramétrables par arguments (`--incident-error-rate 0.20`, `--incident-sla-rate 0.50`, fenêtre 60 min, 20 événements minimum), calés juste au-dessus du 99e centile observé.
- Docker : YARN limité à 2 Go, donc 1 exécuteur Spark de 640 Mo ; sur le cluster, `NUM_EXECUTORS=4 EXECUTOR_CORES=2 EXECUTOR_MEMORY=2g` et `--shuffle-partitions 24` (variables lues par tous les scripts Spark, y compris l'export HBase et l'analyse).
- Hive : tables toutes externes, scripts `DROP` + `CREATE` rejouables ; dans les requêtes, `HiveInputFormat` (sinon l'en-tête CSV est compté), mode local et `auto.convert.join=false` (spécifiques au conteneur).
- HBase : 7 jours, ImportTsv, 3 tables, aucune RowKey commençant par la date, lien HDFS/Hive par ligne, limites expliquées ; pas de TTL appliqué (données de février), fenêtre gérée par le script rejouable, commande `alter ... TTL => 604800` de production documentée ; `request_index` est un index léger (pointeur `app_events_key` + `event_date` + `hdfs_path`), sans copie de l'événement.
- Analyse : on dit honnêtement que les données sont synthétiques (31 journées distinctes sur 90, colonnes indépendantes, taux d'échec des changements égal au hasard : 35 %).
- Méthode : un commit lisible par phase, accord d'abir avant chaque push, point de 3 à 5 lignes en fin de phase. Ne jamais écrire dans `raw/`.

## 4. Vérifier l'environnement (PowerShell, puis conteneur)

```powershell
cd C:\Users\abiro\Downloads\big-data-main\tp\01-big-data-hadoop
docker compose ps                     # tp-hadoop doit être "running" ; sinon : docker compose up -d
docker exec -it --user hadoop tp-hadoop bash
```

Dans le conteneur :

```bash
jps                                                     # NameNode, DataNode, ResourceManager, NodeManager, RunJar (Hive), HMaster...
hdfs dfsadmin -safemode get                             # attendu : Safe mode is OFF
yarn application -list                                  # 0 application en cours
hdfs dfs -count /user/hadoop/datalake/raw               # attendu : 97  90  306867228
hdfs snapshotDiff /user/hadoop/datalake/raw chargement_initial .   # attendu : aucune différence
/opt/hive/bin/beeline -u "jdbc:hive2://localhost:10000/default;auth=noSasl" -n hadoop \
  -e "SHOW TABLES IN dora_p08; SELECT COUNT(*) FROM dora_p08.incidents;"   # 15 tables ; 466
echo "list_namespace_tables 'dora_p08'" | hbase shell -n   # 3 tables
```

Si quelque chose manque après un redémarrage : `bash /home/hadoop/projet08/scripts/run_all.sh`
reconstruit tout (environ 12 min, voir le README). En cas de panne : `docker compose logs`, puis
`hdfs dfsadmin -report` avant toute correction.

## 5. Prochain pas exact

Revue terminée et poussée le 8 décembre au soir ; aucun job Spark, Hive, MapReduce ou HBase
ne tournait à la clôture (YARN : 0 application, `mapred job -list` : 0). Voir le tableau
ci-dessus et `docs/CONFORMITE.md` : tout est OK sauf la
présentation et la démonstration. Traces du cluster de l'université à ajouter dans
`results/cluster/` dès qu'abir aura l'accès SSH (procédure : README, « Exécution sur le cluster »).

**Prochaine étape : phase 6 – Présentation et démo** : support synthétique (architecture, choix, chiffres clés, limites),
script de démonstration live de 10 minutes réparti entre 3 personnes (HDFS et Spark ; Hive ;
HBase et analyse), fiche de questions/réponses pour l'oral reprenant les phrases d'oral des docs
00 à 06. Prévoir de lancer `run_all.sh` avant la démo, pour ne montrer en direct que des étapes
courtes (requêtes Hive, accès HBase, résumé JSON).
