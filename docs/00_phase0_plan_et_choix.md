# Phase 0 – Vérifications, plan et choix de conception

Date : 7 décembre 2026. Statut : **validé par abir le 7 décembre 2026**, avec les précisions intégrées ci-dessous (partitionnement chiffré, filtres Hive par application/équipe, contrôle d'audit sur les vraies données, jeu de test hors `raw/`, HBase réduit à 3 tables).

## 1. Vérifications réalisées (traces : `results/phase0/`)

| Élément | Résultat |
|---|---|
| Conteneur `tp-hadoop` | démarré, *healthy* ; 16 cœurs, 11 Go RAM, ~930 Go disque |
| Versions | Hadoop 3.3.6, Spark 3.5.8 (Scala 2.12, Java 11), Hive 4.0.1 (moteur `mr`), HBase 2.5.15, Python 3.10 |
| Services (jps) | NameNode, DataNode, ResourceManager, NodeManager, JobHistory, Spark HistoryServer, Metastore + HiveServer2, HMaster, RegionServer, ZooKeeper |
| HDFS | safemode OFF, `/user/hadoop` existe et est vide |
| Hive | OK uniquement avec `jdbc:hive2://localhost:10000/default;auth=noSasl` (sans `auth=noSasl` : *connection reset*) |
| HBase | `status` : 1 master, 1 regionserver, 0 dead |
| Spark | `spark.master=yarn`, client, driver/executor 512 Mo, event log dans `hdfs:///spark-logs` |
| GitHub | lecture du dépôt de rendu OK via le connecteur ; `git` en ligne de commande n'a **pas** d'identifiants : les pushs passent par le connecteur GitHub |
| Commandes demandées | `hdfs dfs -ls /` (hbase, spark-logs, tmp, user), `yarn node -list` (1 nœud RUNNING), `spark-submit --version` 3.5.8, `hive --version` 4.0.1, `hbase version` 2.5.15 |
| Dossier `projet08/` | créé avec l'arborescence du dépôt GitHub (README, .gitignore, docs, scripts, spark/jobs, spark/src/dora_pipeline, hive, hbase, results, presentation) |
| `donnees-et-rendu.md` | relu : mes constats de profilage le confirment (aucune ligne invalide, deployed_at > event_ts, jours répétés par cycles de 10) |

## 2. Ce que contient vraiment le datalake

Constats produits par `scripts/phase0/profile_datalake.py` (Python standard, lecture directe des
CSV, avant toute conception), trace `results/phase0/profilage_datalake.txt`. Relancer dans le
conteneur : `python3 scripts/phase0/profile_datalake.py /home/hadoop/datalake`.

- 90 fichiers CSV (1er déc. 2025 → 28 fév. 2026), **10 000 lignes par jour, 900 000 au total**, 293 Mo, 30 colonnes, en-tête identique partout.
- 6 référentiels minuscules (< 4 Ko) : 12 applications, 6 équipes, 6 budgets (2026), 12 services, 12 SLA, 48 déploiements.
- **Qualité syntaxique parfaite** : 0 ligne mal formée, 0 vide sur les champs obligatoires, 0 doublon d'`event_id` ou de `request_id`, `event_date` = dossier de partition, `event_ts` cohérent avec `event_hour`.
- Cohérence référentielle parfaite : `team_id`, `service_name`/`endpoint`, `deployment_id`/`build_version` collent aux référentiels ; `is_sla_breach` vaut exactement `response_time_ms > sla_ms`.
- **Anomalies sémantiques** (à signaler, pas à rejeter) :
  - 428 554 événements (47,6 %) sont antérieurs à la date `deployed_at` de leur déploiement (tous les déploiements sont datés de janvier 2026, alors que les logs commencent en décembre 2025) ;
  - `error_code` incohérent avec `status_code` : des 4xx portent `HTTP_500`/`TIMEOUT`, et 35 647 réponses 5xx n'ont aucun `error_code` ;
  - 67 % des événements viennent d'une région différente de la `primary_region` de l'application (multi-région, information seulement).
- Données synthétiques : les journées sont des copies décalées d'un même gabarit (mêmes tailles de fichiers, mêmes heures, nouveaux UUID). Les indicateurs seront donc très réguliers : à dire honnêtement dans l'analyse.
- Profils : 80 % INFO/2xx, 12 % WARN/4xx, 8 % ERROR/5xx ; 29,7 % de dépassements SLA.

> Conséquence : sur ces données, les règles de rejet « dures » produiront 0 rejet. Pour **prouver** que le mécanisme fonctionne, on utilise un petit jeu de test séparé (voir §4.4), jamais dans `raw/`.

## 3. Plan par phase

| Phase | Contenu | Livrables |
|---|---|---|
| 1 – HDFS | `docker cp` de `datalake/` et `projet08/` vers `/home/hadoop/` ; `hdfs dfs -put` en conservant l'arborescence ; création de `processed/` et `audit/` ; protection de `raw/` (chmod + snapshot) ; contrôle des volumes | `scripts/01_load_hdfs.sh`, `results/phase1/` |
| 2 – Spark | package `dora_pipeline` (structure du TP 05), job paramétré par date ou plage ; qualité, enrichissement, indicateurs, incidents, DORA, audit JSON | `spark/`, `scripts/02_run_spark.sh`, `results/phase2/` |
| 3 – Hive | base `dora_p08`, tables externes raw/reference/processed/audit, MSCK REPAIR, requêtes et EXPLAIN | `hive/*.sql`, `results/phase3/` |
| 4 – HBase | 3 tables ciblées (fenêtre 7 jours), export Spark → ImportTsv, exemples get/scan | `hbase/`, `results/phase4/` |
| 5 – Docs | architecture, schémas, partitionnement, qualité, HBase, limites, analyse ; README de relance | `docs/`, `README.md` |
| 6 – Oral | présentation, script de démo 10 min à 3, fiche questions/réponses | `presentation/` |

Un commit lisible par phase, poussé seulement après ton accord.

## 4. Choix de conception (avec la phrase à dire à l'oral)

### 4.1 Chargement HDFS
- **`docker cp` plutôt qu'un volume** : on ne modifie pas le `docker-compose.yml` du cours, l'enseignant relance tel quel.
  *« On a gardé l'environnement du TP 01 intact : les données entrent par `docker cp` puis `hdfs dfs -put`, ce qui marche aussi sur le cluster avec une simple copie scp. »*
- **Arborescence conservée** `/user/hadoop/datalake/{raw,reference,processed,audit}`.
- **Protection de `raw/` à trois niveaux** :
  1. `chmod -R a-w` sur `raw/` et `reference/` (efficace sur le cluster ; dans Docker `dfs.permissions.enabled=false`, donc purement déclaratif, on le dit) ;
  2. un **snapshot HDFS** `raw` pris juste après le chargement (restauration possible depuis `raw/.snapshot/`, et HDFS refuse de supprimer un dossier qui a des snapshots) ;
  3. un garde-fou dans le code Spark : toute écriture dont le chemin est sous `raw/` lève une erreur.
  *« La zone raw est immuable : le code refuse d'y écrire, et même une erreur humaine se répare grâce au snapshot HDFS. »*
- Script **rejouable** : il saute ce qui est déjà chargé et compare le nombre de fichiers/octets local vs HDFS.

### 4.2 Spark – structure et lecture
- Package `dora_pipeline` zippé + `spark-submit --master yarn --py-files`, modules `schemas`, `io`, `quality`, `transforms`, `metrics`, `incidents`, `audit`, comme au TP 05.
- Paramètres : `--base-path`, `--process-date` **ou** `--start-date/--end-date` (mis en œuvre : ajout de `--hive-db` ; format de sortie fixé à Parquet, voir plus bas).
- **Schéma explicite (StructType)** pour les logs et les 6 référentiels, `mode=PERMISSIVE` + colonne `_corrupt_record` ; `event_ts` lu en chaîne puis converti avec `to_timestamp` pour détecter un format faux au lieu de le perdre.
  *« On n'utilise jamais inferSchema : c'est une lecture de plus, et un type deviné change d'un fichier à l'autre ; avec un StructType le contrat de données est écrit dans le code. »*
- On ne lit que les dossiers des dates demandées (liste de chemins + `basePath`) : **élagage de partitions dès la lecture**.

### 4.3 Spark – sorties et partitionnement
| Jeu (`processed/`) | Contenu | Partition |
|---|---|---|
| `events_enriched` | logs valides typés + app, équipe, service, SLA, déploiement, drapeaux de warning | `event_date` |
| `app_daily_metrics` | volume, taux d'erreur 4xx/5xx, p50/p95/p99 latence, taux de dépassement SLA, disponibilité vs objectif | `event_date` |
| `team_daily_metrics` | mêmes indicateurs par équipe + budget (run, cloud) et coût ramené à 1 000 événements | `event_date` |
| `incidents` | fenêtres de 15 min par application où le taux d'erreur 5xx ou de dépassement SLA dépasse un seuil ; `incident_id` déterministe | `event_date` |
| `dora_metrics` | fréquence de déploiement, taux d'échec des changements, MTTR par application | aucune (petite table) |

- **Partition par `event_date` seulement**, pas `event_date + app_id` comme au TP 05.

  | | `event_date` seul | `event_date` + `app_id` |
  |---|---|---|
  | Volume brut par partition | 10 000 lignes, ~3,4 Mo CSV | ~830 lignes, ~0,28 Mo CSV |
  | Taille estimée en Parquet Snappy (÷4 à ÷6, valeur réelle mesurée en phase 2) | ~0,6 à 0,9 Mo | ~50 à 70 Ko |
  | Nombre de dossiers / fichiers sur 90 jours | 90 | 1 080 |
  | Part d'un bloc HDFS de 128 Mo occupée | < 1 % | < 0,06 % |

  Chaque fichier, dossier et bloc coûte environ 150 octets de mémoire au NameNode et une tâche Spark/MapReduce à l'ouverture : multiplier par 12 les objets pour des fichiers de 50 Ko augmente le coût sans rien gagner. Même un fichier par jour reste petit : c'est le grain minimal acceptable, parce que le traitement et les requêtes travaillent jour par jour.
  *« Avec 10 000 lignes par jour, soit 3,4 Mo, découper aussi par application donnerait 1 080 fichiers de quelques dizaines de Ko : le problème des petits fichiers. On garde une partition par jour et on trie les données par application à l'intérieur. »*

- **Filtrer quand même par application ou équipe dans Hive** :
  - les données de chaque jour sont écrites triées par `app_id` (`sortWithinPartitions("app_id", "event_ts")`) : Parquet stocke le min/max de `app_id` par groupe de lignes, donc `WHERE event_date = '2026-01-15' AND app_id = 'payment-api'` élague d'abord le dossier (partition), puis les groupes de lignes (*predicate pushdown*, `hive.optimize.ppd`) ;
  - pour les équipes, la table agrégée `team_daily_metrics` (6 lignes par jour) répond directement, sans relire les événements ;
  - démonstration prévue : `EXPLAIN` + compteurs de lecture d'une requête date + application, comparés à la même requête sans filtre de date.
  *« La partition sert au filtre principal, la date ; le tri et les statistiques Parquet servent au filtre secondaire, l'application ; les agrégats servent l'équipe. »*
- **Parquet Snappy** (mis en œuvre : seul format, car les tables Hive sont déclarées `STORED AS PARQUET` ; une option ORC aurait cassé le modèle Hive).
  *« Format colonne compressé : Hive et Spark ne lisent que les colonnes demandées ; Parquet est le format natif de Spark. »*
- **Nombre de fichiers maîtrisé** : `repartition("event_date")` avant `partitionBy` → 1 fichier par jour ; `spark.sql.shuffle.partitions` réduit au lieu de 200 (mis en œuvre : 8, adapté à l'unique exécuteur Docker ; option `--shuffle-partitions`).
- **Rejouable** : `partitionOverwriteMode=dynamic` → relancer un jour ne réécrit que ce jour.
- **Jointures en broadcast** des référentiels (quelques Ko) : aucun shuffle des 900 000 lignes.

### 4.4 Qualité et rejets
- **Rejets (ligne écartée, stockée dans `audit/rejects/event_date=…`, avec la ligne brute et la raison)** : enregistrement corrompu, champ obligatoire vide (`event_id`, `event_ts`, `app_id`, `status_code`, `response_time_ms`), date illisible, `event_date` ≠ partition, `status_code` hors 100–599, mesures négatives, `app_id` inconnu du référentiel, doublon d'`event_id`.
- **Warnings (ligne conservée, colonne drapeau)** : événement antérieur au déploiement, `error_code` incohérent avec le statut, région ≠ région principale.
  *« On distingue ce qui rend une ligne inutilisable, qu'on rejette, de ce qui est suspect mais exploitable, qu'on garde avec un drapeau : on ne jette pas 47 % des données pour une date de déploiement douteuse. »*
- **Contrôle d'audit sur les vraies données** : pour chaque jour et chaque application, nombre d'événements dont `event_ts < deployed_at` (déploiement référencé postérieur à l'événement), écrit dans `audit/quality_daily` et dans le résumé JSON, avec une requête Hive dédiée. Attendu : 428 554 événements, 47,6 %.
  *« Sur les vraies données, aucune ligne n'est à rejeter, mais l'audit révèle une incohérence du référentiel des déploiements : près de la moitié des logs citent un déploiement daté après eux. »*
- **Preuve des rejets** : un jeu de test **séparé et nommé comme tel**, `projet08/tests/datalake_test_qualite/` (versionné, quelques Ko), chargé dans `/user/hadoop/datalake_test_qualite` (jamais sous `/user/hadoop/datalake`), avec un `LISEZMOI_JEU_DE_TEST.md` qui liste chaque ligne piégée et le rejet attendu. Le job est lancé dessus avec `--base-path /user/hadoop/datalake_test_qualite`.

### 4.5 Audit
- `audit/run_summary/<run_id>.json` : paramètres, application Spark, durée, lignes lues/valides/rejetées par règle, warnings, chemins et nombre de fichiers écrits.
- `audit/quality_daily` (Parquet) : compteurs par jour et par règle, interrogeable dans Hive.
  *« Chaque exécution laisse une trace qui explique ce qu'elle a lu, écarté et produit, sans relire les logs YARN. »*

### 4.6 Hive
- Base dédiée `dora_p08`, **uniquement des tables externes** : un `DROP TABLE` n'efface jamais les données HDFS.
- `raw_application_logs` : CSV texte, `skip.header.line.count=1`, colonnes typées, **partitionnée par `year/month/day` exactement comme les dossiers fournis** (preuve de la correspondance partitions Hive / dossiers HDFS) ; 6 tables `ref_*` ; tables Parquet sur `processed/` et `audit/`, **partitionnées par `event_date`** seulement.
- Scripts **rejouables** numérotés (`00_database.sql`, `01_raw.sql`, …) (mis en œuvre : `CREATE DATABASE IF NOT EXISTS`, puis `DROP TABLE IF EXISTS` + `CREATE EXTERNAL TABLE`, sans risque puisque les tables sont externes), puis `MSCK REPAIR TABLE … SYNC PARTITIONS` et `SHOW PARTITIONS` comparé à `hdfs dfs -ls`.
- Requêtes : volume par jour, top applications en erreur, dépassements SLA, indicateurs par équipe, et `EXPLAIN` d'une requête filtrée sur la partition vs non filtrée (comparaison des volumes lus).
  *« Les partitions Hive ne sont que des pointeurs vers les dossiers HDFS : MSCK REPAIR les découvre, et un filtre sur la colonne de partition évite de lire les autres dossiers. »*

### 4.7 HBase (accès rapides, pas de copie complète)

Namespace `dora_p08`, **une seule famille courte `d` par table** (une famille = un jeu de fichiers HFile ; plusieurs familles ne se justifient que pour des colonnes lues séparément, ce qui n'est pas le cas ici). Chargement : Spark exporte un CSV dont la première colonne est la RowKey dans `processed/hbase_export/<table>/`, puis `ImportTsv` (méthode du TP 07, job MapReduce visible dans YARN). **Aucune RowKey ne commence par la date** : toutes commencent par l'application ou par une partie dispersée de l'identifiant.

Les 5 cas d'accès du sujet sont couverts par **3 tables** : les tables « dernier statut », « événements d'une période » et « SLA récents » envisagées au départ lisent toutes les mêmes événements récents d'une application ; elles sont fusionnées en une seule table dont la RowKey met le plus récent en premier.

| Table | RowKey | Cas d'accès du sujet servis | Volume |
|---|---|---|---|
| `incidents` | `incident_id` = `<app_id>#<début de fenêtre yyyyMMddHHmm>` | recherche d'un incident par identifiant (`get`) ; incidents d'une application (`scan` préfixe) | tous les incidents (quelques centaines au plus) |
| `app_events` | `<app_id>#<horodatage inversé 99999999999999 − yyyyMMddHHmmss>#<event_id>` | **dernier statut connu** (`scan` préfixe `LIMIT => 1` : le plus récent sort en premier) ; **événements d'une appli sur une période courte** (`scan` STARTROW/STOPROW) ; **dépassements SLA récents** (même `scan` + filtre sur `d:sla_breach`) | 7 derniers jours ≈ 70 000 lignes sur 900 000 (7,8 %), colonnes clés seulement |
| `request_index` | `request_id` **inversé** (`req-20260228-00000042` → `24000000-82206202-qer`) | recherche d'une requête par `request_id` (`get`, la clé se calcule dans le shell HBase : `'req-…'.reverse`) | 7 derniers jours ≈ 70 000 pointeurs |

- **Lien vers HDFS/Hive dans chaque ligne** : colonnes `d:hdfs_path` (ex. `/user/hadoop/datalake/processed/events_enriched/event_date=2026-02-27`) et `d:hive_partition` (`dora_p08.events_enriched / event_date='2026-02-27'`).
- **Pourquoi ces RowKey** :
  - préfixe `app_id` : les écritures se répartissent sur 12 préfixes, et les tables sont pré-découpées (`SPLITS`) sur les noms d'application ; une clé commençant par la date enverrait toutes les écritures du jour sur la même région (*hotspotting*) ;
  - horodatage inversé : HBase trie les clés par ordre croissant, donc le plus récent sort en premier sans lire le reste ;
  - `request_id` inversé : la partie qui varie le plus (le compteur) passe devant, au lieu du préfixe `req-AAAAMMJJ` identique pour toute une journée.
- `request_index` ne peut pas être fusionnée : la recherche part du `request_id`, que l'on ne connaît pas avec l'application ; c'est un index secondaire minimal (pointeur + statut), pas une copie de l'événement.

*« Une table HBase se conçoit à partir des accès, pas des données : trois tables suffisent pour les cinq cas d'accès, chaque clé commence par ce que l'on cherche, et chaque ligne renvoie vers la partition HDFS/Hive qui contient l'historique complet. »*

**Limites et que faire au-delà de 7 jours** :
- au-delà de la fenêtre, la réponse vient de Hive (`events_enriched` filtré par `event_date` et `app_id`) : plus lent (job MapReduce, quelques dizaines de secondes) mais complet ; le lien stocké dans HBase indique où aller ;
- élargir la fenêtre se fait par un paramètre d'export (`--hbase-days`) : 10 000 lignes par jour, soit ~300 000 lignes pour 30 jours, encore raisonnable ; un TTL HBase de 7 jours sur `app_events` et `request_index` purge automatiquement l'ancien ;
- pas de requête sur une colonne qui n'est pas dans la clé (pas d'index secondaire natif) ; le filtre SLA lit toute la fenêtre de l'application ;
- les « SLA récents toutes applications » demandent 12 scans de préfixe (un par application) ;
- dans Docker, un seul RegionServer : le pré-découpage montre l'intention, la répartition réelle n'existe que sur un cluster.

## 5. Décisions validées (7 décembre 2026)
1. Partition `event_date` seule en `processed/`, `year/month/day` conservé pour la table Hive brute.
2. Rejets séparés des warnings ; contrôle d'audit `deployed_at > event_ts` sur les vraies données ; jeu de test qualité séparé et identifié comme tel.
3. HBase : 3 tables, fenêtre de 7 jours, `ImportTsv`, RowKey sans date en tête, lien HDFS/Hive dans chaque ligne.
4. GitHub : poussé avec le connecteur, accord d'abir demandé avant chaque push.
