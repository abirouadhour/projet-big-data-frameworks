# Architecture et choix techniques – vue d'ensemble

Ce document rassemble en un seul endroit l'architecture, les schémas, le partitionnement, la
qualité, l'audit, le modèle HBase et les limites. Le détail de chaque phase est dans
[01_chargement_hdfs.md](01_chargement_hdfs.md), [02_spark.md](02_spark.md),
[03_hive.md](03_hive.md) et [04_hbase.md](04_hbase.md). L'analyse des indicateurs est dans
[06_analyse.md](06_analyse.md).

## 1. Schéma d'ensemble

```mermaid
flowchart LR
    subgraph SRC["datalake/ fourni (hôte)"]
        L["raw/application_logs<br/>90 CSV, 900 000 lignes"]
        R["reference/<br/>6 référentiels CSV"]
    end

    subgraph HDFS["HDFS /user/hadoop/datalake"]
        RAW["raw/<br/>lecture seule + snapshot"]
        REF["reference/<br/>lecture seule"]
        PROC["processed/<br/>Parquet, event_date"]
        AUD["audit/<br/>rejets, contrôles, résumés JSON"]
    end

    SPARK["Spark sur YARN<br/>dora_pipeline_job.py"]
    HIVE["Hive : base dora_p08<br/>15 tables externes"]
    EXP["Spark<br/>hbase_export_job.py"]
    HB["HBase : namespace dora_p08<br/>incidents, app_events, request_index"]

    L -- "docker cp + hdfs dfs -put<br/>(01_load_hdfs.sh)" --> RAW
    R --> REF
    RAW -- "lecture des seules partitions demandées" --> SPARK
    REF -- "jointures broadcast" --> SPARK
    SPARK -- "events_enriched, métriques,<br/>incidents, DORA" --> PROC
    SPARK -- "rejets, quality_daily,<br/>run_summary" --> AUD
    RAW -. "tables externes" .-> HIVE
    REF -. "tables externes" .-> HIVE
    PROC -. "tables externes" .-> HIVE
    AUD -. "tables externes" .-> HIVE
    PROC -- "7 derniers jours" --> EXP
    EXP -- "TSV + ImportTsv" --> HB
    HB -. "hdfs_path / hive_partition<br/>dans chaque ligne" .-> PROC
```

Version texte, pour un support sans rendu Mermaid :

```text
 datalake/ fourni ──docker cp──> conteneur ──hdfs dfs -put──> HDFS /user/hadoop/datalake
                                                               ├── raw/        (lecture seule, snapshot)
                                                               ├── reference/  (lecture seule)
                                                               │
          Spark sur YARN (dora_pipeline_job.py) <── lit ───────┘
              │  écrit
              ├──> processed/  events_enriched, app_daily_metrics, team_daily_metrics, incidents, dora_metrics
              └──> audit/      rejects, quality_daily, run_summary/<run_id>.json
                                  │
   Hive dora_p08 : 15 tables EXTERNES sur raw, reference, processed, audit  (analyse, historique complet)
                                  │
   Spark (hbase_export_job.py) : 7 derniers jours ──TSV──> ImportTsv ──> HBase dora_p08 (accès à la clé)
                                                     chaque ligne HBase ──> hdfs_path / hive_partition
```

*Oral : « Les données brutes entrent une fois dans HDFS et n'en bougent plus. Spark les lit,
les contrôle et les enrichit, puis écrit dans processed et audit. Hive pose des tables sur tous
ces dossiers pour l'analyse, et HBase ne reçoit que les 7 derniers jours, pour les accès rapides
à la clé. »*

## 2. Qui fait quoi

| Étape | Outil | Script | Lit | Écrit | Durée (Docker) |
|---|---|---|---|---|---:|
| Copie dans le conteneur | `docker cp` | `scripts/00_copy_to_container.sh` (hôte) | `datalake/` fourni | `/home/hadoop/datalake` | < 1 min |
| Chargement HDFS | `hdfs dfs` | `scripts/01_load_hdfs.sh` | copie locale | `raw/`, `reference/` (une seule fois), snapshot | ~1 min |
| Pipeline | Spark 3.5 sur YARN | `scripts/02_run_spark.sh` → `spark/jobs/dora_pipeline_job.py` | `raw/`, `reference/` | `processed/`, `audit/` | 254 s (phase 2), 217 s dans `run_all.sh` |
| Base Hive | Hive 4 (beeline) | `scripts/04_create_hive.sh` → `hive/00..05_*.sql` | dossiers HDFS | métastore uniquement | ~1 min |
| Requêtes d'analyse | Hive 4 (beeline) | `scripts/05_hive_queries.sh` → `hive/queries/q1..q6` | tables Hive | `results/phase3/` | ~3 min |
| Chargement HBase | Spark + ImportTsv | `scripts/06_load_hbase.sh` | `processed/` | `processed/hbase_export/`, tables HBase | ~2 min 45 |
| Accès HBase | hbase shell | `scripts/07_hbase_access.sh` → `hbase/02_access_examples.hbase` | tables HBase | `results/phase4/` | ~10 s |
| Indicateurs d'analyse | Spark | `scripts/08_analyse.sh` → `spark/jobs/analysis_job.py` | `processed/` | `results/phase5/` | ~1 min |
| Tout enchaîner | bash | `scripts/run_all.sh` | – | – | 739 s (12 min 19) |

Tous les scripts sont **rejouables** : les relancer redonne le même état, sans doublon, sans
écriture dans `raw/`.

## 3. Organisation HDFS

```text
/user/hadoop/datalake
├── raw/application_logs/year=YYYY/month=MM/day=DD/*.csv   90 fichiers, 292,7 Mo   (fourni, jamais modifié)
├── reference/<6 référentiels>/*.csv                        6 fichiers, 6 Ko        (fourni, jamais modifié)
├── processed/
│   ├── events_enriched/event_date=YYYY-MM-DD/              90 fichiers, 78 Mo     900 000 lignes, 59 colonnes
│   ├── app_daily_metrics/event_date=…/                     90 fichiers            1 080 lignes (12 applications × 90 jours)
│   ├── team_daily_metrics/event_date=…/                    90 fichiers            540 lignes (6 équipes × 90 jours)
│   ├── incidents/event_date=…/                             90 fichiers            466 incidents
│   ├── dora_metrics/                                       1 fichier              12 lignes
│   └── hbase_export/{incidents,app_events,request_index}/  1 TSV par table        source d'ImportTsv
└── audit/
    ├── rejects/event_date=…/                               vide sur le vrai jeu ; 10 lignes sur le jeu de test
    ├── quality_daily/event_date=…/                         90 fichiers            compteurs par règle, jour, application
    └── run_summary/<run_id>.json                           1 par exécution        résumé d'exécution
```

Le jeu de test qualité vit dans un autre Data Lake, `/user/hadoop/datalake_test_qualite`, pour
ne jamais mélanger des données fausses avec les données fournies.

*Oral : « Quatre zones, quatre rôles : raw et reference sont fournis et figés, processed contient
ce que Spark calcule, audit contient de quoi expliquer chaque exécution. »*

## 4. Schémas

### 4.1 Logs (`raw`, 30 colonnes, `StructType` dans `spark/src/dora_pipeline/schemas.py`)

| Groupe | Colonnes (type Spark) |
|---|---|
| Identification | `event_id`, `request_id`, `trace_id`, `session_id` (string) |
| Temps | `event_ts` (string, converti avec le format strict `yyyy-MM-dd'T'HH:mm:ss`), `event_date` (string, comparé au dossier), `event_hour` (int) |
| Application | `app_id`, `team_id`, `service_name`, `environment`, `region` (string) |
| Technique | `endpoint`, `event_type`, `host`, `pod_name`, `dependency`, `deployment_id`, `build_version`, `user_type`, `channel` (string) |
| Mesures | `status_code`, `response_time_ms`, `retry_count` (int) ; `bytes_in`, `bytes_out` (bigint) |
| Métier et qualité | `severity`, `error_code`, `message` (string) ; `is_sla_breach` (boolean) |
| Technique Spark | `_corrupt_record` (string) : ligne brute quand elle ne respecte pas le schéma |

**Champs obligatoires** : `event_id`, `event_ts`, `event_date`, `app_id`, `status_code`,
`response_time_ms`. Une ligne qui en a un vide est rejetée (`missing_mandatory`).

### 4.2 Référentiels (lus en mode `FAILFAST` : un référentiel faux arrête le job)

| Référentiel | Clé | Colonnes utilisées |
|---|---|---|
| `applications` | `app_id` | `app_name`, `team_id`, `criticality`, `runtime`, `tier`, `primary_region` |
| `teams` | `team_id` | `team_name`, `domain`, `location` |
| `team_budgets` | `team_id` | `budget_year`, `currency`, `annual_budget`, `cloud_budget`, `run_budget`, `compliance_budget`, `run_budget_ratio`, `budget_domain` |
| `services` | `app_id` + `endpoint` | `service_name`, `audience`, `criticality` |
| `sla_contracts` | `app_id` | `sla_ms`, `availability_target`, `rto_minutes`, `rpo_minutes` |
| `deployments` | `deployment_id` | `app_id`, `build_version`, `deployed_at` (timestamp), `strategy` |

### 4.3 Données produites (`processed/`, Parquet Snappy)

| Table | Grain | Colonnes principales |
|---|---|---|
| `events_enriched` | 1 événement | les 30 colonnes typées + application, équipe, service, SLA, déploiement ; `is_server_error`, `is_client_error`, `is_secondary_region` ; drapeaux `warn_*` ; `hdfs_path`, `hive_partition` |
| `app_daily_metrics` | application × jour | volume, erreurs 4xx/5xx et taux, dépassements SLA, latence moyenne et p50/p95/p99/max, octets, relances, `availability_pct` vs `availability_target` |
| `team_daily_metrics` | équipe × jour | mêmes indicateurs + budget run journalier et coût pour 1 000 événements |
| `incidents` | 1 incident | `incident_id` = `app_id#yyyyMMddHHmm`, gravité P1 à P4, début, fin, durée, taux observés, règle déclenchée, seuils utilisés, code d'erreur et déploiement dominants, `hdfs_path`, `hive_partition` |
| `dora_metrics` | application | déploiements, fréquence par semaine, taux d'échec des changements, MTTR, période |

*Oral : « Le schéma est un contrat écrit dans le code : rien n'est deviné, une valeur qui ne le
respecte pas part en rejet avec sa ligne brute. »*

## 5. Partitionnement

| Couche | Partition | Pourquoi |
|---|---|---|
| `raw` (HDFS et table Hive) | `year/month/day` | c'est l'arborescence fournie : on la garde telle quelle, la table Hive la reflète |
| `processed`, `audit` | `event_date` seul | le traitement est quotidien et rejouable jour par jour ; 1 fichier par jour (~0,9 Mo de Parquet) |
| Filtre par application | tri `app_id` puis horodatage dans chaque fichier | les statistiques min/max de Parquet sautent les groupes de lignes des autres applications, sans 1 080 petits fichiers |
| Filtre par équipe | table `team_daily_metrics` | 6 lignes par jour, aucune relecture des événements |
| HBase | pas de partition : RowKey `app_id#…` et pré-découpage | l'accès se fait à la clé ; la date n'est jamais en tête de clé |

Mesuré : `EXPLAIN DEPENDENCY` lit **1 partition** avec un filtre `event_date`, **90** sans filtre
ou avec un filtre sur une colonne ordinaire (`results/phase3/q5_explain_partitions.txt`).

*Oral : « La partition sert au filtre principal, la date ; le tri Parquet sert au filtre
secondaire, l'application ; les agrégats servent l'équipe. »*

## 6. Qualité et audit

**Deux niveaux de contrôle** :

| Niveau | Effet | Règles | Vrai jeu | Jeu de test |
|---|---|---|---:|---:|
| Rejet | ligne écartée dans `audit/rejects`, avec raison et ligne brute | `corrupt_record`, `missing_mandatory`, `invalid_event_ts`, `event_date_mismatch`, `invalid_status_code`, `negative_measure`, `unknown_app_id`, `duplicate_event_id` | 0 | 10 (un par piège) |
| Warning | ligne gardée, colonne `warn_*` à vrai | `warn_event_before_deploy`, `warn_error_code_mismatch`, `warn_unknown_deployment`, `warn_sla_flag_mismatch` | 428 554 et 49 600 | 5 |

**Traces d'audit** :

| Trace | Où | Ce qu'elle permet |
|---|---|---|
| Résumé d'exécution JSON | `audit/run_summary/<run_id>.json`, table Hive `audit_run_summary` | paramètres, application YARN, dates trouvées et absentes, lignes lues, valides et rejetées par règle, warnings, fichiers écrits par sortie, temps par étape, statut (`SUCCESS` ou `FAILED` avec l'erreur et la durée de l'étape en échec) |
| Compteurs qualité | `audit/quality_daily`, table `audit_quality_daily` | chaque règle, par jour et par application |
| Rejets | `audit/rejects`, table `audit_rejects` | la ligne fautive, sa raison, sa ligne brute |
| Seuils des incidents | colonne `thresholds` de chaque incident | savoir avec quelle règle un incident a été produit |
| Liens | `hdfs_path`, `hive_partition` dans les événements, les incidents et chaque ligne HBase | remonter d'un résultat à la partition qui le contient |
| Preuves de non-modification | `hdfs dfs -count raw` et `hdfs snapshotDiff raw chargement_initial .` après chaque phase | `raw/` identique au chargement initial |

Parcours de traçabilité complet, utile à la démo : un incident lu dans HBase
(`payment-api#202602201300`) → sa colonne `hive_partition` → la requête Hive sur
`events_enriched` filtrée sur `event_date='2026-02-20'` → le dossier HDFS `hdfs_path` → le
résumé d'exécution JSON qui l'a produit (`audit_run_summary`).

*Oral : « On distingue ce qui rend une ligne inutilisable, qu'on rejette, de ce qui est suspect
mais exploitable, qu'on garde avec un drapeau ; et chaque exécution laisse un résumé JSON qui
dit ce qu'elle a lu, écarté et produit. »*

## 7. HBase en bref

| Table | RowKey | Contenu | Lignes | Cas d'accès |
|---|---|---|---:|---|
| `incidents` | `app_id#yyyyMMddHHmm` | l'incident (14 colonnes, liens compris) | 466 | incident par identifiant, incidents d'une application |
| `app_events` | `app_id#(99999999999999 − yyyyMMddHHmmss)#event_id` | colonnes utiles de l'événement | 70 000 (7 jours) | dernier statut, période courte, SLA récents |
| `request_index` | `request_id` inversé | pointeur `app_events_key`, `event_date`, `hdfs_path` | 70 000 | recherche par `request_id` |

Une famille `d` par table (`VERSIONS 1`, Snappy, Bloom filter `ROW`), pré-découpage sur les
préfixes réels des clés, aucune clé qui commence par la date, pas de copie de l'événement dans
l'index. Détail, mesures et phrases d'oral : [04_hbase.md](04_hbase.md).

## 8. Limites

| Limite | Conséquence | Ce qu'on ferait en production ou sur le cluster |
|---|---|---|
| **Docker : YARN limité à 2 Go et 2 vCPU** | un seul exécuteur Spark de 640 Mo, une tâche à la fois ; les temps mesurés reflètent cette contrainte | `NUM_EXECUTORS=4 EXECUTOR_CORES=2 EXECUTOR_MEMORY=2g` et `--shuffle-partitions 24`, sans changer le code |
| **Hive 4 en MapReduce dans le conteneur** | en-tête CSV compté par `CombineHiveInputFormat`, jobs lents, map join en échec | réglages de session isolés dans `hive/queries/00_reglages_docker.sql` ; sur le cluster, `HIVE_SETTINGS=hive/queries/00_reglages_cluster.sql` (sans mode local ni `auto.convert.join=false`) |
| **Données synthétiques** | 31 profils de journée distincts pour 90 jours, taux quasi constants : les tendances et les corrélations ne sont pas interprétables métier (voir [06_analyse.md](06_analyse.md)) | refaire l'analyse sur des logs réels ; le pipeline ne change pas |
| **TTL HBase non appliqué** | la fenêtre de 7 jours est gérée par le script de chargement, rejouable | `alter … TTL => 604800` sur `app_events` et `request_index`, données chargées au fil de l'eau |
| **Un seul RegionServer** | le pré-découpage montre l'intention, mais tout est sur une machine | répartition réelle sur un cluster HBase |
| **Référentiel des déploiements incomplet** | 47,6 % des événements citent un déploiement daté après eux ; le taux d'échec des changements n'est pas causal | demander l'historique complet des déploiements |
| **Budget 2026 appliqué à décembre 2025** | coût par événement approximatif pour décembre | référentiel budgétaire par exercice |
| **Doublons et incidents par exécution** | un `event_id` repris lors d'une autre exécution n'est pas comparé ; un incident à cheval sur deux exécutions est coupé | table de clés déjà vues ; traitement incrémental avec recouvrement d'une heure |
| **Chargement HBase par lot** | rechargement complet de la fenêtre (~2 min) | écriture continue par `put` depuis un flux |
| **`MSCK REPAIR … SYNC PARTITIONS` relit toute l'arborescence** | acceptable pour 90 partitions | `ALTER TABLE … ADD PARTITION` pour le seul jour traité |
| **Lead time DORA non calculable** | aucune date de commit dans les données | ajouter la source Git ou CI |

*Oral : « Les limites viennent soit de l'environnement, avec 2 Go dans Docker, soit des données,
qui sont synthétiques. Le code est le même sur le cluster : seuls les paramètres de lancement
changent. »*

## 9. Où trouver quoi

| Besoin | Document |
|---|---|
| Plan initial et décisions validées | [00_phase0_plan_et_choix.md](00_phase0_plan_et_choix.md) |
| Chargement HDFS, protection de `raw/` | [01_chargement_hdfs.md](01_chargement_hdfs.md) |
| Pipeline Spark, qualité, incidents, performance | [02_spark.md](02_spark.md) |
| Tables Hive, partitions, requêtes, EXPLAIN | [03_hive.md](03_hive.md) |
| Modèle HBase, accès, TTL | [04_hbase.md](04_hbase.md) |
| Indicateurs et interprétation | [06_analyse.md](06_analyse.md) |
| Relancer tout | [README.md](../README.md) |
| État du projet | [ETAT_AVANCEMENT.md](ETAT_AVANCEMENT.md) |
