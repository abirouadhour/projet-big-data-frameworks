# Phase 3 – Hive : tables externes et requêtes d'analyse

## 1. Lancer (base complète, rejouable)

```bash
# dans le conteneur, utilisateur hadoop
bash scripts/04_create_hive.sh          # base dora_p08 + 15 tables externes + partitions (~50 s)
bash scripts/05_hive_queries.sh         # 6 fichiers de requêtes -> results/phase3/q*.txt (~3 min)

# même script, autre Data Lake : le jeu de test qualité (rejets visibles dans Hive)
DB=dora_p08_test BASE_PATH=/user/hadoop/datalake_test_qualite bash scripts/04_create_hive.sh

# cluster : URL JDBC, base dédiée au compte et réglages Hive du cluster (voir README)
HIVE_URL='jdbc:hive2://<serveur>:10000/default' DB=p08_<compte> bash scripts/04_create_hive.sh
HIVE_URL='jdbc:hive2://<serveur>:10000/default' DB=p08_<compte> HIVE_SETTINGS=hive/queries/00_reglages_cluster.sql bash scripts/05_hive_queries.sh
```

`04_create_hive.sh` exécute dans l'ordre les scripts de `hive/`, avec beeline et deux variables
(`--hivevar db=...`, `--hivevar base_path=...`), puis compare le nombre de partitions connues de
Hive au nombre de dossiers présents sur HDFS. Un écart arrête le script (code retour 1), donc aussi `run_all.sh` :

| Script | Contenu |
|---|---|
| `hive/00_database.sql` | `CREATE DATABASE IF NOT EXISTS dora_p08` (commentaire et propriétés : projet, Data Lake) |
| `hive/01_raw.sql` | `raw_application_logs` : CSV brut, partitions `year/month/day` |
| `hive/02_reference.sql` | les 6 référentiels `ref_*` (CSV, non partitionnés) |
| `hive/03_processed.sql` | `events_enriched`, `app_daily_metrics`, `team_daily_metrics`, `incidents` (Parquet, partition `event_date`), `dora_metrics` |
| `hive/04_audit.sql` | `audit_rejects`, `audit_quality_daily` (Parquet, `event_date`), `audit_run_summary` (JSON) |
| `hive/05_partitions.sql` | `MSCK REPAIR TABLE … SYNC PARTITIONS` sur les 7 tables partitionnées (ajoute les nouveaux dossiers, retire les disparus), `SHOW TABLES`, `SHOW PARTITIONS` |

**Rejouable, vérifié** : le script a été lancé deux fois de suite sur la même base, avec le même
résultat (90 partitions sur chaque table, contrôle `OK`). Toutes les tables sont `EXTERNAL` :
`DROP TABLE IF EXISTS` puis `CREATE` ne touchent que le métastore, jamais les fichiers. On a
choisi `DROP` + `CREATE` plutôt que `CREATE ... IF NOT EXISTS` pour les tables : une modification
du schéma dans le script est ainsi appliquée à chaque relance. Après l'exécution, `raw/` est
inchangée (90 fichiers, 306 867 228 octets, `snapshotDiff` vide).

*Oral : « Le script de création reconstruit toute la base à partir de rien, autant de fois qu'on
veut, sans risque pour les données : les tables sont externes, supprimer une table ne supprime
que sa description. »*

## 2. Les 15 tables

| Zone | Table | Format | Partition | Lignes |
|---|---|---|---|---:|
| raw | `raw_application_logs` | CSV (en-tête ignoré) | `year/month/day` (90) | 900 000 |
| reference | `ref_applications`, `ref_teams`, `ref_team_budgets`, `ref_services`, `ref_sla_contracts`, `ref_deployments` | CSV | – | 12, 6, 6, 12, 12, 48 |
| processed | `events_enriched` | Parquet | `event_date` (90) | 900 000 |
| processed | `app_daily_metrics` / `team_daily_metrics` | Parquet | `event_date` (90) | 1 080 / 540 |
| processed | `incidents` | Parquet | `event_date` (90) | 466 |
| processed | `dora_metrics` | Parquet | – | 12 |
| audit | `audit_rejects` | Parquet | `event_date` (0 sur le vrai jeu, 1 sur le jeu de test) | 0 / 10 |
| audit | `audit_quality_daily` | Parquet | `event_date` (90) | contrôles × jours × applications |
| audit | `audit_run_summary` | JSON (`org.apache.hadoop.hive.serde2.JsonSerDe`) | – | 1 par exécution Spark |

Choix :
- **raw garde `year/month/day`** : la table reflète les dossiers fournis, sans rien recopier. Les colonnes restent celles du CSV ; `event_ts` reste en texte (c'est Spark qui le contrôle et le type). `serialization.null.format=''` : un champ vide (`error_code`) devient `NULL`.
- **processed et audit en `event_date`** : c'est le découpage écrit par Spark (un fichier par jour). La colonne de partition est déclarée en `STRING`, comme la valeur du dossier HDFS.
- **Colonnes Parquet lues par nom** : l'ordre des colonnes du DDL n'a pas d'importance, seuls les noms et les types doivent correspondre au schéma écrit par Spark (types relevés sur les fichiers).
- **`ref_deployments.deployed_at` en `TIMESTAMP`** grâce à `timestamp.formats = yyyy-MM-dd'T'HH:mm:ss` : on peut comparer directement avec l'heure des événements.
- **Résumés d'exécution interrogeables** : le JSON de chaque exécution Spark est lu tel quel par un SerDe JSON (structures et maps), sans conversion.
- **`audit/rejects` absent** sur le vrai jeu (aucun rejet) : la table existe quand même (Hive crée le dossier vide), le script fonctionne pareil sur les deux Data Lakes.

*Oral : « Hive ne déplace aucune donnée : il pose un schéma sur les dossiers que Spark a écrits.
La donnée brute garde son découpage d'origine, les données traitées ont le découpage du traitement,
par jour. »*

## 3. Partitions : MSCK REPAIR et SHOW PARTITIONS

Créer une table externe partitionnée ne suffit pas : le métastore ne connaît encore aucune
partition, et une requête renverrait 0 ligne. `MSCK REPAIR TABLE … SYNC PARTITIONS` parcourt les dossiers `cle=valeur`
sous `LOCATION`, enregistre ceux qui manquent et retire du métastore les partitions dont le dossier
a disparu (jour relancé qui n'a plus de rejet ni d'incident : voir `02_spark.md`, « Rejouabilité »).
Trace (`results/phase3/creation_base_hive.log`) :

```text
=== Contrôle : partitions Hive = dossiers HDFS ? ===
raw_application_logs   HDFS=90   Hive=90   OK
events_enriched        HDFS=90   Hive=90   OK
app_daily_metrics      HDFS=90   Hive=90   OK
team_daily_metrics     HDFS=90   Hive=90   OK
incidents              HDFS=90   Hive=90   OK
audit_rejects          HDFS=0    Hive=0    OK
audit_quality_daily    HDFS=90   Hive=90   OK
```

`SHOW PARTITIONS raw_application_logs` renvoie `year=2025/month=12/day=01` … `year=2026/month=02/day=28` ;
`SHOW PARTITIONS events_enriched` renvoie `event_date=2025-12-01` … `event_date=2026-02-28`.

À relancer après chaque exécution Spark qui ajoute des jours (le script `05_partitions.sql` suffit).
Alternative en production : `ALTER TABLE ... ADD IF NOT EXISTS PARTITION` pour le seul jour traité,
plus rapide que `MSCK` qui relit tout l'arbre.

*Oral : « Hive ne voit une partition que si le métastore la connaît. MSCK REPAIR synchronise le
métastore avec HDFS, et on vérifie que les deux comptes sont égaux. »*

## 4. Requêtes demandées (résultats dans `results/phase3/`)

| Fichier | Question | Résultat clé | Temps |
|---|---|---|---:|
| `q1_volume_par_jour.sql` | Volume par jour : brut / valide / rejeté | 10 000 lignes brutes = 10 000 valides + 0 rejet, pour chacun des 90 jours (écart 0) | 18 s |
| `q2_applications_en_erreur.sql` | Applications les plus en erreur | payment-api en tête (8,35 % de 5xx), identity-portal dernière (7,63 %) ; toutes les applications ont 90 jours sous l'objectif de disponibilité ; codes dominants et incidents par gravité | 33 s |
| `q3_depassements_sla.sql` | Dépassements SLA | ~30 % de dépassements pour chaque application, p95 ≈ 3,1 à 3,3 fois le SLA ; en janvier, ~7 % des appels dépassent plus de 2 fois le SLA | 18 s |
| `q4_indicateurs_equipe.sql` | Indicateurs par équipe | taux 5xx, SLA, incidents (dont P1/P2), budget run de la période et coût pour 1 000 événements ; DORA par équipe (taux d'échec de 0 % à 75 %) | 21 s |
| `q5_explain_partitions.sql` | Filtrée vs non filtrée (EXPLAIN) | voir section 5 | 16 s |
| `q6_filtres_et_audit.sql` | Filtrer par application / équipe, audits | voir section 6 | 36 s |

Les requêtes d'agrégat (Q2 à Q4) lisent les tables quotidiennes (90 fichiers de ~9 Ko) au lieu des
900 000 événements : c'est le rôle des agrégats calculés par Spark.

## 5. Filtre de partition : EXPLAIN

`EXPLAIN DEPENDENCY` liste les partitions que Hive va réellement ouvrir (`results/phase3/q5_explain_partitions.txt`) :

| Requête | Partitions lues | Durée (Docker) |
|---|---:|---:|
| `raw_application_logs WHERE year='2026' AND month='01' AND day='15'` | **1** | 1,4 s |
| `raw_application_logs WHERE event_date='2026-01-15'` (colonne ordinaire) | **90** | 5,7 s |
| `events_enriched WHERE event_date='2026-01-15'` | **1** | 1,4 s |
| `events_enriched` sans filtre | **90** | 4,5 s |

Les quatre requêtes renvoient le même nombre attendu (10 000, 10 000, 10 000, 900 000). Le piège
de la 2e ligne : `event_date` existe dans le CSV mais n'est pas la colonne de partition de la
table brute ; filtrer dessus oblige Hive à lire les 90 fichiers (293 Mo) pour n'en garder qu'un.
Dans le plan détaillé (`EXPLAIN`), l'estimation de volume du `TableScan` passe de
196 675 lignes / 34 Mo (table entière) à 2 188 lignes / 381 Ko (une partition) : Hive a écarté
les autres partitions avant même de lancer le calcul. Les écarts de temps sont faibles ici
(un jour = 3,4 Mo), mais ils sont proportionnels au nombre de partitions : sur un an de logs,
la requête non filtrée lirait 365 fichiers au lieu d'un.

*Oral : « Filtrer sur la colonne de partition, c'est dire à Hive quels dossiers ouvrir : un au lieu
de 90. Filtrer sur une colonne ordinaire, même si elle contient la même date, l'oblige à tout lire. »*

## 6. Filtrer par application ou par équipe sans les partitionner (Q6)

```sql
SELECT event_date, COUNT(*) ... FROM events_enriched
WHERE event_date BETWEEN '2026-01-12' AND '2026-01-18'   -- 7 partitions sur 90
  AND app_id = 'payment-api'                               -- filtre poussé dans le lecteur Parquet
GROUP BY event_date;
```

- La partition réduit la lecture à 7 fichiers ; le filtre `app_id` apparaît dans le plan comme
  `filterExpr` du `TableScan`, c'est-à-dire transmis au lecteur Parquet. Comme Spark a trié chaque
  fichier par `app_id`, les statistiques min/max des groupes de lignes permettent de sauter ceux
  des autres applications. Résultat : ~830 événements par jour pour payment-api (3,6 s).
- Même principe pour une équipe (`team_id = 'team_payments'`, colonne ajoutée par l'enrichissement).

*Oral : « On ne partitionne que par jour pour éviter les fichiers minuscules ; le filtre par
application reste efficace grâce au tri dans les fichiers Parquet. »*

Contrôles d'audit, refaits dans Hive :
- **`deployed_at > event_ts` recalculé sur la zone raw**, par jointure avec `ref_deployments`, sans
  passer par Spark : 310 000 / 310 000 en décembre (100 %), 118 554 en janvier (38,2 %), 0 en
  février, soit **428 554**, le même chiffre que le warning Spark (`warn_event_before_deploy`).
  Deux outils, deux chemins, même résultat.
- Contrôles qualité par règle (`audit_quality_daily`), historique des exécutions Spark lu dans
  les JSON (`audit_run_summary` : run_id, lignes lues, rejets, incidents, durée).
- Lien vers le détail : chaque incident porte `hive_partition` et `hdfs_path` de ses événements.
- Sur le jeu de test (`dora_p08_test`), `SELECT ... FROM audit_rejects` affiche les 10 rejets avec
  leur raison et la ligne brute (`results/phase3/rejouabilite_et_jeu_de_test.log`).

## 7. Pièges rencontrés dans le conteneur (et réglages des scripts de requêtes)

Ces réglages de session sont regroupés dans **`hive/queries/00_reglages_docker.sql`**, chargé par
`scripts/05_hive_queries.sh` avant chaque requête (`beeline -i`). Sur le cluster, on passe
`HIVE_SETTINGS=hive/queries/00_reglages_cluster.sql`, qui ne garde que le réglage lié aux CSV : les
fichiers de requêtes ne changent pas. Les jours, l'application et l'équipe des requêtes filtrées
(Q3, Q5, Q6) sont des variables (`DEMO_DATE`, `DEMO_APP`, `DEMO_TEAM`) dont les valeurs par défaut
sont lues dans les données (jour du milieu des partitions, `payment-api` et son équipe).

| Problème constaté | Cause | Réglage | Sur le cluster |
|---|---|---|---|
| `COUNT(*)` d'un jour brut = **10 001** au lieu de 10 000 ; `ref_applications` = 13 au lieu de 12 | avec le format d'entrée par défaut (`CombineHiveInputFormat`), Hive 4 en MapReduce compte la ligne d'en-tête malgré `skip.header.line.count` | `hive.input.format=HiveInputFormat` | à garder (bug du moteur, pas de l'environnement) |
| un comptage simple sur 90 fichiers prend 375 s | `HiveInputFormat` crée une tâche par fichier, et chaque tâche attend un conteneur YARN dans un YARN limité à 2 Go | mode local automatique (`hive.exec.mode.local.auto` + seuils, 1 reducer) : 18 s | à retirer : YARN exécute les tâches en parallèle |
| Q1 : 485 s, messages `MapredLocalTask` en erreur | la tâche locale qui prépare un map join échoue, Hive relance un job YARN de secours | `hive.auto.convert.join=false` | à retirer : le map join est plus rapide quand il fonctionne |

Total des 6 fichiers de requêtes : **7 min 10 → 2 min 33** après ces réglages, résultats identiques.

*Oral : « On a vérifié les comptes ligne à ligne : c'est comme ça qu'on a vu que Hive comptait
l'en-tête du CSV. Le correctif est un réglage de session, isolé dans un fichier de réglages par environnement. »*

## 8. Limites

- `MSCK REPAIR` relit toute l'arborescence : au-delà de quelques milliers de partitions, ajouter
  seulement la partition du jour traité (`ALTER TABLE ... ADD PARTITION`).
- Aucune statistique de colonnes (`ANALYZE TABLE ... COMPUTE STATISTICS FOR COLUMNS` non lancé) :
  les estimations du plan sont partielles (`Basic stats: PARTIAL`).
- `dora_metrics` ne porte que sur la plage de la dernière exécution Spark.
- Moteur MapReduce (celui du conteneur) : chaque requête lance au moins un job ; Tez ou Spark
  comme moteur Hive seraient plus rapides, mais ne font pas partie des outils des TP.
