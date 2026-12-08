# Matrice de conformité au sujet

Référence unique : le sujet `tp/08-dora-industrialisation/README.md`. Chaque ligne cite une
exigence **mot pour mot**, puis donne le fichier ou la commande qui la prouve, et son statut.

Statuts au 8 décembre 2026, après relecture indépendante, corrections validées par abir et nouvelle exécution complète
(`results/phase5/run_all.txt`, 739 s, code retour 0) : **OK** (fait et prouvé par une trace), **partiel** (fait, mais la preuve ou un
élément manque), **manquant**.

## 1. Objectif

| # | Exigence (citation du sujet) | Preuve | Statut |
|---|---|---|---|
| O1 | « organiser des données volumineuses dans un Data Lake HDFS » | `scripts/01_load_hdfs.sh`, `results/phase1/arborescence_hdfs.txt`, [01_chargement_hdfs.md](01_chargement_hdfs.md) | OK |
| O2 | « traiter et enrichir les données avec Spark » | `spark/jobs/dora_pipeline_job.py`, `results/phase2/run_90jours_*.log` | OK |
| O3 | « exposer les résultats analytiques dans Hive » | `hive/03_processed.sql`, `results/phase3/q*.txt` | OK |
| O4 | « proposer des accès rapides avec HBase » | `hbase/02_access_examples.hbase`, `results/phase4/acces_hbase.txt` | OK |
| O5 | « produire des contrôles de qualité et des éléments d'audit » | `spark/src/dora_pipeline/quality.py`, `audit.py`, `results/phase2/run_summary_90jours.json` | OK |
| O6 | « justifier les choix techniques réalisés » | phrases d'oral dans `docs/00` à `docs/06`, [05_architecture.md](05_architecture.md) | OK |

## 2. Chargement initial et contraintes techniques

| # | Exigence (citation du sujet) | Preuve | Statut |
|---|---|---|---|
| C1 | « Déposer le répertoire `datalake/` dans l'espace HDFS utilisateur, en conservant l'organisation fournie. » | `scripts/01_load_hdfs.sh` (étapes 3 et 4 : nombre de fichiers, octets, MD5) ; `results/phase1/01_load_hdfs_run1.log` | OK |
| C2 | « `/user/<identifiant>/datalake` » | `BASE_PATH=/user/$(whoami)/datalake` par défaut dans tous les scripts | OK |
| C3 | « Le dépôt doit conserver les zones suivantes : `raw`, `reference`, `processed`, `audit` » | `results/phase1/arborescence_hdfs.txt`, [05_architecture.md](05_architecture.md) §3 | OK |
| C4 | « HDFS : stockage des zones `raw`, `reference`, `processed` et `audit` » | idem C3 | OK |
| C5 | « Spark : traitements distribués, enrichissements, contrôles et agrégations » | `spark-submit --master yarn` dans `scripts/02_run_spark.sh` ; `transforms.py`, `quality.py`, `metrics.py` | OK |
| C6 | « Hive : tables externes sur les données brutes, référentiels et résultats traités » | `hive/01_raw.sql`, `02_reference.sql`, `03_processed.sql`, `04_audit.sql` (15 `CREATE EXTERNAL TABLE`) | OK |
| C7 | « HBase : accès rapides pour des recherches ciblées » | 3 tables, 5 cas d'accès, [04_hbase.md](04_hbase.md) | OK |
| C8 | « Les données brutes doivent rester conservées dans HDFS. Les traitements Spark ne doivent pas écraser la zone `raw`. » | `chmod a-w` + snapshot `chargement_initial` ; `hdfs snapshotDiff` vide après la chaîne complète (`results/phase5/run_all.txt`) | OK |

## 3. Attendus Spark

| # | Exigence (citation du sujet) | Preuve | Statut |
|---|---|---|---|
| S1 | « lecture des logs partitionnés et des référentiels » | `spark/src/dora_pipeline/io.py` (lecture des seuls dossiers `year/month/day` demandés, 6 référentiels) | OK |
| S2 | « typage explicite des colonnes » | `spark/src/dora_pipeline/schemas.py` (`StructType` pour les logs et les 6 référentiels) | OK |
| S3 | « gestion des lignes invalides » | `quality.py` : 8 règles de rejet, 4 warnings ; jeu de test : 10 rejets sur 10 pièges (`results/phase2/verification_sorties.txt`) | OK : rejeu exact d'un jour, `io.delete_partitions` supprime les partitions des jours traités avant l'écriture, rejets et incidents sont toujours écrits (test : partition de rejets périmée du 2026-02-28 supprimée, Hive passe de 1 à 0, [02_spark.md](02_spark.md) « Rejouabilité ») |
| S4 | « enrichissement des logs avec les référentiels » | `transforms.py` (jointures broadcast sur les 6 référentiels) | OK |
| S5 | « calcul d'indicateurs opérationnels » | `metrics.py` (`app_daily_metrics`, `team_daily_metrics`), `incidents.py` (`dora_metrics`) | OK |
| S6 | « détection d'événements ou d'incidents à investiguer » | `incidents.py` : 466 incidents, seuils paramétrables | OK |
| S7 | « écriture des résultats dans un format colonne » | Parquet Snappy (`io.py`) | OK |
| S8 | « production d'un résumé d'exécution » | `audit/run_summary/<run_id>.json` (`audit.py`) ; `results/phase2/run_summary_90jours.json` | OK |
| S9 | Choix justifié « Schémas : colonnes, types, champs obligatoires » | [02_spark.md](02_spark.md) §3, [05_architecture.md](05_architecture.md) §4 | OK |
| S10 | Choix justifié « Partitionnement : colonnes retenues et justification » | [02_spark.md](02_spark.md) §3, [05_architecture.md](05_architecture.md) §5 | OK |
| S11 | Choix justifié « Format de sortie : Parquet, ORC ou autre format compatible » | [02_spark.md](02_spark.md) §3 | OK |
| S12 | Choix justifié « Qualité : règles de rejet et stockage des rejets » | [02_spark.md](02_spark.md) §3, [05_architecture.md](05_architecture.md) §6 | OK |
| S13 | Choix justifié « Performance : gestion du nombre de fichiers et des partitions Spark » | [02_spark.md](02_spark.md) §3 ; `results/phase2/fichiers_par_partition.txt` (1 fichier par partition), `temps_execution.md` | OK : 1 fichier par partition ; les petites tables (3 à 9 Ko par jour) sont justifiées dans [02_spark.md](02_spark.md) « Petites tables » (une partition par jour reste le grain des filtres Hive ; 90 fichiers au total par table) |
| S14 | Choix justifié « Audit : traces conservées pour expliquer une exécution » | [05_architecture.md](05_architecture.md) §6 | OK |

## 4. Attendus Hive

| # | Exigence (citation du sujet) | Preuve | Statut |
|---|---|---|---|
| H1 | « Exposer les données utiles dans Hive avec des tables externes. » | `hive/0*.sql`, `scripts/04_create_hive.sh` (rejouable) | OK |
| H2 | « d'interroger les logs bruts » | `raw_application_logs` ; Q1 compare brut et valide par jour | OK |
| H3 | « d'interroger les référentiels » | 6 tables `ref_*` ; utilisées dans Q2 à Q4 | OK |
| H4 | « d'analyser les résultats produits par Spark » | `events_enriched`, `app_daily_metrics`, `team_daily_metrics`, `incidents`, `dora_metrics`, tables d'audit | OK |
| H5 | « de filtrer efficacement par date et, lorsque pertinent, par application ou équipe » | partition `event_date` ; tri Parquet par `app_id` ; `team_daily_metrics` ; Q6 ([03_hive.md](03_hive.md) §6) | OK |
| H6 | « de démontrer que les partitions Hive correspondent bien aux dossiers HDFS » | contrôle `HDFS=90 Hive=90 OK` de `scripts/04_create_hive.sh` (`results/phase5/run_all.txt`), `SHOW PARTITIONS` dans `hive/05_partitions.sql` | OK : un écart arrête le script (code retour 1) et donc `run_all.sh` ; `MSCK REPAIR TABLE … SYNC PARTITIONS` retire aussi les partitions disparues |
| H7 | « le volume d'événements par jour » | `hive/queries/q1_volume_par_jour.sql` → `results/phase3/q1_*.txt` | OK |
| H8 | « les applications les plus en erreur » | `q2_applications_en_erreur.sql` → `results/phase3/q2_*.txt` | OK |
| H9 | « les dépassements de SLA » | `q3_depassements_sla.sql` → `results/phase3/q3_*.txt` | OK |
| H10 | « les indicateurs par équipe » | `q4_indicateurs_equipe.sql` → `results/phase3/q4_*.txt` | OK |
| H11 | « la différence entre une requête filtrée par partition et une requête non filtrée » | `q5_explain_partitions.sql` (`EXPLAIN DEPENDENCY` : 1 partition contre 90) | OK : la trace est produite et abrégée par `scripts/05_hive_queries.sh` (3 partitions listées, puis « 90 partitions lues »), date de démonstration lue dans les données |

## 5. Attendus HBase

| # | Exigence (citation du sujet) | Preuve | Statut |
|---|---|---|---|
| B1 | « Proposer un modèle HBase adapté à des consultations rapides. » | [04_hbase.md](04_hbase.md) §1-2 ; temps mesurés dans `results/phase4/acces_hbase.txt` | OK |
| B2 | « HBase ne doit pas contenir une copie complète de toutes les données. » | 7 jours seulement (70 000 événements sur 900 000), 13 colonnes sur 59, index sans copie (`results/phase4/volumes_et_controles.txt`) | OK |
| B3 | « les cas d'accès retenus » | [04_hbase.md](04_hbase.md) §1 | OK |
| B4 | « les tables HBase proposées » | [04_hbase.md](04_hbase.md) §2, `hbase/01_create_tables.hbase` | OK |
| B5 | « les RowKey choisies » | [04_hbase.md](04_hbase.md) §2 | OK |
| B6 | « les familles de colonnes » | [04_hbase.md](04_hbase.md) §2 (une famille `d`) | OK |
| B7 | « les liens éventuels vers les fichiers HDFS ou les résultats Hive/Spark » | colonnes `hdfs_path`, `hive_partition` ; [04_hbase.md](04_hbase.md) §4 | OK |
| B8 | « les limites du modèle choisi » | [04_hbase.md](04_hbase.md) §6, [05_architecture.md](05_architecture.md) §8 | OK |
| B9 | Cas d'accès : « la recherche d'un incident par identifiant » | cas 1 de `hbase/02_access_examples.hbase` | OK |
| B10 | « le dernier statut connu d'une application » | cas 2 | OK |
| B11 | « la consultation des événements d'une application sur une période courte » | cas 3 | OK |
| B12 | « la recherche d'une requête par `request_id` » | cas 4 (`request_index` → `app_events`) | OK |
| B13 | « l'identification rapide des dépassements SLA récents » | cas 5 | OK |

## 6. Livrables

| # | Exigence (citation du sujet) | Preuve | Statut |
|---|---|---|---|
| L1 | « Code : application Spark, scripts Hive, scripts HBase » | `spark/`, `hive/`, `hbase/`, `scripts/` | OK |
| L2 | « Documentation : architecture, choix de partitionnement, schémas, limites » | [05_architecture.md](05_architecture.md) §1, 4, 5, 8 | OK |
| L3 | « Résultats : chemins HDFS, tables Hive, exemples de requêtes, exemples HBase » | `results/phase1` à `phase4` | OK : traces `phase3`, `phase4` et `phase5` régénérées par la même exécution de `run_all.sh`, résumé JSON versionné (`results/phase5/run_summary_run_all.json`) |
| L4 | « Qualité : règles de contrôle, rejets, résumé d'exécution » | `quality.py`, `results/phase2/verification_sorties.txt`, `run_summary_*.json` | OK |
| L5 | « Analyse : indicateurs observés et interprétation technique » | [06_analyse.md](06_analyse.md), `results/phase5/indicateurs_analyse.txt` | OK |
| L6 | « Présentation : présentation synthétique et démonstration live de 10 minutes » | `presentation/` : vide à ce stade | manquant (phase 6) |
| L7 | « Le rendu doit permettre à un enseignant de relancer le projet sur Docker ou sur le cluster à partir du répertoire `datalake/` fourni. » | [README.md](../README.md) : Docker de A à Z (`results/phase5/run_all.txt`) ; section « Exécution sur le cluster » avec procédure et paramètres (`BASE_PATH`, `DB`, `HBASE_NS`, `HIVE_URL`, `HIVE_SETTINGS`, ressources Spark, dates) ; plus aucune base, date ou clé en dur (dates lues dans `raw/`, clés HBase lues dans les tables) | OK (traces du cluster à ranger dans `results/cluster/` dès l'accès) |

## 7. Critères d'évaluation

| Critère (citation du sujet) | Où le correcteur le trouve | Statut |
|---|---|---|
| « Modélisation : cohérence des zones HDFS, schémas, tables Hive et tables HBase » | [05_architecture.md](05_architecture.md) §1 à §7 | OK |
| « Spark : qualité du code, typage, jointures, agrégations, gestion des erreurs » | `spark/`, [02_spark.md](02_spark.md) | OK (rejeu exact, voir S3 ; profilage réécrit en un script commenté, `scripts/phase0/profile_datalake.py`, cité dans `docs/00`) |
| « Performance : partitionnement, nombre de fichiers, filtres, choix des formats » | [02_spark.md](02_spark.md) §3, Q5 et Q6, `fichiers_par_partition.txt` | OK (voir S13) |
| « Hive : tables externes correctes, partitions réparées, requêtes pertinentes » | `hive/`, `results/phase3/`, contrôle HDFS = Hive | OK (voir H6 et H11) |
| « HBase : RowKey adaptées aux accès, familles sobres, absence de duplication massive » | [04_hbase.md](04_hbase.md) | OK |
| « Traçabilité : audit d'exécution, rejets, liens vers les données produites » | [05_architecture.md](05_architecture.md) §6 | OK : contrôles bloquants (`04_create_hive.sh`, `06_load_hbase.sh`, `05_hive_queries.sh`, `07_hbase_access.sh`, `08_analyse.sh`) ; durée d'une étape en échec enregistrée dans le résumé JSON |
| « Démonstration : clarté de la présentation et capacité à montrer le projet en live en 10 minutes » | phase 6 | manquant (phase 6) |
| « Autonomie : capacité à justifier les choix sans suivre une recette » | phrases d'oral de chaque doc ; fiche de questions/réponses en phase 6 | partiel (fiche en phase 6) |
