# Phase 2 – Pipeline Spark

## 1. Organisation du code (structure du TP 05)

```text
spark/
├── jobs/dora_pipeline_job.py      # point d'entrée spark-submit : paramètres, enchaînement, audit
└── src/dora_pipeline/
    ├── schemas.py                 # StructType des logs (30 colonnes + _corrupt_record) et des 6 référentiels
    ├── io.py                      # lecture des seules partitions demandées, écritures, accès HDFS, garde-fou raw/
    ├── quality.py                 # règles de rejet, warnings, compteurs qualité par jour
    ├── transforms.py              # jointures broadcast avec les référentiels, colonnes dérivées, warnings
    ├── metrics.py                 # indicateurs par application et par équipe (dont budget)
    ├── incidents.py               # détection d'incidents (fenêtres d'1 h fusionnées) et indicateurs DORA
    └── audit.py                   # résumé d'exécution JSON (comptes, règles, sorties, temps par étape)
```

Lancement (le script construit `dora_pipeline.zip` puis appelle `spark-submit --master yarn --py-files`) :

```bash
bash scripts/02_run_spark.sh --process-date 2026-01-15                          # un jour
bash scripts/02_run_spark.sh --start-date 2025-12-01 --end-date 2026-02-28      # plage
```

Options : `--hive-db` (base Hive citée dans la colonne `hive_partition`, passée par la variable `DB`), `--shuffle-partitions`, seuils d'incidents
(`--incident-window-minutes`, `--incident-min-events`, `--incident-error-rate`, `--incident-sla-rate`).

## 2. Sorties produites (exécution des 90 jours)

| Chemin HDFS (sous `/user/hadoop/datalake`) | Contenu | Partitions | Fichiers | Taille |
|---|---|---:|---:|---:|
| `processed/events_enriched` | 900 000 événements valides, 59 colonnes (brut typé + référentiels + warnings + liens) | 90 | 90 | 78,0 Mo |
| `processed/app_daily_metrics` | volume, erreurs 4xx/5xx, p50/p95/p99, SLA, disponibilité vs objectif, par application et par jour | 90 | 90 | 786 Ko |
| `processed/team_daily_metrics` | mêmes indicateurs par équipe + budget run et coût pour 1 000 événements | 90 | 90 | 574 Ko |
| `processed/incidents` | 466 incidents (P1 115, P2 151, P3 172, P4 28) | 90 | 90 | 772 Ko |
| `processed/dora_metrics` | fréquence de déploiement, taux d'échec des changements, MTTR par application | – | 1 | 5 Ko |
| `audit/quality_daily` | compteurs de chaque contrôle par jour et par application | 90 | 90 | 281 Ko |
| `audit/rejects` | lignes rejetées + raison (vide sur le vrai jeu, 10 lignes sur le jeu de test) | – | – | – |
| `audit/run_summary/<run_id>.json` | résumé d'exécution | – | 1 par exécution | ~3 Ko |

**Exactement 1 fichier par partition** pour toutes les tables partitionnées
(`files_per_partition_min = max = 1` dans le résumé JSON). Trace : `results/phase2/fichiers_par_partition.txt`.

Zone `raw/` vérifiée intacte après exécution : 90 fichiers, 306 867 228 octets, et
`hdfs snapshotDiff raw chargement_initial .` ne renvoie **aucune différence**.

## 3. Choix et justifications

### Schémas explicites
- Les 30 colonnes des logs sont typées dans `schemas.py` (entiers, `bigint` pour les octets, booléen pour `is_sla_breach`), plus une colonne `_corrupt_record` : une ligne qui ne respecte pas le schéma (type faux, colonnes manquantes) y est conservée telle quelle au lieu d'être perdue.
- `event_ts` est lu en texte puis converti avec un format strict `yyyy-MM-dd'T'HH:mm:ss` : un format différent donne `null`, donc un rejet `invalid_event_ts`.
- Les référentiels sont lus en mode `FAILFAST` : un référentiel faux arrête le job, car il fausserait toutes les jointures.
- *Oral : « Le schéma est un contrat écrit dans le code. Une valeur qui ne le respecte pas n'est pas devinée : la ligne part en rejet avec sa version brute. »*

### Lecture des seules partitions demandées
- Le job construit la liste des dossiers `year=/month=/day=` de la plage demandée et ne lit qu'eux (`basePath` conserve les colonnes de partition) ; une date absente est signalée dans le résumé (`dates_missing`).
- *Oral : « Traiter un jour ne lit qu'un fichier de 3,4 Mo, pas les 293 Mo du brut. »*

### Partitionnement et nombre de fichiers (mesuré)
- Partition `event_date` seule. Mesure réelle : **~0,9 Mo de Parquet par jour** pour `events_enriched` (59 colonnes, contre 30 dans le CSV de 3,4 Mo). Partitionner aussi par application donnerait ~75 Ko par fichier et 1 080 fichiers.
- `repartition("event_date")` avant `partitionBy` : chaque jour est écrit par une seule tâche, donc un seul fichier ; tri par `app_id` puis horodatage dans chaque fichier, pour que les statistiques min/max de Parquet permettent de sauter les groupes de lignes des autres applications.
- `spark.sql.shuffle.partitions=8` (200 par défaut) : adapté à 900 000 lignes et à un seul exécuteur.
- **Petites tables (choix assumé et mesuré)** : `app_daily_metrics` (~9 Ko par jour), `team_daily_metrics` (~6 Ko), `incidents` (466 lignes, ~9 Ko par jour) et `audit/quality_daily` (~3 Ko) ont aussi 1 fichier par jour, soit 90 fichiers chacune (`results/phase2/fichiers_par_partition.txt`). Ce sont de petits fichiers au sens HDFS, mais leur nombre est **borné par le nombre de jours, pas par le volume** : 90 fichiers par table, quel que soit le nombre d'événements. On les garde au grain du jour pour trois raisons : le traitement est rejouable jour par jour (une partition mensuelle serait réécrite entière pour un seul jour relancé) ; les tables Hive filtrent par `event_date` comme `events_enriched` ; et 4 × 90 fichiers restent négligeables pour le NameNode. Au-delà de quelques années d'historique, un compactage périodique (un fichier par mois pour les jours clos) réglerait ce point sans changer le modèle.
- *Oral : « Pour les petites tables, on accepte un fichier de quelques Ko par jour : leur nombre suit le nombre de jours, pas le volume, et c'est ce qui permet de rejouer un jour. »*
- *Oral : « Un fichier par jour et par table : c'est le grain du traitement. Le tri par application à l'intérieur remplace une sous-partition qui aurait créé des fichiers minuscules. »*

### Rejouabilité
- `spark.sql.sources.partitionOverwriteMode=dynamic` : relancer une date ne remplace que la partition de cette date. Vérifié : le test sur 3 jours a été lancé deux fois, puis la plage de 90 jours a réécrit les mêmes partitions ; on a toujours 1 fichier par partition.
- Rejeu **exact** : avant d'écrire, le job supprime les dossiers `event_date=` des jours traités dans chaque sortie partitionnée (`io.delete_partitions`), puis écrit ce qu'il a calculé. Sans cela, un jour qui avait des rejets ou des incidents et n'en a plus garderait son ancienne partition, puisque l'écriture dynamique ne touche que les partitions présentes dans le résultat. Côté Hive, `MSCK REPAIR TABLE … SYNC PARTITIONS` retire alors la partition disparue. Vérifié le 8 décembre : une partition de rejets plantée dans `audit/rejects/event_date=2026-02-28` a disparu après le rejeu du 28 février, et Hive est repassé de 1 à 0 partition (`audit_rejects HDFS=0 Hive=0 OK`).
- *Oral : « Relancer un jour remplace exactement ce jour, rejets et incidents compris, sans doublon ni effet sur les autres jours. »*

### Format
- Parquet compressé Snappy, seul format (les tables Hive sont déclarées `STORED AS PARQUET`) : lecture des seules colonnes utiles, compression ×3,75 malgré deux fois plus de colonnes, lu directement par Hive.

### Jointures
- Les 6 référentiels font moins de 4 Ko : jointures `broadcast`, sans shuffle des 900 000 événements. Jointure services sur (`app_id`, `endpoint`), déploiements sur `deployment_id`, budgets sur `team_id` (budget 2026 appliqué à toute la période, seul exercice fourni).

### Qualité : rejets et warnings
| Type | Règle | Vrai jeu (90 j) | Jeu de test |
|---|---|---:|---:|
| rejet | `corrupt_record` (type faux, ligne tronquée) | 0 | 2 |
| rejet | `missing_mandatory` | 0 | 2 |
| rejet | `invalid_event_ts` | 0 | 1 |
| rejet | `event_date_mismatch` | 0 | 1 |
| rejet | `invalid_status_code` | 0 | 1 |
| rejet | `negative_measure` | 0 | 1 |
| rejet | `unknown_app_id` | 0 | 1 |
| rejet | `duplicate_event_id` | 0 | 1 |
| warning | `warn_event_before_deploy` | **428 554 (47,6 %)** | 0 |
| warning | `warn_error_code_mismatch` | 49 600 (5,5 %) | 5 |
| warning | `warn_unknown_deployment` | 0 | 0 |
| warning | `warn_sla_flag_mismatch` | 0 | 0 |

- Le contrôle d'audit `deployed_at > event_ts` retrouve exactement le chiffre du profilage de la phase 0 (428 554). Par mois : **100 %** des événements de décembre 2025, 38,2 % de janvier 2026, 0 % de février 2026. Les déploiements du référentiel datent tous du 5 au 20 janvier 2026, mais les logs de décembre les citent déjà : le référentiel des déploiements ne couvre pas l'historique.
- Jeu de test qualité (`tests/datalake_test_qualite/`, CSV régénéré à chaque chargement par `tests/make_test_dataset.py` à partir du datalake fourni (aucune donnée de l'enseignant versionnée), chargé dans `/user/hadoop/datalake_test_qualite`) : 31 lignes, dont **21 valides et 10 rejets, exactement le résultat attendu**, chaque piège avec la bonne raison. La ligne brute est conservée pour les lignes corrompues (`raw_line`).
- *Oral : « Sur les vraies données, zéro rejet, mais un contrôle d'audit trouve que 47,6 % des logs citent un déploiement daté après eux. Pour prouver que les rejets fonctionnent, on a un jeu de test séparé, avec dix pièges et dix rejets. »*

### Détection d'incidents
- Fenêtres d'une heure par application : incident si au moins 20 événements et un taux d'erreurs 5xx ≥ 20 % ou un taux de dépassement SLA ≥ 50 % ; les fenêtres anormales consécutives sont fusionnées en un seul incident (durée = MTTR).
- Calibrage : sur 3 jours, la fenêtre d'1 h compte ~34 événements par application (15 min n'en compte que 9, trop peu pour un taux fiable) ; le taux 5xx médian est de 7 % et le 99e centile de 19 % ; pour le SLA, médiane 39 %, 99e centile 48 %. Les seuils sont donc placés juste au-dessus du 99e centile : on ne signale que les heures vraiment anormales.
- Identifiant déterministe `app_id#yyyyMMddHHmm` (début de l'incident) : relancer le job redonne les mêmes identifiants, et la clé commence par l'application (réutilisée telle quelle comme RowKey HBase).
- Gravité dérivée de la criticité de l'application (critical → P1 … low → P4). Chaque incident porte `hdfs_path` et `hive_partition` vers les événements détaillés.
- **Seuils paramétrables** sans toucher au code, par arguments du job (valeurs par défaut entre parenthèses) :

  | Argument | Rôle | Défaut |
  |---|---|---|
  | `--incident-window-minutes` | taille de la fenêtre d'analyse | 60 |
  | `--incident-min-events` | nombre minimal d'événements dans la fenêtre | 20 |
  | `--incident-error-rate` | seuil du taux de réponses 5xx | 0,20 |
  | `--incident-sla-rate` | seuil du taux de dépassement SLA | 0,50 |

  Exemple : `bash scripts/02_run_spark.sh --process-date 2026-01-15 --incident-error-rate 0.15`.
  Les seuils utilisés sont tracés à deux endroits : dans `parameters` du résumé JSON, et dans la colonne `thresholds` de chaque incident. On sait donc toujours avec quelle règle un incident a été produit.
- *Oral : « Les seuils sont des paramètres du job, calés juste au-dessus du 99e centile observé : on ne signale qu'environ 1 % des heures, et chaque incident garde la trace des seuils qui l'ont déclenché. »*
- *Oral (version courte) : « Un incident, c'est une heure où une application sort nettement de son comportement habituel ; les seuils sont calibrés sur la distribution observée, pas choisis au hasard. »*

### Indicateurs DORA (fil rouge)
- Fréquence de déploiement : 4 déploiements par application en 90 jours (0,31 par semaine).
- Taux d'échec des changements : part des déploiements suivis d'un incident dans les 24 h (de 0 % à 100 % selon l'application).
- MTTR : durée moyenne des incidents (60 à 69 minutes).
- Délai de mise en production (lead time) : non calculable, aucune date de commit dans les données.

### Audit d'exécution
- Chaque exécution écrit `audit/run_summary/<run_id>.json` (une ligne, lisible par Hive) : paramètres, identifiant de l'application YARN, dates trouvées et absentes, lignes lues, valides et rejetées par règle, warnings, chemins et nombre de fichiers écrits par sortie, temps par étape. En cas d'échec, le résumé est écrit avec `status: FAILED` et l'erreur.
- Exemple complet : `results/phase2/run_summary_90jours.json`.
- *Oral : « Pour expliquer une exécution, on ouvre un fichier JSON : ce qu'elle a lu, écarté, signalé et produit, et combien de temps chaque étape a pris. »*

### Ressources et performance
- 3 jours : 51 s ; 90 jours : 254 s (détail par étape dans `results/phase2/temps_execution.md`).
- Les données lues deux fois (contrôles puis enrichissement) sont mises en cache (`MEMORY_AND_DISK`).

**Limite Docker : un seul exécuteur.** Dans le conteneur, YARN ne dispose que de 2 Go et 2 vCPU au total (`yarn.nodemanager.resource.memory-mb=2048`, `cpu-vcores=2`). L'ApplicationMaster prend 512 Mo + 384 Mo de marge et 1 vCPU. Il reste de la place pour **un seul exécuteur** de 640 Mo + 384 Mo de marge, avec 1 cœur. Spark ne traite donc qu'**une tâche à la fois** : les 90 fichiers sont lus l'un après l'autre et toutes les étapes sont séquentielles. Le temps mesuré reflète cette contrainte, pas le coût réel du traitement.

**Ce qui change sur le cluster** (réglable sans toucher au code, par variables du script : `NUM_EXECUTORS=4 EXECUTOR_CORES=2 EXECUTOR_MEMORY=2g bash scripts/02_run_spark.sh ... --shuffle-partitions 24`) :

| Réglage | Docker | Cluster (proposition) | Pourquoi |
|---|---|---|---|
| Exécuteurs × cœurs | 1 × 1 = 1 tâche en parallèle | 4 × 2 = 8 tâches en parallèle | Les fichiers du jour sont lus et transformés en parallèle. |
| Mémoire par exécuteur | 640 Mo | 2 Go | Le cache et les agrégats (percentiles) restent en mémoire, sans débordement sur disque. |
| `--shuffle-partitions` | 8 | 16 à 24 (2 à 3 fois le nombre de cœurs) | Chaque cœur reçoit plusieurs tâches de taille raisonnable après un shuffle. |
| Fichiers en sortie | 1 par jour | toujours 1 par jour (`repartition("event_date")`) | Avec 50 000 événements par jour, un fichier fait environ 4,5 Mo de Parquet : l'écriture par une seule tâche par jour reste rapide, et le parallélisme se fait entre les jours. |
| Volume | 90 jours × 10 000 = 900 000 lignes | au moins 30 jours × 50 000 = 1 500 000 lignes | Volume minimal du sujet pour le cluster. |
| Temps attendu (estimation à vérifier) | 254 s mesurées | environ 1 min 30 à 2 min | 1,7 fois plus de lignes, mais 8 fois plus de parallélisme sur les étapes de calcul. Le démarrage fixe (~20 s) et les étapes séquentielles (écriture d'un fichier par jour, collecte des compteurs) limitent le gain. |

*Oral : « Dans Docker, YARN n'a que 2 Go : un seul exécuteur, une tâche à la fois. Le code ne change pas sur le cluster : on augmente le nombre d'exécuteurs et de partitions de shuffle au lancement, et on garde un fichier par jour en sortie. »*

## 4. Constats à reprendre dans l'analyse
- Disponibilité calculée (part sans 5xx) autour de 92 % pour toutes les applications, loin des objectifs de 99 % à 99,5 % : aucun jour ne respecte l'objectif.
- Taux de 5xx de 8 % et taux de dépassement SLA de 30 %, quasi identiques d'une application à l'autre et d'un jour à l'autre : signe de données synthétiques générées uniformément ; les incidents détectés sont donc surtout des fluctuations statistiques.
- Le taux d'échec des changements n'est pas interprétable causalement, puisque les erreurs ne dépendent pas des déploiements dans ces données.

## 5. Limites
- Doublons détectés seulement à l'intérieur d'une exécution (un `event_id` traité un autre jour, lors d'une autre exécution, n'est pas comparé).
- Les incidents sont calculés sur la plage traitée : un incident qui chevauche deux exécutions distinctes est coupé en deux.
- `dora_metrics` porte sur la plage de la dernière exécution (colonnes `period_start` et `period_end`).
- Budget 2026 appliqué à décembre 2025.
