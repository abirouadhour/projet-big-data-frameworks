# Projet 08 – Industrialisation du fil rouge DORA

Chaîne Big Data complète sur le jeu de données `datalake/` du cours
(Master 2 – Hadoop, Spark, Hive, HBase) :

- **HDFS** : Data Lake organisé en zones `raw`, `reference`, `processed`, `audit` ;
- **Spark** : lecture typée, contrôles qualité, enrichissement, indicateurs, détection d'incidents ;
- **Hive** : tables externes partitionnées sur les données brutes, les référentiels et les résultats ;
- **HBase** : accès rapides ciblés (incident, request_id, dernier statut, SLA récents) ;
- **Audit** : rejets, résumé d'exécution, traçabilité.

Sujet : <https://github.com/elomedah/big-data/tree/main/tp/08-dora-industrialisation>

Architecture et choix : [docs/05_architecture.md](docs/05_architecture.md) · Analyse des
indicateurs : [docs/06_analyse.md](docs/06_analyse.md).

## Groupe

| Membre | Rôle principal |
|---|---|
| _à compléter_ | |
| _à compléter_ | |
| _à compléter_ | |

## Organisation du dépôt

```text
.
├── README.md               # vue d'ensemble et exécution (ce fichier)
├── docs/                   # 00 plan, 01 HDFS, 02 Spark, 03 Hive, 04 HBase, 05 architecture, 06 analyse
├── scripts/                # 00 à 08 (une étape chacun) + run_all.sh (chaîne complète)
├── spark/
│   ├── jobs/               # points d'entrée spark-submit (pipeline, export HBase, analyse)
│   └── src/dora_pipeline/  # code réutilisable (schemas, io, quality, transforms, metrics, incidents, audit)
├── hive/                   # DDL des tables externes, réparation des partitions, requêtes q1 à q6
├── hbase/                  # création des tables, exemples get/scan
├── tests/                  # générateur du jeu de test qualité (lignes volontairement fausses)
├── results/                # traces d'exécution par phase (phase0 à phase5)
└── presentation/           # support et script de la démonstration (10 min)
```

Les données `datalake/` ne sont pas versionnées : elles sont fournies par l'enseignant.

## Relancer tout sur Docker, de A à Z

### Prérequis

- Docker Desktop (ou Docker Engine) avec l'environnement du TP 01 du cours :
  `tp/01-big-data-hadoop` (conteneur `tp-hadoop`, utilisateur `hadoop` ; Hadoop 3.3.6,
  Spark 3.5.8, Hive 4.0.1, HBase 2.5.15) ;
- le répertoire `datalake/` fourni (dans le dépôt du cours : `tp/08-dora-industrialisation/datalake`) ;
- ce dépôt, cloné à côté du dépôt du cours ;
- un shell bash sur la machine hôte (Linux, macOS ou Git Bash sous Windows). En PowerShell,
  l'équivalent de l'étape 2 est donné dans [docs/01_chargement_hdfs.md](docs/01_chargement_hdfs.md).

### Étapes

1. **Démarrer le conteneur** (dans `tp/01-big-data-hadoop`), puis vérifier les services :
   ```bash
   docker compose up -d
   docker exec -it --user hadoop tp-hadoop bash -lc "hdfs dfsadmin -safemode get; yarn node -list; echo status | hbase shell -n"
   ```
   Attendu : `Safe mode is OFF`, 1 nœud YARN `RUNNING`, `1 active master, 1 servers`.

2. **Copier les données et le projet dans le conteneur** (depuis la racine de ce dépôt) :
   ```bash
   bash scripts/00_copy_to_container.sh <chemin/vers/datalake>
   ```
   Résultat : `/home/hadoop/datalake` et `/home/hadoop/projet08` dans le conteneur.

3. **Tout lancer en une commande** (10 min 35 mesurées le 8 décembre 2026, trace : `results/phase5/run_all.txt`) :
   ```bash
   docker exec -it --user hadoop tp-hadoop bash /home/hadoop/projet08/scripts/run_all.sh
   ```
   `run_all.sh` enchaîne les étapes ci-dessous et affiche la durée de chacune. Il s'arrête à la
   première erreur. Chaque étape peut aussi être lancée seule (tableau suivant).

| # | Étape | Commande (dans le conteneur : `docker exec -it --user hadoop tp-hadoop bash …`) | Durée | Résultat attendu | Doc |
|---|---|---|---:|---|---|
| 1 | Chargement HDFS | `scripts/01_load_hdfs.sh` | ~1 min | `raw/` 90 fichiers, 306 867 228 octets ; MD5 et fsck OK ; snapshot `chargement_initial`. Relancé : vérification seule | [01](docs/01_chargement_hdfs.md) |
| 2 | Pipeline Spark | `scripts/02_run_spark.sh --start-date 2025-12-01 --end-date 2026-02-28` | ~4 min | 900 000 événements valides, 0 rejet, 466 incidents, 1 fichier par partition, `audit/run_summary/<run_id>.json` | [02](docs/02_spark.md) |
| 3 | Base Hive | `scripts/04_create_hive.sh` | ~1 min | base `dora_p08`, 15 tables externes, partitions Hive = dossiers HDFS (`OK`) | [03](docs/03_hive.md) |
| 4 | Requêtes Hive | `scripts/05_hive_queries.sh` | ~2 min 30 | `results/phase3/q1..q6*.txt` (volume par jour, erreurs, SLA, équipes, EXPLAIN, filtres) | [03](docs/03_hive.md) |
| 5 | Chargement HBase | `scripts/06_load_hbase.sh` | ~2 min | 3 tables : 466 / 70 000 / 70 000 lignes, contrôle `OK` (TSV = HBase) | [04](docs/04_hbase.md) |
| 6 | Accès HBase | `scripts/07_hbase_access.sh` | ~10 s | 5 cas d'accès en quelques millisecondes, `results/phase4/acces_hbase.txt` | [04](docs/04_hbase.md) |
| 7 | Indicateurs d'analyse | `scripts/08_analyse.sh` | ~1 min | `results/phase5/indicateurs_analyse.txt` (19 sections) | [06](docs/06_analyse.md) |

Les traces produites dans le conteneur sont sous `/home/hadoop/projet08/results/`. Pour les
rapatrier : `docker cp tp-hadoop:/home/hadoop/projet08/results/. results/`.

**Preuve des rejets** (facultatif) : les vraies données n'ont aucune ligne invalide. Un jeu de
test séparé, généré à partir du datalake fourni, contient 10 lignes piégées. Il est chargé dans
`/user/hadoop/datalake_test_qualite`, jamais dans le vrai Data Lake :
```bash
docker exec -it --user hadoop tp-hadoop bash /home/hadoop/projet08/scripts/03_load_test_qualite.sh
docker exec -it --user hadoop -e BASE_PATH=/user/hadoop/datalake_test_qualite tp-hadoop bash /home/hadoop/projet08/scripts/02_run_spark.sh --process-date 2026-03-01
docker exec -it --user hadoop -e DB=dora_p08_test -e BASE_PATH=/user/hadoop/datalake_test_qualite tp-hadoop bash /home/hadoop/projet08/scripts/04_create_hive.sh
```
Attendu : 31 lignes lues, 21 valides, 10 rejets, chacun avec sa raison (`audit/rejects`).

**Vérifier que `raw/` n'a pas bougé**, à tout moment :
```bash
docker exec -it --user hadoop tp-hadoop bash -lc "hdfs dfs -count /user/hadoop/datalake/raw; hdfs snapshotDiff /user/hadoop/datalake/raw chargement_initial ."
```
Attendu : `97  90  306867228` et aucune différence.

### Interfaces web (Docker)

| Service | URL |
|---|---|
| HDFS NameNode | <http://localhost:9870> |
| YARN ResourceManager | <http://localhost:8088> |
| Spark History Server | <http://localhost:18080> |
| HiveServer2 | <http://localhost:10002> |
| HBase Master | <http://localhost:16010> |

### En cas de problème

| Symptôme | Diagnostic | Correction |
|---|---|---|
| Un service ne répond pas | `docker compose logs`, `jps` dans le conteneur | `docker compose restart`, puis relancer l'étape |
| `Safe mode is ON` | `hdfs dfsadmin -report` (DataNode vivant ? disque ?) | attendre la sortie du safemode ; sinon `hdfs dfsadmin -safemode leave` après diagnostic |
| Job Spark en attente (`ACCEPTED`) | `yarn application -list` : un autre job occupe les 2 Go | attendre ou `yarn application -kill <id>` du job bloqué |
| beeline : *connection reset* | l'URL doit contenir `auth=noSasl` dans ce conteneur | `jdbc:hive2://localhost:10000/default;auth=noSasl` |
| Tables HBase vides après un redémarrage | `echo "count 'dora_p08:app_events'" \| hbase shell -n` | relancer `scripts/06_load_hbase.sh` |

## Relancer sur le cluster

Le code est le même ; seuls les chemins, l'URL Hive et les ressources de lancement changent.
Tous les scripts lisent ces variables d'environnement :

| Variable | Docker (défaut) | Cluster |
|---|---|---|
| `BASE_PATH` | `/user/$(whoami)/datalake` | idem : `/user/<compte>/datalake` (défaut correct si on lance avec le compte étudiant) |
| `HIVE_URL` | `jdbc:hive2://localhost:10000/default;auth=noSasl` | URL JDBC du HiveServer2 du cluster, par exemple `jdbc:hive2://<serveur>:10000/default` |
| `NUM_EXECUTORS`, `EXECUTOR_CORES`, `EXECUTOR_MEMORY` | `1`, `1`, `640m` | par exemple `4`, `2`, `2g` |
| `SPARK_EXTRA_ARGS` (pour `run_all.sh`) | vide | `--shuffle-partitions 24` |
| `START_DATE`, `END_DATE` (pour `run_all.sh`) | `2025-12-01`, `2026-02-28` | les dates du jeu cluster (au moins 30 jours de 50 000 événements) |

1. Copier le jeu de données du cluster et ce dépôt sur la passerelle (`scp` ou `git clone`) :
   `~/datalake` et `~/projet08`.
2. Charger HDFS (même script, chemins en arguments) :
   ```bash
   bash ~/projet08/scripts/01_load_hdfs.sh ~/datalake /user/<compte>/datalake
   ```
3. Lancer la chaîne :
   ```bash
   cd ~/projet08
   NUM_EXECUTORS=4 EXECUTOR_CORES=2 EXECUTOR_MEMORY=2g SPARK_EXTRA_ARGS="--shuffle-partitions 24" \
   HIVE_URL='jdbc:hive2://<serveur>:10000/default' \
   START_DATE=<premier jour> END_DATE=<dernier jour> \
   bash scripts/run_all.sh
   ```
4. Points d'attention sur le cluster :
   - les requêtes `hive/queries/q*.sql` commencent par des réglages propres au conteneur
     (mode local, `hive.auto.convert.join=false`) ; sur le cluster, on peut retirer ces lignes
     (expliqué dans [docs/03_hive.md](docs/03_hive.md), section 7). `HiveInputFormat` reste utile ;
   - HBase : le namespace `dora_p08` doit pouvoir être créé par le compte étudiant ; sinon,
     demander un namespace ou adapter le préfixe dans `hbase/*.hbase` et `scripts/06_load_hbase.sh` ;
   - le chargement HBase exporte toujours les 7 derniers jours (`HBASE_DAYS` pour en changer) ;
   - les identifiants de connexion au cluster ne sont jamais écrits dans le dépôt.

## Résultats et documentation

| Phase | Contenu | Traces | Documentation |
|---|---|---|---|
| 0 | environnement, profilage des données, plan | `results/phase0/` | [00_phase0_plan_et_choix.md](docs/00_phase0_plan_et_choix.md) |
| 1 | chargement HDFS, protection de `raw/` | `results/phase1/` | [01_chargement_hdfs.md](docs/01_chargement_hdfs.md) |
| 2 | pipeline Spark, qualité, incidents, audit | `results/phase2/` | [02_spark.md](docs/02_spark.md) |
| 3 | Hive : tables externes, partitions, requêtes | `results/phase3/` | [03_hive.md](docs/03_hive.md) |
| 4 | HBase : modèle, chargement, accès | `results/phase4/` | [04_hbase.md](docs/04_hbase.md) |
| 5 | architecture, limites, analyse, chaîne complète | `results/phase5/` | [05_architecture.md](docs/05_architecture.md), [06_analyse.md](docs/06_analyse.md) |

État d'avancement et décisions validées : [docs/ETAT_AVANCEMENT.md](docs/ETAT_AVANCEMENT.md).
