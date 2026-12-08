# Phase 4 – HBase : accès rapides ciblés

Date : 8 décembre 2026. Environnement : conteneur `tp-hadoop`, HBase 2.5.15 (1 master, 1 RegionServer).

HBase ne reçoit **pas** une copie du Data Lake. Il sert uniquement les accès « à la clé »
du sujet, en quelques millisecondes. L'historique complet reste dans HDFS (Parquet) et
s'interroge avec Hive.

*« HDFS et Hive répondent aux questions d'analyse sur tout l'historique ; HBase répond en
quelques millisecondes à des questions précises sur une clé, sur une fenêtre courte. »*

## 1. Les cinq cas d'accès et la table qui les sert

| Cas d'accès du sujet | Table | Opération HBase | Résultat du test | Temps (`Took`) |
|---|---|---|---|---|
| 1. Incident par identifiant | `incidents` | `get` sur le premier incident de l'application, lu dans la table (`payment-api#202512071800` ; tout identifiant marche, par exemple `payment-api#202602201300`) | 1 ligne, 14 colonnes | 0,05 s |
| 1 bis. Incidents d'une application | `incidents` | `scan` `ROWPREFIXFILTER => 'payment-api#'` | 37 lignes (Hive : 37) | 0,11 s |
| 2. Dernier statut d'une application | `app_events` | `scan` préfixe + `LIMIT => 1` | 2026-02-28 23:55:22, statut 200 (Hive : même événement) | 0,012 s |
| 3. Événements d'une appli sur une courte période | `app_events` | `scan` `STARTROW` / `STOPROW` sur les 10 dernières minutes connues (28/02, 23:45:22 → 23:55:22) | 5 lignes (Hive : 5) | 0,012 s |
| 4. Recherche par `request_id` | `request_index` puis `app_events` | `get` sur la clé inversée, puis `get` sur la ligne pointée | `request_id` du dernier événement, lu dans la table : `req-20260228-00003773` → clé `payment-api#79739771764477#…`, jour 2026-02-28, puis l'événement (23:55:22, statut 200) | 0,012 s + 0,009 s |
| 5. Dépassements SLA récents | `app_events` | `scan` préfixe + `SingleColumnValueFilter` sur `d:sla_breach` + `LIMIT => 5` | les 5 derniers dépassements de payment-api (de 23:48:47 à 23:20:35) | 0,021 s |

Trace complète, avec chaque commande : [results/phase4/acces_hbase.txt](../results/phase4/acces_hbase.txt)
(produite par `run_all.sh` le 8 décembre 2026). Les clés interrogées ne sont pas écrites en dur :
le script lit dans les tables le premier incident, le dernier événement et son `request_id` de
l'application `DEMO_APP` (défaut `payment-api`), dans le namespace `HBASE_NS` (défaut `dora_p08`).
Il fonctionne donc tel quel sur le jeu du cluster. Une erreur du shell arrête `07_hbase_access.sh`.
Le recoupement Hive (même filtre sur `events_enriched` et `incidents`) donne les mêmes chiffres.

*« Chaque accès est un `get` ou un `scan` borné par un préfixe ou par STARTROW/STOPROW :
HBase ne lit que la plage de clés demandée, c'est pour ça qu'on reste sous 50 ms. »*

## 2. Modèle de données

Namespace `dora_p08`, 3 tables, **une seule famille `d`** par table
(`VERSIONS => 1`, `COMPRESSION => 'SNAPPY'`, `BLOOMFILTER => 'ROW'`).

| Table | RowKey | Contenu (famille `d`) | Lignes | Pré-découpage |
|---|---|---|---|---|
| `incidents` | `incident_id` = `<app_id>#<début de fenêtre yyyyMMddHHmm>` | app_id, severity, start_ts, end_ts, duration_minutes, detection_rule, event_count, server_error_rate, sla_breach_rate, top_error_code, deployment_id, thresholds | 466 (tous les incidents) | 11 coupures sur les noms d'application |
| `app_events` | `<app_id>#<99999999999999 − yyyyMMddHHmmss>#<event_id>` | event_id, event_ts, status_code, severity, endpoint, response_time_ms, sla_ms, sla_breach, error_code, deployment_id, request_id | 70 000 (7 derniers jours sur 900 000, soit 7,8 %) | 11 coupures sur les noms d'application → 12 régions d'environ 5 800 lignes |
| `request_index` | `request_id` inversé (`req-20260228-00003773` → `37730000-82206202-qer`) | **app_events_key** (pointeur), event_date, hdfs_path : 3 colonnes, aucune donnée de l'événement | 70 000 | 9 coupures sur le premier chiffre (`1` … `9`) |

Toutes les lignes portent aussi `d:hdfs_path` et `d:hive_partition` (voir § 4).

Pourquoi ces choix, avec la phrase à dire à l'oral :

- **Trois tables pour cinq accès.** Dernier statut, période courte et SLA récents lisent tous
  les événements récents d'une application : une seule table dont la clé met le plus récent
  en premier les sert tous les trois.
  *« Une table HBase se conçoit à partir des accès, pas des données : chaque clé commence par
  ce que l'on cherche. »*
- **Une seule famille courte `d`.** Une famille correspond à des fichiers HFile séparés ; on
  n'en ajoute que pour des colonnes lues séparément, ce qui n'est pas le cas ici. Le nom
  court évite de répéter des octets dans chaque cellule.
  *« Une famille par table, avec un nom d'une lettre, parce que HBase stocke le nom de la
  famille dans chaque cellule. »*
- **Aucune RowKey ne commence par la date.** Les clés commencent par l'application (12
  préfixes) ou par la fin du `request_id`, qui varie le plus. Une clé qui commencerait par la
  date enverrait toutes les écritures du jour sur la même région (*hotspotting*).
  *« Une clé qui commence par la date concentre toutes les écritures sur une région ; nous
  mettons d'abord l'application, et la date ensuite. »*
- **Horodatage inversé** (`99999999999999 − yyyyMMddHHmmss`). HBase trie les clés par ordre
  croissant : le plus récent sort en premier, donc « dernier statut » = `LIMIT => 1`.
  *« Avec l'horodatage inversé, le dernier statut est la première ligne du préfixe : on lit une
  ligne au lieu de toute la journée. »*
- **`request_id` inversé.** Les `request_id` commencent par `req-AAAAMMJJ-`, identique pour
  10 000 requêtes de la journée. Inversé, c'est le compteur qui passe devant : les clés se
  répartissent sur 10 plages, d'où les coupures `1` à `9`.
  *« On inverse le request_id pour que la partie qui change le plus soit en tête de clé. »*
- **`request_index` est un index secondaire minimal.** On ne connaît pas l'application quand
  on cherche une requête : il faut une table dont la clé est le `request_id`. Elle ne stocke
  que trois colonnes : la clé de l'événement dans `app_events` (`app_events_key`), le jour
  (`event_date`) et le chemin de la partition HDFS (`hdfs_path`). Le `request_id` n'est pas
  recopié en colonne (il est déjà dans la clé, à l'envers) ; ni l'application (elle est en tête
  de `app_events_key`), ni le statut, ni l'horodatage : ils restent dans `app_events`, la seule
  table qui décrit l'événement. Résultat : 6,0 Mo au lieu de 10,8 Mo pour la version qui
  recopiait 5 colonnes, et une seule source de vérité.
  *« La table request_index est un index, pas une copie : elle répond « où est cet événement ? »
  avec sa clé, son jour et sa partition HDFS ; le contenu, on le lit une seule fois, dans
  app_events. Il n'y a donc aucune donnée dupliquée à maintenir cohérente. »*
- **`VERSIONS => 1`.** Une ligne d'événement ne change pas ; l'historique est dans HDFS.
- **`BLOOMFILTER => 'ROW'`** : un `get` saute les fichiers HFile qui ne contiennent pas la clé.
  **`SNAPPY`** : compression rapide, testée dans le conteneur (`CompressionTest` : SUCCESS).
- **Pré-découpage (`SPLITS`).** Les tables naissent avec 12 (ou 10) régions au lieu d'une
  seule, donc le chargement est réparti dès le départ (`list_regions` dans
  [volumes_et_controles.txt](../results/phase4/volumes_et_controles.txt) : 12 régions pour
  `app_events`, environ 5 800 lignes chacune).
  *« On pré-découpe sur les préfixes réels des clés pour que le chargement ne passe pas par
  une seule région qui se découpe ensuite. »*

## 3. Chargement (rejouable)

```bash
docker exec -it --user hadoop tp-hadoop bash /home/hadoop/projet08/scripts/06_load_hbase.sh   # ~2 min 45
docker exec -it --user hadoop tp-hadoop bash /home/hadoop/projet08/scripts/07_hbase_access.sh # les 5 cas d'accès
```

`scripts/06_load_hbase.sh` enchaîne quatre étapes :

1. **Export Spark** ([spark/jobs/hbase_export_job.py](../spark/jobs/hbase_export_job.py),
   spark-submit sur YARN comme au TP 05). Il lit `processed/events_enriched` (seulement les 7
   dernières partitions `event_date`) et `processed/incidents`, puis écrit un fichier TSV par
   table dans `processed/hbase_export/<table>/`. Première colonne : la RowKey ; les valeurs
   absentes sont laissées vides. Le job refuse d'écrire sous `raw/` (`assert_not_raw`) et
   vérifie qu'aucun `request_id` n'est en double dans la fenêtre (0).
2. **Tables** : `hbase shell -n hbase/01_create_tables.hbase`. Crée le namespace et les tables,
   ou les vide avec `truncate_preserve` si elles existent (le pré-découpage est conservé).
3. **ImportTsv** (job MapReduce, méthode du TP 07), avec
   `-Dimporttsv.skip.empty.columns=true` pour ne pas créer de cellules vides.
4. **Contrôle** : le nombre de lignes HBase (`count`) est comparé au nombre de lignes TSV. Un échec
   d'ImportTsv, une ligne refusée (`Bad Lines`) ou un écart de comptage arrête le script (code retour 1).

Variables : `HBASE_NS` (namespace, un par compte sur un cluster partagé), `HBASE_DAYS`,
`HBASE_COMPRESSION`. Les points de pré-découpage sont lus dans le référentiel `applications`.

Résultat du 8 décembre 2026 ([chargement_hbase.log](../results/phase4/chargement_hbase.log)) :

| Table | TSV exporté | ImportTsv (map output, bad lines) | `count` HBase | Contrôle |
|---|---|---|---|---|
| incidents | 466 | 466, 0 | 466 | OK |
| app_events | 70 000 | 70 000, 0 | 70 000 | OK |
| request_index | 70 000 | 70 000, 0 | 70 000 | OK |

Le script a été lancé deux fois. La première fois, il a créé `incidents` puis a échoué sur
`app_events` : la commande `create` du shell vide le dictionnaire de famille qu'on lui passe,
ce qui est corrigé par `FAMILY.dup`. La deuxième fois, il a vidé `incidents` et créé les deux
autres tables. La troisième fois, après l'allègement de `request_index`, il a vidé les trois
tables et les a rechargées en 1 min 57. Il a été relancé une quatrième fois dans `run_all.sh` le
8 décembre au soir (2 min 47, mêmes comptes) : c'est la preuve qu'il est rejouable. Le contrôle
final montre que `raw/` n'a pas bougé (97 / 90 / 306 867 228 et `snapshotDiff` vide).

Volumes après `flush` : `app_events` 11,9 Mo, `request_index` 6,0 Mo et `incidents` 125 Ko,
compressés en Snappy. L'export TSV correspondant pèse 21,6 Mo, 11,3 Mo et 156 Ko.

*« Le chargement suit le TP 07 : Spark prépare un TSV dont la première colonne est la
RowKey, ImportTsv l'écrit dans HBase, et on vérifie que les comptes sont égaux. »*

## 4. Lien avec HDFS et Hive

Chaque ligne HBase garde la trace de sa source :

```text
d:hdfs_path       /user/hadoop/datalake/processed/events_enriched/event_date=2026-02-28
d:hive_partition  dora_p08.events_enriched / event_date='2026-02-28'
```

Pour un incident, ces colonnes désignent la partition du jour de début de l'incident. Le
parcours type pour l'oral :

1. HBase donne la réponse rapide, par exemple un incident de payment-api le 20 février à 13 h ;
2. on lit `d:hive_partition` dans la ligne ;
3. on lance une requête Hive filtrée sur cette partition pour obtenir le détail (tous les
   événements de la fenêtre, le déploiement, etc.).

*« HBase dit où regarder, Hive donne le détail : chaque ligne HBase porte le chemin HDFS et la
partition Hive d'où elle vient. »*

## 5. Fenêtre de 7 jours et TTL

La fenêtre de 7 jours est gérée **par le script de chargement**. Il prend les 7 dernières
partitions présentes dans `events_enriched` (2026-02-22 à 2026-02-28) et recharge les tables
à l'identique à chaque exécution. Pour changer la fenêtre : `HBASE_DAYS=3 bash
scripts/06_load_hbase.sh`, ou `--days` / `--end-date` sur le job Spark.

**Aucun TTL n'est appliqué sur nos tables** (`describe` affiche `TTL => 'FOREVER'`). En
production, la purge automatique se ferait ainsi :

```ruby
alter 'dora_p08:app_events',    { NAME => 'd', TTL => 604800 }   # 7 jours, en secondes
alter 'dora_p08:request_index', { NAME => 'd', TTL => 604800 }
```

Nous ne l'appliquons pas parce que le TTL se compte à partir du **timestamp de la cellule**,
c'est-à-dire l'heure du chargement (ici décembre 2026), et non de la date de l'événement. Les
données vont de décembre 2025 à février 2026. Un TTL n'aurait donc aucun effet tant que les
cellules ont moins de 7 jours, puis effacerait la table entière d'un coup, au milieu de la démo
ou de la correction. On pourrait forcer le timestamp de la cellule à la date de l'événement,
mais toutes les lignes de février seraient alors expirées dès le chargement. La table
`incidents` garde tous les incidents (466 lignes) et n'a pas besoin de TTL.

*« En production on mettrait un TTL de 7 jours sur app_events et request_index pour que HBase
purge tout seul ; ici les données datent de février, donc nous gérons la fenêtre dans le script
de chargement, qui est rejouable, et nous montrons la commande alter que l'on passerait en
production. »*

## 6. Limites

- **Au-delà de 7 jours, c'est Hive.** Un événement plus ancien n'est pas dans HBase ; la
  réponse vient de `dora_p08.events_enriched` filtrée par `event_date` et `app_id`. C'est plus
  lent (job MapReduce, plusieurs secondes) mais complet.
- **Accès uniquement par la clé.** Il n'y a pas d'index secondaire natif. Une recherche sur une
  autre colonne (par exemple tous les `HTTP_500` d'une équipe) est un parcours complet : c'est
  une question pour Hive, pas pour HBase.
- **Le filtre SLA lit la fenêtre de l'application.** `SingleColumnValueFilter` s'applique côté
  RegionServer après lecture des lignes du préfixe. La requête reste rapide grâce à `LIMIT`,
  mais « tous les SLA de toutes les applications » demande 12 scans, un par préfixe.
  Une table dédiée aux dépassements serait l'étape suivante si cet accès devenait fréquent.
- **Index maintenu à la main.** `request_index` et `app_events` sont chargés par le même
  script, depuis le même export, donc ils restent cohérents. Dans un chargement continu, il
  faudrait écrire les deux dans le même traitement.
- **Chargement par lot.** La table est rechargée en entier (environ 2 min) ; elle n'est pas
  alimentée en continu. En temps réel, on écrirait avec des `put` depuis un flux.
- **Un seul RegionServer dans Docker.** Le pré-découpage montre l'intention, mais les 12
  régions sont sur la même machine : la répartition réelle n'existe que sur un cluster.
- **Temps mesurés à froid ou à chaud.** Le premier `get` (0,42 s) comprend l'ouverture de la
  connexion et la recherche de la région ; les suivants tombent entre 6 et 110 ms (le scan des 37 incidents
  est le plus long, car il renvoie le plus de lignes).

*« HBase ne remplace ni HDFS ni Hive : il ne connaît que 7 jours et que ses clés, et c'est
justement ce qui le rend rapide. »*

## 7. Fichiers

| Fichier | Rôle |
|---|---|
| [spark/jobs/hbase_export_job.py](../spark/jobs/hbase_export_job.py) | export TSV des 3 tables (fenêtre de N jours) |
| [hbase/01_create_tables.hbase](../hbase/01_create_tables.hbase) | namespace, tables, familles, pré-découpage (rejouable) |
| [hbase/02_access_examples.hbase](../hbase/02_access_examples.hbase) | les 5 cas d'accès en `get` / `scan` |
| [scripts/06_load_hbase.sh](../scripts/06_load_hbase.sh) | export, tables, ImportTsv, contrôle des comptes |
| [scripts/07_hbase_access.sh](../scripts/07_hbase_access.sh) | lance les accès et range la trace |
| [results/phase4/](../results/phase4/) | `chargement_hbase.log`, `acces_hbase.txt`, `volumes_et_controles.txt` |
