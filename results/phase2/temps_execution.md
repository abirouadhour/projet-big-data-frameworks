# Temps d'exécution du pipeline Spark (Docker, 7 décembre 2026)

Environnement : conteneur tp-hadoop, YARN limité à 2 Go / 2 vCPU ; 1 exécuteur
(640 Mo, 1 cœur) + ApplicationMaster ; driver en mode client (1 Go) ;
`spark.sql.shuffle.partitions=8` ; sortie Parquet Snappy.

| Exécution | Lignes lues | Durée job (résumé JSON) | Durée totale spark-submit | Débit job |
|---|---:|---:|---:|---:|
| 3 jours (2026-01-14 → 16) | 30 000 | 28 s | 51 s | ~1 070 lignes/s |
| 90 jours (2025-12-01 → 2026-02-28) | 900 000 | 239 s | 254 s | ~3 770 lignes/s |
| Jeu de test qualité (1 jour, 31 lignes) | 31 | 25 s | 40 s | – |

Le premier chiffre de la durée totale inclut ~15 à 20 s de démarrage fixe
(session Spark, allocation des conteneurs YARN) : sur 3 jours, ce coût fixe
domine ; sur 90 jours, il devient négligeable (débit x3,5).

## Répartition par étape (90 jours, secondes)

| Étape | Secondes | Commentaire |
|---|---:|---|
| read | 7,8 | listing des 90 partitions + 6 référentiels (count) |
| quality | 29,8 | lecture CSV typée, règles, fenêtre de déduplication (shuffle sur event_id), mise en cache |
| enrich | 22,0 | 5 jointures broadcast + calcul des warnings (mise en cache) |
| write_events | 41,9 | repartition par event_date + tri app_id/horodatage + écriture Parquet |
| metrics | 65,8 | 2 agrégations dont 3 percentile_approx par application et par jour |
| incidents | 36,1 | fenêtres d'une heure, fusion des fenêtres consécutives, DORA |
| quality_daily | 33,7 | agrégats des contrôles au format long |
| collect_stats | 1,6 | comptage des fichiers écrits (API HDFS) |

Pistes si le volume augmentait (cluster) : plus d'exécuteurs et de cœurs
(le job est limité ici à une tâche à la fois), shuffle partitions proportionnel
au volume, et regrouper les agrégats calculés sur le même cache.
