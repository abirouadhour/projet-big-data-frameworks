"""Lectures, écritures et accès HDFS.

Règles appliquées ici :
- on ne lit que les dossiers de partition des dates demandées (élagage dès la lecture) ;
- on n'écrit jamais sous la zone raw/ (garde-fou ``assert_not_raw``) ;
- une partition de sortie = un fichier (repartition sur la colonne de partition) ;
- rejeu exact : relancer une date supprime puis réécrit cette seule date, dans
  chaque sortie partitionnée (rejets et incidents compris, même s'il n'y en a plus).
"""
from datetime import date, timedelta

from pyspark.sql import functions as F

from dora_pipeline.schemas import CORRUPT_COL, LOG_SCHEMA, REFERENCE_SCHEMAS

LOGS_DIR = "raw/application_logs"


# --------------------------------------------------------------------------- HDFS
def _fs(spark, path):
    jvm = spark._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    return hpath.getFileSystem(spark._jsc.hadoopConfiguration()), hpath


def hdfs_exists(spark, path):
    fs, hpath = _fs(spark, path)
    return fs.exists(hpath)


def hdfs_write_text(spark, path, text):
    """Écrit un petit fichier texte (résumé JSON) en un seul fichier HDFS."""
    assert_not_raw(path)
    fs, hpath = _fs(spark, path)
    out = fs.create(hpath, True)
    try:
        out.write(bytearray(text.encode("utf-8")))
    finally:
        out.close()


def hdfs_partition_stats(spark, path, partitions=None):
    """Nombre de fichiers de données et octets par dossier de partition.

    ``partitions`` limite le comptage aux partitions écrites par l'exécution.
    """
    fs, hpath = _fs(spark, path)
    stats = {}
    if not fs.exists(hpath):
        return stats
    for status in fs.listStatus(hpath):
        name = status.getPath().getName()
        if not status.isDirectory() or "=" not in name:
            continue
        if partitions is not None and name.split("=", 1)[1] not in partitions:
            continue
        files, size = 0, 0
        for f in fs.listStatus(status.getPath()):
            fname = f.getPath().getName()
            if f.isFile() and not fname.startswith(("_", ".")):
                files += 1
                size += f.getLen()
        stats[name] = {"files": files, "bytes": size}
    return stats


def hdfs_dir_stats(spark, path):
    """Fichiers de données et octets d'un dossier non partitionné."""
    fs, hpath = _fs(spark, path)
    files, size = 0, 0
    if fs.exists(hpath):
        for f in fs.listStatus(hpath):
            if f.isFile() and not f.getPath().getName().startswith(("_", ".")):
                files += 1
                size += f.getLen()
    return {"files": files, "bytes": size}


def assert_not_raw(path):
    """Garde-fou : aucune écriture n'est autorisée dans la zone raw/."""
    normalized = "/" + path.strip("/") + "/"
    if "/raw/" in normalized:
        raise ValueError(f"Écriture interdite dans la zone raw/ : {path}")


# ---------------------------------------------------------------------- lectures
def date_range(start, end):
    d0, d1 = date.fromisoformat(start), date.fromisoformat(end)
    if d1 < d0:
        raise ValueError(f"Plage de dates invalide : {start} > {end}")
    return [(d0 + timedelta(days=i)).isoformat() for i in range((d1 - d0).days + 1)]


def partition_path(base_path, day):
    y, m, d = day.split("-")
    return f"{base_path}/{LOGS_DIR}/year={y}/month={m}/day={d}"


def read_logs(spark, base_path, days):
    """Lit les seules partitions des dates demandées.

    Retourne (DataFrame, dates_trouvées, dates_absentes). Les colonnes de
    partition year/month/day sont restituées en chaînes grâce à ``basePath``
    (l'inférence de type des partitions est désactivée dans le job).
    """
    found, missing = [], []
    for day in days:
        (found if hdfs_exists(spark, partition_path(base_path, day)) else missing).append(day)
    if not found:
        raise FileNotFoundError(f"Aucune partition de logs trouvée pour {days[0]} .. {days[-1]}")

    df = (
        spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_COL)
        .option("basePath", f"{base_path}/{LOGS_DIR}")
        .schema(LOG_SCHEMA)
        .csv([partition_path(base_path, d) for d in found])
        .withColumn("source_file", F.input_file_name())
        .withColumn("partition_date", F.concat_ws("-", "year", "month", "day"))
    )
    return df, found, missing


def read_references(spark, base_path):
    """Lit les six référentiels avec leur schéma explicite."""
    refs = {}
    for name, schema in REFERENCE_SCHEMAS.items():
        refs[name] = (
            spark.read
            .option("header", True)
            .option("mode", "FAILFAST")   # un référentiel faux doit arrêter le job
            .schema(schema)
            .csv(f"{base_path}/reference/{name}")
        )
    refs["deployments"] = refs["deployments"].withColumn(
        "deployed_at", F.to_timestamp("deployed_at", "yyyy-MM-dd'T'HH:mm:ss")
    )
    return refs


# ---------------------------------------------------------------------- écritures
def delete_partitions(spark, path, days, partition_col="event_date"):
    """Supprime les dossiers <partition_col>=<jour> des jours traités (s'ils existent).

    Nécessaire pour un rejeu exact : la réécriture dynamique ne remplace que les
    partitions présentes dans le DataFrame. Un jour qui avait des rejets (ou des
    incidents) et n'en a plus garderait sinon son ancienne partition.
    """
    assert_not_raw(path)
    fs, _ = _fs(spark, path)
    jvm = spark._jvm
    for day in days:
        part = jvm.org.apache.hadoop.fs.Path(f"{path}/{partition_col}={day}")
        if fs.exists(part):
            fs.delete(part, True)


def write_partitioned(df, path, output_format, days, partition_col="event_date", sort_cols=()):
    """Remplace exactement les partitions des jours traités : un fichier par partition.

    Les dossiers des jours traités sont d'abord supprimés, puis les partitions
    présentes dans ``df`` sont écrites (un jour sans ligne n'a donc plus de dossier).
    Les autres jours ne sont jamais touchés.
    """
    assert_not_raw(path)
    delete_partitions(df.sparkSession, path, days, partition_col)
    out = df.repartition(partition_col)
    if sort_cols:
        out = out.sortWithinPartitions(partition_col, *sort_cols)
    (
        out.write
        .mode("overwrite")                 # + partitionOverwriteMode=dynamic dans le job
        .partitionBy(partition_col)
        .format(output_format)
        .save(path)
    )


def write_single(df, path, output_format):
    """Petite table non partitionnée : un seul fichier, remplacé à chaque exécution."""
    assert_not_raw(path)
    df.coalesce(1).write.mode("overwrite").format(output_format).save(path)
