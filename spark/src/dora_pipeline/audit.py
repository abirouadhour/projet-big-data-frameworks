"""Résumé d'exécution : ce que le job a lu, écarté, signalé et produit.

Le résumé est écrit en JSON (une ligne, lisible par Hive avec JsonSerDe) dans
``audit/run_summary/<run_id>.json`` et affiché en clair à la fin du job.
"""
import json
import time
from contextlib import contextmanager
from datetime import datetime, timezone


class RunAudit:
    def __init__(self, spark, params):
        now = datetime.now(timezone.utc)
        self.started = time.time()
        self.run_id = now.strftime("%Y%m%dT%H%M%SZ") + "_" + params["start_date"].replace("-", "") + "_" + params["end_date"].replace("-", "")
        self.summary = {
            "run_id": self.run_id,
            "status": "RUNNING",
            "started_at_utc": now.isoformat(timespec="seconds"),
            "spark": {
                "application_id": spark.sparkContext.applicationId,
                "application_name": spark.sparkContext.appName,
                "spark_version": spark.version,
                "master": spark.sparkContext.master,
                "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
                "partition_overwrite_mode": spark.conf.get("spark.sql.sources.partitionOverwriteMode"),
            },
            "parameters": params,
            "input": {},
            "quality": {},
            "outputs": {},
            "results": {},
            "step_seconds": {},
        }

    @contextmanager
    def step(self, name):
        t0 = time.time()
        try:
            yield
        finally:  # durée notée aussi pour l'étape qui échoue (résumé FAILED)
            self.summary["step_seconds"][name] = round(time.time() - t0, 2)

    def set(self, section, key, value):
        self.summary[section][key] = value

    def output(self, name, path, stats, rows):
        files = [s["files"] for s in stats.values()] if isinstance(stats, dict) and stats and "files" not in stats else None
        entry = {"path": path, "rows": rows}
        if files is not None:
            entry.update({
                "partitions_written": len(files),
                "files_total": sum(files),
                "files_per_partition_min": min(files),
                "files_per_partition_max": max(files),
                "bytes_total": sum(s["bytes"] for s in stats.values()),
            })
        elif isinstance(stats, dict) and "files" in stats:
            entry.update({"partitions_written": 0, "files_total": stats["files"], "bytes_total": stats["bytes"]})
        self.summary["outputs"][name] = entry

    def finish(self, status="SUCCESS", error=None):
        self.summary["status"] = status
        if error:
            self.summary["error"] = str(error)[:2000]
        self.summary["finished_at_utc"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        self.summary["duration_seconds"] = round(time.time() - self.started, 2)
        return self.summary

    def to_json(self, pretty=False):
        return json.dumps(self.summary, ensure_ascii=False, indent=2 if pretty else None, default=str)
