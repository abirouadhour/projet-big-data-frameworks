"""Profilage du datalake fourni, avant toute conception (phase 0).

Lit les CSV avec la bibliothèque standard Python (aucune dépendance) et affiche :
  1. profilage syntaxique : fichiers, lignes, colonnes, doublons, valeurs vides,
     formats de date, nombres négatifs ou non entiers, valeurs distinctes ;
  2. profilage sémantique : cohérence des logs avec les référentiels (équipe,
     service, déploiement, SLA) et répartitions utiles aux choix du pipeline.

Ces constats ont fixé les règles de rejet et de warning du pipeline Spark
(docs/00_phase0_plan_et_choix.md). Trace : results/phase0/profilage_datalake.txt

Usage (dans le conteneur, où Python 3 est installé) :
  python3 scripts/phase0/profile_datalake.py /home/hadoop/datalake > results/phase0/profilage_datalake.txt
"""
import collections
import csv
import glob
import os
import re
import sys
from datetime import datetime

# Colonnes dont on veut connaître les valeurs distinctes (domaines de valeurs).
CATEGORICAL = ["environment", "region", "event_type", "severity", "status_code", "user_type",
               "channel", "dependency", "is_sla_breach", "error_code", "app_id", "team_id",
               "service_name", "endpoint", "retry_count"]
INTEGER_COLUMNS = ["response_time_ms", "bytes_in", "bytes_out", "retry_count", "status_code"]
TS_FORMAT = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d")


def log_files(datalake):
    """Fichiers de logs, triés, avec la date tirée du chemin year=/month=/day=."""
    pattern = os.path.join(datalake, "raw", "application_logs", "year=*", "month=*", "day=*", "*.csv")
    for path in sorted(glob.glob(pattern)):
        parts = dict(p.split("=") for p in path.split(os.sep) if "=" in p)
        yield path, f"{parts['year']}-{parts['month']}-{parts['day']}"


def read_reference(datalake, name):
    with open(os.path.join(datalake, "reference", name, f"{name}.csv"), newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def profile_syntax(datalake):
    """Contrôles de forme : chaque anomalie trouvée est comptée par type."""
    files = list(log_files(datalake))
    rows, header0 = 0, None
    anomalies = collections.Counter()
    n_columns = collections.Counter()
    per_day = collections.Counter()
    values = {c: collections.Counter() for c in CATEGORICAL}
    event_ids, request_ids = collections.Counter(), collections.Counter()
    rt_min, rt_max = None, None

    for path, day in files:
        with open(path, newline="", encoding="utf-8") as fh:
            reader = csv.reader(fh)
            header = next(reader)
            if header0 is None:
                header0 = header
            elif header != header0:
                anomalies["header_diff:" + path] += 1
            for raw in reader:
                rows += 1
                n_columns[len(raw)] += 1
                if len(raw) != len(header):
                    anomalies["bad_ncols"] += 1
                    continue
                x = dict(zip(header, raw))
                per_day[day] += 1
                for c in CATEGORICAL:
                    values[c][x[c]] += 1
                event_ids[x["event_id"]] += 1
                request_ids[x["request_id"]] += 1
                # cohérence des champs de temps avec le dossier de partition
                if x["event_date"] != day:
                    anomalies["event_date!=partition"] += 1
                if not x["event_ts"].startswith(x["event_date"]):
                    anomalies["ts!=event_date"] += 1
                if x["event_ts"] and x["event_hour"] and x["event_ts"][11:13] != x["event_hour"].zfill(2):
                    anomalies["hour_mismatch"] += 1
                if not TS_FORMAT.fullmatch(x["event_ts"]):
                    anomalies["ts_fmt:" + x["event_ts"][:25]] += 1
                # valeurs vides (error_code est vide par nature sur un succès)
                for c in header:
                    if x[c] == "" and c != "error_code":
                        anomalies["empty_" + c] += 1
                # mesures : entières et positives
                for c in INTEGER_COLUMNS:
                    try:
                        v = int(x[c])
                    except ValueError:
                        anomalies[f"notint_{c}:{x[c][:12]}"] += 1
                        continue
                    if v < 0:
                        anomalies["neg_" + c] += 1
                    if c == "response_time_ms":
                        rt_min = v if rt_min is None else min(rt_min, v)
                        rt_max = v if rt_max is None else max(rt_max, v)

    print("files", len(files), "rows", rows, "ncols", dict(n_columns))
    print("rows/day min,max", min(per_day.values()), max(per_day.values()), "rt range", rt_min, rt_max)
    print("dup event_id", sum(c - 1 for c in event_ids.values() if c > 1),
          "dup request_id", sum(c - 1 for c in request_ids.values() if c > 1))
    print("ANOMALIES", anomalies.most_common(40))
    for c, counter in values.items():
        print(c, len(counter), counter.most_common(14))


def profile_semantics(datalake):
    """Cohérence des logs avec les référentiels et répartitions croisées."""
    apps = {r["app_id"]: r for r in read_reference(datalake, "applications")}
    sla = {r["app_id"]: int(r["sla_ms"]) for r in read_reference(datalake, "sla_contracts")}
    services = {r["app_id"]: r for r in read_reference(datalake, "services")}
    deployments = {r["deployment_id"]: r for r in read_reference(datalake, "deployments")}

    c = collections.Counter()
    error_by_status = collections.Counter()
    severity_by_status = collections.Counter()
    hours = collections.Counter()
    for path, _ in log_files(datalake):
        with open(path, newline="", encoding="utf-8") as fh:
            for x in csv.DictReader(fh):
                app, status = x["app_id"], int(x["status_code"])
                c["team_mismatch"] += apps[app]["team_id"] != x["team_id"]
                c["svc_mismatch"] += (services[app]["service_name"] != x["service_name"]
                                      or services[app]["endpoint"] != x["endpoint"])
                dep = deployments.get(x["deployment_id"])
                if dep is None:
                    c["dep_unknown"] += 1
                else:
                    c["dep_app_mismatch"] += dep["app_id"] != app
                    c["dep_build_mismatch"] += dep["build_version"] != x["build_version"]
                    c["event_before_deploy"] += x["event_ts"] < dep["deployed_at"]  # même format ISO
                breach_computed = int(x["response_time_ms"]) > sla[app]
                breach_flag = x["is_sla_breach"] == "true"
                c["sla_flag_true"] += breach_flag
                c["sla_calc_true"] += breach_computed
                c["sla_flag!=calc"] += breach_flag != breach_computed
                c["5xx"] += status >= 500
                c["4xx"] += 400 <= status < 500
                error_by_status[(x["error_code"] or "-", status // 100)] += 1
                severity_by_status[(x["severity"], status // 100)] += 1
                c["env_prod"] += x["environment"] == "prod"
                c["region!=primary"] += x["region"] != apps[app]["primary_region"]
                hours[x["event_hour"]] += 1

    print(dict(c))
    print("error_code x status", sorted(error_by_status.items()))
    print("severity x status", sorted(severity_by_status.items()))
    print("hours", len(hours), min(hours.values()), max(hours.values()))


def main():
    if len(sys.argv) != 2:
        sys.exit("Usage : python3 scripts/phase0/profile_datalake.py <dossier datalake>")
    datalake = sys.argv[1]
    print(f"# Profilage syntaxique - {datetime.now().astimezone().isoformat(timespec='seconds')} - {datalake}")
    profile_syntax(datalake)
    print("\n# Profilage sémantique")
    profile_semantics(datalake)


if __name__ == "__main__":
    main()
