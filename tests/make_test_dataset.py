"""Génère le JEU DE TEST QUALITÉ (données volontairement fausses).

À NE PAS CONFONDRE avec le datalake fourni : ce jeu sert uniquement à prouver
que les règles de rejet fonctionnent. Il est chargé dans
/user/<compte>/datalake_test_qualite, jamais sous /user/<compte>/datalake.

Usage : python3 tests/make_test_dataset.py <fichier_de_logs_source.csv> <dossier_sortie>
Le fichier source sert de gabarit : 20 lignes réelles sont recopiées à la date
fictive du 1er mars 2026 (hors période fournie), puis 10 lignes piégées (une par
règle de rejet, deux pour corrupt_record et missing_mandatory) et 1 ligne valide
qui doit seulement lever un warning : 31 lignes, 21 valides attendues, 10 rejets.
"""
import csv
import io
import os
import sys

TEST_DAY = "2026-03-01"
SRC, OUT = sys.argv[1], sys.argv[2]

with open(SRC, newline="", encoding="utf-8") as fh:
    reader = csv.DictReader(fh)
    header = reader.fieldnames
    template = [row for _, row in zip(range(20), reader)]


def to_test_day(row, i):
    r = dict(row)
    r["event_id"] = f"test-valid-{i:03d}"
    r["event_ts"] = TEST_DAY + r["event_ts"][10:]
    r["event_date"] = TEST_DAY
    r["request_id"] = f"req-20260301-test{i:04d}"
    return r


valid = [to_test_day(r, i) for i, r in enumerate(template)]
base = valid[0]


def trap(event_id, **changes):
    r = dict(base)
    r["event_id"] = event_id
    r["request_id"] = "req-20260301-" + event_id
    r.update(changes)
    return r


# (identifiant, rejet attendu, ligne)
traps = [
    ("trap-01", "corrupt_record", trap("trap-01", status_code="abc")),
    ("trap-02", "missing_mandatory", trap("", )),
    ("trap-03", "missing_mandatory", trap("trap-03", app_id="")),
    ("trap-04", "invalid_event_ts", trap("trap-04", event_ts="2026/03/01 10:15")),
    ("trap-05", "event_date_mismatch", trap("trap-05", event_date="2026-03-02")),
    ("trap-06", "invalid_status_code", trap("trap-06", status_code="999")),
    ("trap-07", "negative_measure", trap("trap-07", response_time_ms="-5")),
    ("trap-08", "unknown_app_id", trap("trap-08", app_id="ghost-app")),
    ("trap-09", "duplicate_event_id", dict(valid[1])),           # copie exacte d'une ligne valide
    ("trap-10", "corrupt_record", None),                          # ligne tronquée (colonnes manquantes)
]

buf = io.StringIO()
w = csv.writer(buf, lineterminator="\n")
w.writerow(header)
for r in valid:
    w.writerow([r[c] for c in header])
for tid, _, r in traps:
    if r is None:
        w.writerow([f"{tid}", TEST_DAY + "T10:00:00", TEST_DAY, "10", "payment-api"])  # 5 colonnes sur 30
    else:
        w.writerow([r[c] for c in header])

# Ligne valide qui doit déclencher un WARNING (5xx sans error_code), pas un rejet.
warn = to_test_day(template[0], 99)
warn.update(event_id="test-warn-001", status_code="503", severity="ERROR", error_code="")
w.writerow([warn[c] for c in header])

path = os.path.join(OUT, "raw/application_logs/year=2026/month=03/day=01")
os.makedirs(path, exist_ok=True)
with open(os.path.join(path, "application_logs.csv"), "w", encoding="utf-8", newline="") as fh:
    fh.write(buf.getvalue())

print(f"{len(valid) + 1} lignes valides (dont 1 warning), {len(traps)} lignes piégées -> {path}")
for tid, reason, _ in traps:
    print(f"  {tid or '(event_id vide)'} -> {reason}")
