# JEU DE TEST QUALITÉ – données volontairement fausses

**Ce n'est pas le datalake fourni.** Ce dossier sert uniquement à prouver que les
règles de rejet du pipeline Spark fonctionnent, puisque le vrai jeu ne contient
aucune ligne invalide.

- Date fictive : **2026-03-01** (hors de la période fournie, 2025-12-01 → 2026-02-28).
- Le CSV n'est pas versionné : `scripts/03_load_test_qualite.sh` le régénère à chaque chargement (résultat identique, vérifié par MD5).
- Chargé dans HDFS sous **`/user/<compte>/datalake_test_qualite`**, jamais sous `/user/<compte>/datalake`.
- Référentiels : copiés depuis le vrai Data Lake au chargement (non dupliqués dans le dépôt).
- Généré par `tests/make_test_dataset.py` à partir de 20 lignes réelles du 28 février 2026.
- Chargement : `bash scripts/03_load_test_qualite.sh` ; exécution :
  `BASE_PATH=/user/hadoop/datalake_test_qualite bash scripts/02_run_spark.sh --process-date 2026-03-01`.

## Contenu : 31 lignes

| event_id | Piège | Rejet attendu |
|---|---|---|
| `test-valid-000` … `test-valid-019` | aucune (20 lignes réelles recopiées au 1er mars) | – (valides) |
| `test-warn-001` | réponse 503 sans `error_code` | aucun rejet, **warning** `warn_error_code_mismatch` |
| `trap-01` | `status_code` = `abc` (type faux) | `corrupt_record` |
| *(vide)* | `event_id` vide | `missing_mandatory` |
| `trap-03` | `app_id` vide | `missing_mandatory` |
| `trap-04` | `event_ts` = `2026/03/01 10:15` | `invalid_event_ts` |
| `trap-05` | `event_date` = 2026-03-02 dans le dossier du 1er mars | `event_date_mismatch` |
| `trap-06` | `status_code` = 999 | `invalid_status_code` |
| `trap-07` | `response_time_ms` = -5 | `negative_measure` |
| `trap-08` | `app_id` = `ghost-app` (absent du référentiel) | `unknown_app_id` |
| `test-valid-001` (2e occurrence) | doublon exact d'une ligne valide | `duplicate_event_id` |
| `trap-10` | ligne tronquée : 5 colonnes sur 30 | `corrupt_record` |

Résultat attendu : **21 lignes valides, 10 rejets** (2 `corrupt_record`,
2 `missing_mandatory`, 1 pour chacune des 6 autres règles), et au moins 1 warning
`warn_error_code_mismatch`.
