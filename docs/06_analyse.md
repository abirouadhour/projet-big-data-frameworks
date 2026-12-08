# Analyse des indicateurs et interprétation technique

Période : 1er décembre 2025 → 28 février 2026 (90 jours, 900 000 événements, 12 applications,
6 équipes). Sources :
- [results/phase5/indicateurs_analyse.txt](../results/phase5/indicateurs_analyse.txt), produit par
  `scripts/08_analyse.sh` (`spark/jobs/analysis_job.py`, lecture seule de `processed/`) ;
- les requêtes Hive `results/phase3/q1..q6` ;
- les mesures de performance des phases 2 à 4.

Relancer : `docker exec -it --user hadoop tp-hadoop bash /home/hadoop/projet08/scripts/08_analyse.sh` (~1 min).

**Conclusion en une phrase.** La chaîne technique fonctionne et se mesure. Elle met en évidence
que les données sont **synthétiques et très régulières** : les indicateurs se calculent et se
recoupent, mais ils ne racontent pas une histoire d'exploitation. Nous le disons plutôt que de
sur-interpréter.

## 1. Volume et complétude

| Indicateur | Valeur | Interprétation |
|---|---|---|
| Événements | 900 000 sur 90 jours | volume minimal Docker du sujet dépassé (10 jours × 10 000) |
| Par jour | exactement 10 000, tous les jours | aucun trou, aucune journée chargée ou creuse |
| Rejets | 0 (Q1 : brut = valide pour chacun des 90 jours) | données syntaxiquement parfaites ; les rejets sont prouvés sur le jeu de test séparé (10 sur 10) |
| Part de chaque application | 8,22 % à 8,40 % | répartition uniforme entre les 12 applications |
| Volume par heure | 37 131 à 37 989 événements (UTC) | aucune saisonnalité journalière : pas de pic d'activité |

*Oral : « Dix mille événements chaque jour, répartis à parts égales entre applications et entre
heures : c'est un générateur, pas un trafic réel. Le pipeline le montre dès le premier
indicateur. »*

## 2. Des journées qui se répètent

L'agrégat quotidien de chaque application (volume, erreurs 5xx, dépassements SLA, p95) a servi
d'empreinte de la journée. Résultat (section B2 et B3) : **90 jours, mais seulement 31
journées distinctes**.

- Décembre et février : le jour J a exactement les mêmes indicateurs (le 7 décembre = le 7 février).
- Janvier : décalé de 10 jours (le 17 janvier = le 7 décembre ; le 21 janvier = le 11 décembre).
- Les 29, 30 et 31 décembre sont les seuls jours uniques.

Conséquences techniques :
- les incidents se répètent aussi : payment-api a un incident à 18 h le 7 décembre, le 7 janvier,
  le 17 janvier et le 7 février (trace HBase, cas 1 bis) ;
- les répartitions (incidents par heure, par mois) sont **amplifiées par la duplication** :
  le pic de 41 incidents démarrant à 17 h (F3) vient de quelques fenêtres répétées 2 à 4 fois ;
- une tendance mensuelle n'a pas de sens : 167, 157 et 142 incidents par mois, soit 5,4, 5,1 et
  5,1 par jour, sont trois tirages du même gabarit.

*Oral : « En comparant les empreintes quotidiennes, on trouve 31 journées distinctes sur 90 : le
jeu est construit en recopiant des journées. On l'a mesuré avec Spark au lieu de le supposer. »*

## 3. Erreurs et disponibilité

| Indicateur | Valeur | Source |
|---|---|---|
| Taux de 5xx | 7,96 % en moyenne ; écart-type 0,94 point sur les 1 080 couples application × jour ; 5,41 % à 10,75 % | B1 |
| Taux de 4xx | ~12 % pour chaque application | Q2 |
| Application la plus en erreur | payment-api, 8,35 % de 5xx ; la moins : identity-portal, 7,63 % | Q2 |
| Disponibilité calculée (part sans 5xx) | 92,04 % en moyenne (89,25 % à 94,59 %) | B1, C |
| Objectif contractuel | 99,0 % (9 applications), 99,5 % (3 critiques) | C |
| Jours où l'objectif est tenu | **0 sur 1 080** | C |
| Codes HTTP | 200 : 65,0 % ; 201 : 8,0 % ; 204 : 6,96 % ; 400 : 4,05 % ; 401, 404 : 3,02 % ; 429 : 2,0 % ; 500 : 4,02 % ; 502, 503 : 1,97 % | E1 |

Interprétation technique :
- **L'écart entre applications est faible** (0,7 point entre la première et la dernière), et toutes
  ont le même profil : 12 % de 4xx, 30 % de dépassements SLA, même rapport p95 / SLA. Le
  classement « applications les plus en erreur » est exact, mais il ne désigne pas une application
  à problème : il trie des valeurs presque égales.
- **La disponibilité est calculée par requête** (1 − part de 5xx), pas par minute de service
  disponible comme dans un contrat. Avec 8 % de 5xx, le budget d'erreur d'un objectif à 99,5 %
  (0,5 % d'échecs autorisés) est dépassé 16 fois. Sur des données réelles, ce serait une alerte
  majeure ; ici, c'est le paramétrage du générateur.
- Les répartitions de codes HTTP tombent sur des pourcentages ronds (65,0 %, 8,0 %, 4,0 %, 2,0 %) :
  des poids fixes de tirage.

*Oral : « Aucune application ne tient son objectif de disponibilité, aucun jour : 92 % contre 99 %.
Le calcul est juste, recoupé dans Hive ; c'est le générateur qui produit 8 % d'erreurs serveur
partout. »*

## 4. Latence et SLA

| Classe de SLA | Applications | p50 | p95 | p99 | p50 / SLA | p95 / SLA | Dépassements |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 250 ms | 3 | 197 | 817 | 1 300 | 0,79 | 3,27 | 29,7 % |
| 500 ms | 4 | 394 | 1 600 | 2 615 | 0,79 | 3,20 | 29,8 % |
| 900 ms | 4 | 707 | 2 858 | 4 655 | 0,79 | 3,18 | 29,6 % |
| 1 500 ms | 1 | 1 179 | 4 722 | 7 783 | 0,79 | 3,15 | 29,6 % |

(Moyenne des percentiles quotidiens, section D1 ; même constat par application dans Q3.)

Interprétation technique :
- **La latence est proportionnelle au SLA** : p50 = 0,79 × SLA pour toutes les classes. Le SLA
  correspond donc à peu près au 70e centile : par construction, ~30 % des appels le dépassent.
- **La traîne est lourde** : p99 ≈ 6,6 × p50, et ~7 % des appels dépassent plus de 2 fois le SLA (janvier, Q3).
  Une moyenne masquerait ce problème : c'est pour cela que Spark calcule p50, p95 et p99.
- **Les erreurs serveur sont lentes** : 2 438 ms en moyenne pour un 5xx, contre 492 ms pour un
  2xx ou un 4xx (E4). C'est la seule corrélation nette du jeu : un 5xx ressemble à un délai
  d'attente dépassé, et il compte presque toujours aussi comme dépassement SLA.

*Oral : « Le p95 vaut un peu plus de trois fois le SLA pour toutes les applications : la latence
est générée proportionnellement au contrat. La seule vraie corrélation, c'est que les erreurs
serveur sont cinq fois plus lentes. »*

## 5. Ce que les données ne montrent pas (indépendances)

| Test | Résultat | Lecture |
|---|---|---|
| `error_code` selon la famille de statut (E2) | 4xx avec `HTTP_500`, `TIMEOUT`… (54 690) ; 35 647 réponses 5xx sans `error_code` | le code d'erreur est tiré indépendamment du statut : inutilisable pour une analyse de cause ; d'où le warning `warn_error_code_mismatch` (49 600) et l'usage de `status_code` pour la disponibilité |
| Région secondaire vs principale (E3) | 2/3 des appels hors région principale ; 5xx 8,02 % contre 7,84 % | pas d'effet de la région |
| Relances selon le résultat (E4) | 1,50 relance en moyenne pour un 2xx, un 4xx ou un 5xx | `retry_count` n'est pas lié à l'échec (en réel, on en attendrait plus sur les 5xx) |
| Heure de la journée (D2) | 5xx de 7,5 % à 8,5 %, SLA de 29 % à 30,5 % selon l'heure | pas d'heure de pointe |

*Oral : « Nous avons cherché des liens : région, relances, heure, code d'erreur. Il n'y en a pas,
et c'est un résultat : chaque colonne est tirée indépendamment. »*

## 6. Incidents

| Indicateur | Valeur | Source |
|---|---|---|
| Incidents | 466 : P1 115, P2 151, P3 172, P4 28 | 02_spark, F1 |
| Règle déclenchée | 5xx seuls : 274 ; SLA seuls : 164 ; les deux dans la même heure : 28 | F1 |
| Événements par fenêtre en incident | 33,8 en moyenne (seuil minimal : 20) | F4 |
| Taux dans les fenêtres en incident | 5xx jusqu'à 37,5 % ; SLA jusqu'à 62,5 % | F4 |
| Durée | 60 min pour la plupart, 20 incidents sur 2 h (max 120 min) | F2 |
| Code d'erreur dominant | HTTP_500 172, DEPENDENCY_DOWN 102, VALIDATION_ERROR 102, TIMEOUT 90 | F5 |
| Par application | de 25 (billing-worker) à 54 (metrics-api) | Q2 |

Interprétation technique :
- **Le volume d'incidents correspond au calibrage.** Les seuils sont posés juste au-dessus du 99e
  centile de chaque règle. Sur 25 920 heures × application, deux règles à ~1 % donnent ~2 % des
  heures, soit ~520 ; on en trouve 466 après fusion des heures consécutives.
- **Ce sont des fluctuations statistiques**, pas des pannes : avec ~34 événements par heure, il
  suffit de 7 réponses 5xx pour franchir 20 %. Le taux de fond étant le même partout, les
  incidents tombent au hasard, puis se répètent avec les journées dupliquées.
- **La gravité vient de la criticité de l'application** (critical → P1) : les 115 P1 sont les
  incidents des 3 applications critiques, pas des incidents plus graves en eux-mêmes.
- Le code dominant d'un incident est majoritairement `HTTP_500` (37 %) alors que les quatre codes
  sont tirés à parts égales : le mode d'une petite fenêtre est instable, il ne faut pas en tirer
  une cause.

*Oral : « Un incident, c'est une heure où une application sort de son comportement habituel. Avec
34 événements par heure, quelques erreurs suffisent : nos 466 incidents correspondent à ce que
prévoit le calibrage au 99e centile, et ils signalent des fluctuations plutôt que des pannes. »*

## 7. Indicateurs DORA

| Indicateur | Valeur | Lecture |
|---|---|---|
| Fréquence de déploiement | 4 par application en 90 jours, 0,31 par semaine | environ 1,3 par mois : catégorie « moyenne » au sens DORA (entre une fois par semaine et une fois par mois) |
| Taux d'échec des changements | 0 % à 100 % selon l'application ; **35 % en moyenne** | voir ci-dessous |
| MTTR | 60 à 69 minutes | borné par la fenêtre de détection d'1 h : il mesure la granularité de la détection plus que le temps de réparation |
| Délai de mise en production | non calculable | aucune date de commit dans les données |

**Le taux d'échec n'est pas causal.** Un déploiement est compté en échec si un incident suit dans
les 24 h. Une application a en moyenne 38,8 incidents en 90 jours : la probabilité d'avoir au moins
un incident dans n'importe quelle fenêtre de 24 h est 1 − e^(−38,8 / 90) ≈ **35 %**. C'est
exactement la moyenne observée. Un déploiement « échoue » donc aussi souvent qu'un instant tiré au
hasard. Avec 4 déploiements par application, un écart de 0 % à 100 % est du bruit.
S'y ajoute l'incohérence du référentiel : tous les déploiements sont datés du 5 au 20 janvier,
alors que 100 % des événements de décembre les citent déjà (section H : 100 % en décembre,
38,2 % en janvier, 0 % en février ; 428 554 au total, même chiffre dans Spark et dans Hive).

*Oral : « Notre taux d'échec moyen, 35 %, est exactement la probabilité qu'un incident tombe par
hasard dans les 24 heures. L'indicateur est bien calculé, mais sur ces données il ne prouve aucun
lien entre déploiements et incidents. »*

## 8. Indicateurs par équipe et budget (Q4)

| Équipe | Incidents | dont P1/P2 | Budget run de la période | Coût run pour 1 000 événements |
|---|---:|---:|---:|---:|
| Data Platform | 94 | 40 | 150 411 | 1 003 |
| Risk | 100 | 100 | 128 219 | 850 |
| Payments | 62 | 62 | 103 561 | 696 |
| Identity | 71 | 29 | 88 767 | 594 |
| Mobile | 74 | 35 | 73 973 | 492 |
| Support | 65 | 0 | 44 384 | 295 |

Les volumes étant identiques (~150 000 événements par équipe), le coût par événement ne fait que
refléter le budget : Data Platform coûte 3,4 fois plus cher que Support par événement traité. Le
budget 2026 est appliqué à décembre 2025 (seul exercice fourni). Risk et Payments n'ont que des
P1/P2, parce que leurs applications sont critiques ou à criticité haute.

## 9. Indicateurs techniques de la chaîne

| Indicateur | Valeur | Ce que ça montre |
|---|---|---|
| Durée du pipeline Spark | 254 s pour 90 jours en phase 2, 217 s dans `run_all.sh` (51 s pour 3 jours) | coût fixe de ~20 s amorti ; 1 seule tâche à la fois dans Docker ; l'écart entre deux exécutions vient de la charge du conteneur |
| Fichiers en sortie | 1 par partition et par table (`files_per_partition` min = max = 1) | nombre de fichiers borné par le nombre de jours (90 par table) ; petits fichiers assumés pour les tables agrégées (3 à 9 Ko par jour), justifiés dans `02_spark.md` |
| Compression | 293 Mo de CSV (30 colonnes) → 78 Mo de Parquet (59 colonnes) | ×3,75, avec deux fois plus de colonnes |
| Élagage de partitions Hive | 1 partition lue avec filtre, 90 sans (`EXPLAIN DEPENDENCY`) | la partition limite la lecture |
| Requêtes Hive | 6 fichiers en 2 min 33 en phase 3, 3 min 08 dans `run_all.sh` (7 min 10 avant réglages) | réglages de session regroupés dans `hive/queries/00_reglages_*.sql` |
| Accès HBase | 6 à 110 ms à chaud (0,42 s au premier accès) | ordre de grandeur de différence avec Hive (secondes) |
| Rejouabilité | HDFS, Spark, Hive et HBase relancés deux fois ou plus avec les mêmes résultats ; rejeu exact d'un jour testé (partition périmée supprimée, puis retirée de Hive par `SYNC PARTITIONS`) | aucun doublon, `raw/` inchangé (`snapshotDiff` vide) |

## 10. Ce qu'on retiendrait sur des données réelles

1. Garder la même chaîne : seul le volume change, et les paramètres de lancement suivent.
2. Recalibrer les seuils d'incident sur l'historique réel (le job accepte `--incident-error-rate`,
   `--incident-sla-rate`, `--incident-window-minutes`).
3. Calculer la disponibilité par minute de service si le contrat l'exige, en plus du ratio par requête.
4. Exiger un référentiel des déploiements historisé, condition pour un taux d'échec des changements
   interprétable.
5. Surveiller la traîne de latence (p99), pas la moyenne.

*Oral de conclusion : « Le projet sait produire, recouper et tracer chaque chiffre. Sur ce jeu
synthétique, l'analyse la plus utile est de montrer ce que les chiffres ne disent pas : des journées
recopiées, des colonnes indépendantes, et un taux d'échec des déploiements égal au hasard. »*
