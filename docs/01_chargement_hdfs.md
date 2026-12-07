# Phase 1 – Chargement du Data Lake dans HDFS

## Résultat (7 décembre 2026, Docker)

| Zone HDFS | Contenu | Fichiers | Taille | Droits |
|---|---|---:|---:|---|
| `/user/hadoop/datalake/raw` | logs `application_logs/year=YYYY/month=MM/day=DD/` (90 partitions) | 90 | 292,7 Mo | lecture seule + snapshot `chargement_initial` |
| `/user/hadoop/datalake/reference` | 6 référentiels (un dossier par référentiel) | 6 | 6,0 Ko | lecture seule |
| `/user/hadoop/datalake/processed` | résultats Spark (phase 2) | 0 | 0 | écriture |
| `/user/hadoop/datalake/audit` | rejets, contrôles, résumés d'exécution (phase 2) | 0 | 0 | écriture |

Vérifications (traces dans `results/phase1/`) :
- nombre de fichiers et d'octets identiques entre la source et HDFS (306 867 228 octets pour `raw`, 6 167 pour `reference`) ;
- 90 dossiers `day=` de part et d'autre ;
- empreinte MD5 identique sur 4 fichiers témoins (premier, milieu et dernier jour, référentiel des déploiements) ;
- `hdfs fsck` : *HEALTHY*, 90 blocs (un par fichier, ~3,4 Mo chacun), 0 bloc corrompu ;
- second lancement du script : aucune réécriture, seulement la revérification (`01_load_hdfs_run2_rejeu.log`).

## Comment relancer

Sur la machine hôte (Linux, macOS ou Git Bash sous Windows), depuis `projet08/` :

```bash
bash scripts/00_copy_to_container.sh ../tp/08-dora-industrialisation/datalake
docker exec -it --user hadoop tp-hadoop bash /home/hadoop/projet08/scripts/01_load_hdfs.sh
```

En PowerShell, l'équivalent de la copie est :

```powershell
docker exec -u hadoop tp-hadoop mkdir -p /home/hadoop/datalake /home/hadoop/projet08
docker cp ..\tp\08-dora-industrialisation\datalake\. tp-hadoop:/home/hadoop/datalake/
docker cp .\. tp-hadoop:/home/hadoop/projet08/
docker exec -u root tp-hadoop chown -R hadoop:hadoop /home/hadoop/datalake /home/hadoop/projet08
```

Sur le cluster : copier `datalake/` et `projet08/` sur la gateway (`scp`), puis
`bash projet08/scripts/01_load_hdfs.sh ~/datalake /user/<compte>/datalake`.

## Choix et explications pour l'oral

| Choix | Pourquoi | Phrase pour l'oral |
|---|---|---|
| `docker cp` puis `hdfs dfs -put` | on ne touche pas au `docker-compose.yml` du TP 01 ; même démarche que sur le cluster (`scp` puis `put`) | « L'environnement du cours reste intact : on copie dans le conteneur, puis on charge dans HDFS comme on le ferait depuis la gateway du cluster. » |
| Arborescence fournie conservée | les dossiers `year=/month=/day=` sont déjà des partitions au format Hive : la table brute les reprendra telles quelles | « On ne réorganise pas le brut : ses dossiers sont déjà des partitions que Hive saura lire. » |
| Chargement uniquement si la zone est absente | une zone `raw` présente n'est jamais réécrite ; en cas d'écart, le script s'arrête sans rien modifier | « Le script est rejouable et ne peut pas abîmer le brut : il charge une fois, puis il ne fait que vérifier. » |
| Vérification fichiers + octets + MD5 + fsck | prouver que HDFS contient exactement ce qui a été fourni | « On ne suppose pas que la copie a marché : on compare les volumes et des empreintes MD5. » |
| `chmod -R a-w` sur `raw/` et `reference/` | intention de lecture seule, effective sur le cluster | « Sur le cluster, HDFS refuse l'écriture dans le brut. » |
| Snapshot HDFS `chargement_initial` | dans Docker `dfs.permissions.enabled=false`, le chmod ne bloque rien ; le snapshot est une copie logique sans duplication de données qui permet de restaurer et empêche la suppression du dossier | « Dans Docker les permissions sont désactivées, donc on ajoute un snapshot : une photo de raw qu'on peut restaurer, qui ne coûte rien en espace. » |
| Réplication 1 | un seul DataNode dans Docker (`dfs.replication=1`) ; sur le cluster, la valeur du cluster s'applique | « La réplication est à 1 parce qu'il n'y a qu'un DataNode ; c'est une limite de l'environnement, pas un choix de production. » |

## Points d'attention
- Fichiers de 3,4 Mo pour des blocs de 128 Mo : chaque fichier occupe un bloc presque vide. C'est imposé par le format fourni (un fichier par jour) ; on n'aggrave pas le problème dans `processed/` (voir le partitionnement en phase 2).
- Pour repartir de zéro (réinitialisation complète du TP uniquement) : supprimer d'abord le snapshot (`hdfs dfs -deleteSnapshot /user/hadoop/datalake/raw chargement_initial`), sinon HDFS refuse de supprimer `raw/`.
