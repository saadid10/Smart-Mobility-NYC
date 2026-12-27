# Étape 7A — protocole de rejeu Structured Streaming

## Périmètre et résultat de la préparation

Le flux envisagé est une **simulation de l'arrivée progressive de trajets historiques**, pas un flux réel des taxis NYC. Cette mention devra figurer dans le rapport et les futurs écrans. La phase 7A prépare les données et le contrat ; elle ne lance aucune requête Structured Streaming.

Échantillon figé : `data/streaming_replay/step7A_oct01_oct02/`, produit par `scripts/13_prepare_streaming_replay.py` depuis `data/processed/yellow_taxi_clean.parquet`. Les originaux restent intacts. Le script utilise un scanner PyArrow filtré sur les 1er et 2 octobre 2026 et ne charge jamais le mois dans Pandas. Il refuse d'écraser un échantillon existant.

| Contrôle | 1er octobre | 2 octobre | Total |
| --- | ---: | ---: | ---: |
| Lignes source nettoyées | 145 831 | 148 758 | 294 589 |
| Pickups source `is_valid_nyc_pu=true` | 145 634 | 148 524 | 294 158 |
| Lignes du rejeu | 194 | 194 | **388** |
| Pickups admissibles du rejeu | 192 | 192 | **384** |
| Pickups de zones spéciales du rejeu | 2 | 2 | **4** |

Sélection déterministe : pour chaque journée et chaque heure civile, les 8 premiers pickups admissibles, triés par `(tpep_pickup_datetime, PULocationID, DOLocationID)` ; plus les 2 premiers pickups de zone spéciale par journée. Les égalités parfaites sont départagées par l'ordre stable de lecture du dataset ; les enregistrements égaux sur les champs conservés restent équivalents pour le comptage. Les identifiants de zone PU et DO, ainsi que les dates originales, sont conservés. Le dataset source ne possède pas d'identifiant unique de course : aucune unicité par trajet ne doit être prétendue. Le `manifest.json` enregistre les effectifs et l'ordre des 9 fichiers : 8 × 48 lignes et 1 × 4 lignes.

## Audit ciblé et environnement

- `scripts/05_clean_yellow_taxi.py` filtre les pickups hors octobre, les timestamps et IDs de zone nuls ou hors `[1,265]`, ainsi que les durées négatives. Il crée `pickup_date`, `pickup_hour`, `pickup_hour_of_day` et `is_valid_nyc_pu`; ce dernier exclut les zones 264/265 du comptage géographique, tout en conservant ces courses dans le dataset nettoyé.
- Le schéma Parquet nettoyé a été relu sur disque : `tpep_pickup_datetime: timestamp[us]` (type Spark `timestamp_ntz`, Parquet `isAdjustedToUTC=false`), `pickup_hour: timestamp[ns]` (type Spark `timestamp`, encodage INT96), `pickup_date: date32`, `pickup_hour_of_day: int32`, `PULocationID: int32`, `DOLocationID: int32`, `is_valid_nyc_pu: bool`. Les sept champs sont présents. Métadonnées : Spark 4.2.1, quatre fichiers, 4 366 059 lignes.
- `scripts/07_build_hourly_demand.py` compte les courses admissibles par `(PULocationID, pickup_hour)`, puis joint une grille de 263 zones × 744 heures avec des zéros explicites. La somme batch validée est **4 359 650** pickups pour octobre. Le résultat GraphX utilise un autre périmètre OD et ne sert pas de référence de demande pickup.
- Les scripts 05 et 07 ne fixent pas le fuseau de session Spark. `docs/consolidation_step5.md` signale que les timestamps bruts sont des heures civiles sans fuseau, que `pickup_hour` a une autre sémantique de type, et qu'un décalage PyArrow/Spark a été observé. La conversion historique en instants UTC n'est pas validée. Pour 7B, retenir le **jour et l'heure civile du pickup original** comme clé métier ; comparer à la table batch via `(pickup_date, hour)` après contrôle, sans réinterpréter arbitrairement `pickup_hour` comme UTC. Les journées choisies précèdent le changement d'heure de fin octobre, mais cette limitation devra être explicitée.
- Environnement constaté : Windows, 8 Go RAM ; Python 3.11.9 temporaire fonctionnel sous `%TEMP%/smart-mobility-python311/python.exe` ; PyArrow 24.0.0, PySpark 4.2.1 ; `SPARK_HOME`, `JAVA_HOME`, `HADOOP_HOME` définis. Ce Python temporaire n'est pas une dépendance durable garantie. La préparation 7A utilise PyArrow et **aucun processus Spark**. Le futur travail Spark devra employer un seul processus, `local[2]`, driver `2g`, `spark.sql.shuffle.partitions=4` et un répertoire de checkpoint distinct.

## Contrat des événements et des trois temps

Chaque fichier de rejeu contient les champs sources `tpep_pickup_datetime`, `pickup_date`, `pickup_hour`, `pickup_hour_of_day`, `PULocationID`, `DOLocationID`, `is_valid_nyc_pu`. Les types natifs des fichiers de rejeu devront être contrôlés par Spark en 7B avant de calculer les fenêtres ; l'écriture PyArrow peut modifier l'annotation Parquet de `pickup_hour`. Le champ de référence pour l'heure historique est `tpep_pickup_datetime` NTZ, recoupé avec `pickup_date` et `pickup_hour_of_day`. Le `pickup_hour` fourni est conservé pour audit, sans servir de clé UTC implicite.

1. **Temps d'arrivée simulée** : moment où un fichier est rendu visible dans le dossier d'entrée. Il dépend du lancement du rejeu et ne décrit pas le trajet.
2. **Event time** : heure civile historique `tpep_pickup_datetime`, interprétée comme heure métier NYC, sans instant UTC certifié par les sources actuelles.
3. **Fenêtre horaire** : début d'heure civile dérivé de l'event time ; clé `(PULocationID, pickup_date, pickup_hour_of_day)` ou une colonne horaire NTZ vérifiée. Fenêtres fixes d'une heure, `[HH:00, HH+1:00)`, dans le périmètre des deux jours. Le changement d'heure doit être traité avant tout mois qui le traverse.

## Micro-batches, checkpoints et reprise (protocole 7B)

Les 9 fichiers numérotés sont des **lots disponibles**, pas encore un flux actif. En 7B, créer un dossier d'entrée neuf et vide sous `data/streaming_replay/runs/<run_id>/input/`, un checkpoint sous `.../checkpoint/` et une sortie sous `.../output/`. Déposer les fichiers dans l'ordre du manifeste, un fichier toutes les quelques secondes, par copie vers un nom temporaire hors de l'entrée puis renommage atomique vers `input/batch-NNN.parquet`. Spark lit un schéma explicite fixé à l'avance et `maxFilesPerTrigger=1`. Les fichiers sources sont immuables et ne sont jamais renommés ou déplacés. Une requête active, un producteur et un seul processus Spark au plus. Le manifeste reste hors du dossier d'entrée.

Le checkpoint fixe la progression des fichiers lus et l'état d'agrégation ; le chemin doit être propre à chaque essai. Pour reprendre **le même essai**, relancer avec le même dossier d'entrée, le même checkpoint, le même schéma, la même requête et le même sink ; ne pas remettre à zéro le checkpoint ni déposer deux fois un lot sous un autre nom. Pour rejouer depuis zéro, créer un nouveau `run_id`. Si la sortie utilise `foreachBatch`, prévoir une écriture idempotente par `batchId` ou une table remplaçable avant de garantir la reprise sans doublons. Cette garantie est à vérifier en 7C, elle n'est pas acquise en 7A.

## Conservation, comparaison et événements tardifs

Compter séparément `lignes_lues`, `lignes_admissibles` et `lignes_zone_speciale`; l'invariant de l'échantillon est **388 = 384 + 4**. Les 384 admissibles doivent se retrouver dans la somme des cellules `(zone, heure)`, y compris après interruption/reprise. Contrôler le nombre de fichiers lus, les sommes par jour, et un rapprochement cellule par cellule avec une agrégation batch **du même échantillon**. Les 294 158 pickups admissibles des deux jours dans la source et les 4 359 650 pickups du mois entier sont des contrôles de périmètre, pas des totaux attendus pour ce petit rejeu. Une grille de zéros peut être ajoutée après l'agrégation en sortie, en utilisant le référentiel existant, sans gonfler les comptes.

Les fichiers préparés sont ordonnés par event time, mais une perturbation volontaire de l'ordre sera testée en 7C. Pour ce rejeu fini, **ne pas utiliser de watermark éliminant des événements** : avec deux jours historiques accélérés, un seuil fondé sur le temps d'événement maximum peut écarter silencieusement une course déposée ensuite. Préférer une agrégation à état borné par la période de deux jours, puis arrêter après ingestion des neuf fichiers. Un éventuel watermark en production demanderait une tolérance de retard explicite, un compteur et un stockage de quarantaine pour chaque rejet, et un rapprochement `lus = comptés + exclus + tardifs`. Aucun trajet tardif ne doit disparaître silencieusement. Une fenêtre UTC avec watermark ne sera envisagée qu'après validation de la conversion NTZ → `America/New_York` → UTC et des cas d'heure d'été.

## Sorties futures, mémoire, limites et phases

Pour FastAPI/React : fournir en 7D un artefact versionné par `run_id` avec les comptes horaires par zone, les sommes de contrôle, la progression des lots, le statut `provisoire/final`, la période historique et l'étiquette visible « simulation de trajets historiques ». Les fichiers de streaming et checkpoints ne doivent pas être lus directement par le dashboard. Aucun fichier de `backend/` ni `frontend/` n'est modifié en 7A.

Budget : Spark futur `local[2]`, heap driver 2 Go, quatre partitions shuffle, un seul processus, maximum un fichier de 48 lignes par déclenchement pour cette démonstration. Garder de la marge pour JVM, Python, Windows et le cache système sur les 8 Go physiques ; pas de cache des millions de trajets, pas de `collect()` ou Pandas sur le mois. Le budget d'état de la démo reste petit (au plus 48 heures × 263 zones) ; sa taille réelle et la mémoire totale du processus seront mesurées en 7B. La préparation 7A n'a pas mesuré la mémoire Spark.

Limites : l'échantillon est volontairement non représentatif en volume et couvre deux jours seulement ; l'heure d'été du 25 octobre n'y est pas testée ; les fichiers de rejeu n'ont pas d'identifiant unique de trajet ; un fichier ≠ exactement un micro-batch garanti si le déclencheur ou les temps de copie varient ; la sémantique de `pickup_hour` exige un contrôle Spark avant comparaison directe aux anciens Parquet.

- **7B**, après validation de ce plan : lecteur Structured Streaming Parquet, schéma explicite, agrégation horaire, sortie et checkpoint isolés ; comparaison initiale sur l'échantillon.
- **7C** : interruption/reprise, ordre retardé contrôlé, vérification des sommes et de l'idempotence, mesure mémoire et durée.
- **7D** : artefact final versionné et contrat de consommation pour FastAPI/React, affichage explicite de la simulation et bilan des limites. Aucune extension multi-mois dans ces phases.

## Vérifications de 7A

Le script de préparation a terminé avec code 0. Son manifeste donne 9 fichiers et les effectifs exacts ci-dessus. Une relecture indépendante des 9 Parquet a confirmé **388 lignes**, **384 admissibles**, **4 spéciales**, **194 lignes par jour**, et **48 couples jour/heure contenant chacun 8 pickups admissibles**. Les tailles des neuf fichiers concordent avec le manifeste. Aucun désaccord sur `pickup_date`, `pickup_hour_of_day` ou `is_valid_nyc_pu` par rapport au timestamp et à l'ID PU n'a été trouvé.

Un rapprochement avec `data/processed/hourly_demand.parquet` sur `(PULocationID, pickup_date, hour)` a trouvé **335 cellules non nulles dans l'échantillon**, somme **384**, **0 clé absente** et **0 cellule dépassant le compte batch**. La somme batch des deux jours est **294 158**, égale au nombre de pickups admissibles des deux jours dans le Parquet nettoyé. Ce contrôle établit la cohérence des clés civiles sur ces deux jours ; il ne valide pas une conversion UTC ni le passage à l'heure d'hiver.

Aucun script ni donnée des étapes 1 à 6 n'a été modifié. Aucun pipeline streaming n'a été lancé.
