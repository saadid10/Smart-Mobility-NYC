# Étape 7D — validation finale de Structured Streaming

## Décision et périmètre

**L'étape 7 est validée pour le rejeu local de trajets historiques testé.** Le run de référence `data/streaming_replay/structured_streaming/20261215T142534Z-fa0b6c82/` couvre **tous les trajets nettoyés du 1er octobre 2026** : **145 831 événements = 145 634 pickups géographiques + 197 événements de zones spéciales**. Spark a exécuté **24 micro-batches horaires**. Un calcul batch indépendant sur les mêmes fichiers est identique au dernier état streaming, cellule par cellule. Cette validation ne décrit pas un flux réel envoyé par les taxis NYC.

La phase 7D est un **audit en lecture seule** du run, réalisé avec PyArrow et les fichiers JSON du checkpoint. Aucun Spark ni Structured Streaming n'a été relancé. L'audit a produit un export JSON séparé et versionné pour une éventuelle page Streaming Monitor : `data/streaming_replay/monitor_exports/step7D_20261215T143653Z_938c2ad4/`. Ni le run, ni son checkpoint, ni les données historiques n'ont été modifiés.

## Phases 7A à 7D et architecture

| Phase | Résultat vérifié |
| --- | --- |
| 7A | Protocole, schéma, conventions temporelles ; échantillon réel de 388 trajets sur deux jours, neuf fichiers. |
| 7B | `readStream`/`writeStream` exécutés ; neuf micro-batches, 384 pickups admissibles et quatre événements spéciaux ; égalité batch. |
| 7B.1 | Le message de fermeture vient du `taskkill` de PySpark refusé dans l'environnement restreint ; arrêt des API confirmé et code natif Python 0. |
| 7C | Journée complète, 24 fichiers horaires ; arrêt contrôlé après 12 fichiers puis reprise avec le même checkpoint ; 145 831 trajets conservés et égalité batch. |
| 7D | Relecture indépendante des 24 fichiers, 24 snapshots, logs source/offset/commit et agrégats ; export vérifié pour une animation de résultats historiques. |

Le préparateur lit les trajets nettoyés et publie des fichiers Parquet horaires dans un dossier de rejeu versionné. Le conducteur du pipeline dépose un fichier à la fois dans `input/` par renommage, puis attend `processAllAvailable()`. Une seule session Spark `local[2]`, driver `2g` et quatre partitions SQL traite l'entrée avec un schéma explicite. L'agrégation stateful en mode `complete` écrit, via `foreachBatch`, un snapshot complet versionné par `batch_id`. Un checkpoint propre au run conserve les offsets et l'état. Un résultat `status=final` n'est écrit qu'après la comparaison indépendante ; les snapshots antérieurs restent partiels. Aucun watermark n'élimine des trajets historiques.

Extraits réels de `scripts/14_run_structured_streaming.py` :

```python
stream = (spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1)
          .parquet(str(run / "input")))
grouped = stream.groupBy("PULocationID", "pickup_date", "pickup_hour_of_day",
                         "is_valid_nyc_pu", "time_ok").agg(F.count("*").alias("pickup_count"))
query = (grouped.writeStream.outputMode("complete").foreachBatch(save_snapshot)
         .option("checkpointLocation", str(run / "checkpoint"))
         .trigger(processingTime="2 seconds").start())
```

Dans `save_snapshot`, Spark écrit `aggregates.parquet/` dans un dossier temporaire, puis publie le dossier avec `os.replace(stage, final_dir)` après le résumé. Si le même `batch_id` est relancé après publication mais avant commit du checkpoint, la présence du résumé validé évite une seconde addition. La phase 7C a testé la **reprise après arrêt contrôlé**, pas ce scénario de panne intermédiaire.

Le temps historique est `tpep_pickup_datetime` de type `timestamp_ntz`, recoupé avec `pickup_date` et `pickup_hour_of_day`. La clé `(PULocationID, pickup_date, pickup_hour_of_day)` représente une heure **civile** de pickup. Les horodatages `arrivals/*.json` et `committed_utc` décrivent seulement la simulation et le traitement. Aucun décalage UTC arbitraire n'a été appliqué. Le 1er octobre ne teste pas le changement d'heure de fin de mois.

## Audit indépendant de la conservation et de la reprise

`scripts/16_export_streaming_monitor.py` a relu les sept colonnes des 24 fichiers source et de leurs copies d'entrée. Chaque table d'entrée est égale à son fichier de rejeu. Pour chaque batch, la différence entre deux snapshots successifs est exactement l'agrégat du seul nouveau fichier. Cette vérification protège contre une addition double même si le jeu source contient lui-même des lignes identiques : la table d'origine ne possède pas d'ID de trajet unique. Le dernier snapshot, le Parquet batch indépendant `batch_reference.parquet` et l'agrégat recalculé depuis les fichiers source ont les **mêmes 3 332 cellules** et les mêmes comptes.

| Contrôle | Résultat |
| --- | ---: |
| Fichiers source / fichiers d'entrée / arrivées | 24 / 24 / 24, mêmes lignes dans chaque paire |
| Résumés / métriques / snapshots | 24 / 24 / 24, IDs 0 à 23 |
| Checkpoint : offsets / commits / entrées source distinctes | 24 / 24 / 24 |
| Somme des deltas et total final | 145 831 / 145 831 |
| Pickups admissibles / zones spéciales | 145 634 / 197 |
| Discordances temporelles `bad_time` | 0 |
| Cellules détaillées source = batch = streaming | 3 332, **0 écart** |
| Cellules géographiques zone-heure | 3 292, somme 145 634 |
| Point d'arrêt / premier batch repris | batch 11 / batch 12 |

Les journaux source du checkpoint comportent des fichiers `9.compact` et `19.compact` : Spark y compacte plusieurs entrées. L'audit a donc lu **toutes** les entrées de ces journaux et vérifié les 24 `batchId` distincts, au lieu de supposer 24 fichiers source numérotés simples. Les offsets, commits et source logs concordent avec les 24 résumés. Après 12 fichiers, le compteur était **42 350 = 42 289 + 61** ; après reprise, **145 831 = 145 634 + 197**. Les lots 0 à 11 n'ont pas été ajoutés une seconde fois, et les lots 12 à 23 sont présents.

## Performances observées

Le débit de chaque ligne est `événements du lot / durée Spark du déclenchement`. Il ne mesure ni le débit d'un flux réel de taxis ni celui d'un cluster distribué.

| Batch (heure historique) | Trajets | Traitement Spark (s) | Débit (év./s) | Batch (heure historique) | Trajets | Traitement Spark (s) | Débit (év./s) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 (00h) | 3 313 | 12,412 | 267 | 12 (12h) | 6 134 | 11,335 | 541 |
| 1 (01h) | 1 563 | 4,025 | 388 | 13 (13h) | 6 475 | 4,221 | 1 534 |
| 2 (02h) | 827 | 3,781 | 219 | 14 (14h) | 7 442 | 3,952 | 1 883 |
| 3 (03h) | 556 | 3,752 | 148 | 15 (15h) | 8 119 | 3,615 | 2 246 |
| 4 (04h) | 643 | 3,586 | 179 | 16 (16h) | 8 396 | 3,478 | 2 414 |
| 5 (05h) | 1 298 | 3,509 | 370 | 17 (17h) | 9 932 | 3,476 | 2 857 |
| 6 (06h) | 2 820 | 3,547 | 795 | 18 (18h) | 10 606 | 3,566 | 2 974 |
| 7 (07h) | 5 397 | 3,540 | 1 525 | 19 (19h) | 9 729 | 3,417 | 2 847 |
| 8 (08h) | 6 960 | 3,551 | 1 960 | 20 (20h) | 9 734 | 3,389 | 2 872 |
| 9 (09h) | 6 882 | 3,800 | 1 811 | 21 (21h) | 9 811 | 3,291 | 2 981 |
| 10 (10h) | 5 921 | 3,829 | 1 546 | 22 (22h) | 9 724 | 3,434 | 2 832 |
| 11 (11h) | 6 170 | 3,605 | 1 712 | 23 (23h) | 7 379 | 3,313 | 2 227 |

| Mesure | Minimum | Maximum | Moyenne | Médiane |
| --- | ---: | ---: | ---: | ---: |
| Trajets par batch | 556 | 10 606 | 6 076,292 | 6 678,5 |
| Durée Spark par batch (s) | 3,291 | 12,412 | 4,309 | 3,576 |
| Débit calculé par batch (év./s) | 148,188 | 2 981,161 | 1 630,384 | 1 761,283 |
| RSS Python échantillonné après batch (Mio) | 66,18 | 105,01 | 86,507 | 79,87 |
| RSS des processus enfants Spark échantillonné (Mio) | 592,36 | 733,75 | 677,732 | 681,365 |
| Somme des deux RSS échantillonnée (Mio) | 658,54 | 830,67 | 764,239 | 764,87 |

Le lot le plus chargé est **18h : 10 606 trajets**, suivi de **17h : 9 932** et **21h : 9 811**. Les durées longues des batches **0 et 12** coïncident avec le premier déclenchement de chaque processus, dont la reprise de l'état pour le second. La somme des 24 durées Spark est **103,424 s**, soit **1 410,031 événements/s** si l'on ne compte que ces déclenchements. La moyenne non pondérée des 24 débits est différente, car les lots n'ont pas la même taille.

La durée de la **seconde exécution**, démarrage et vérification compris, est **127,048 s** dans `result_manifest.json`. Les deux journaux couvrent ensemble environ **214,150 s d'activité** d'après leurs horodatages de création et dernière écriture, soit environ **681 événements/s** ; cette estimation exclut la pause entre les processus. L'intervalle entre le premier dépôt et le dernier est **201,137 s**, dont **88,197 s** entre les dépôts des batches 11 et 12 pendant l'arrêt et le redémarrage. Il n'y avait **aucun sommeil volontaire fixe entre fichiers** : la publication suivante attendait la fin du micro-batch précédent via `processAllAvailable()`. Les intervalles ordinaires observés entre dépôts sont d'environ 4 à 5 s ; ils incluent traitement et orchestration, et ne se décomposent pas davantage à partir des mesures disponibles.

Tailles mesurées sur le run : **966 442 octets** d'entrée copiée, **201 652 octets** pour tous les snapshots, **92 740 octets** de checkpoint, **10 202 octets** de métriques, **2 232 octets** d'arrivées ; dernier snapshot **13 970 octets**. L'export 7D contient `monitor.json` (**20 029 octets**), `frames.json` (**5 781 953 octets**), `audit.json` (**700 octets**) et un manifeste avec SHA-256. Les RSS sont des mesures ponctuelles ; elles ne prouvent pas le pic continu ni la mémoire totale de Windows. Le budget configuré était `local[2]`, driver 2 Go, quatre partitions SQL.

## Comparaison des expérimentations 7B et 7C

| Critère | 7B : petit échantillon | 7C : journée complète |
| --- | ---: | ---: |
| Période | 1er et 2 octobre 2026, sous-échantillon | 1er octobre 2026, exhaustif |
| Événements | 388 | 145 831 |
| Pickups admissibles / spéciaux | 384 / 4 | 145 634 / 197 |
| Micro-batches | 9 | 24 |
| Concordance batch | Exacte cellule par cellule | Exacte sur 3 332 cellules |
| Reprise checkpoint | Relance après run terminé, aucun batch supplémentaire | Arrêt après 12 fichiers, reprise des 12 suivants, aucun doublon |
| Mesures par batch | Non enregistrées pour l'expérience 7B | 24 durées, débits et RSS échantillonnés |
| Exécution | Spark local[2] | Spark local[2] |

La seconde expérience valide la conservation et la reprise contrôlée à **environ 376 fois** le volume du petit échantillon. Elle ne démontre pas la montée en charge sur plusieurs mois, ni la scalabilité d'un cluster Spark distribué.

## Contrat de données pour une future page Streaming Monitor

L'export versionné 7D permet de servir les résultats sans lancer Spark. Il a été construit après tous les contrôles, et `manifest.json` en donne le statut `verified`, les chemins et SHA-256. Les fichiers suffisent aux affichages demandés ; aucun fichier complémentaire du run n'est requis côté page. Le backend pourra lire `monitor.json` à la demande et ne charger `frames.json` que lorsque l'utilisateur lance l'animation. Aucun code FastAPI ou React n'est créé en 7D.

| Fichier / champ | Usage futur |
| --- | --- |
| `monitor.json.kpis` | Total reçu, pickups admissibles, événements spéciaux exclus de la demande, 24 batches, débit Spark observé. |
| `monitor.json.run_status`, `simulation_notice`, `historical_period` | Statut final et mention visible du **rejeu historique simulé** ; dates et convention civile NYC. |
| `monitor.json.batches[]` | Courbes : événements par lot, cumuls, durées, débits, mémoire, heures de dépôt/commit ; `phase` marque avant arrêt et après reprise. |
| `monitor.json.demand_by_historical_hour[]` | Demande horaire historique sur les 24 heures. |
| `monitor.json.top_zones[]` | Dix zones les plus demandées, identifiées par `zone_id`; les libellés pourront être joints au référentiel existant. |
| `monitor.json.comparison` et `audit.json` | Statut Batch/Streaming, 3 332 cellules contrôlées, 0 écart ; détails de conservation et checkpoint. |
| `monitor.json.processing_period_utc`, `checkpoint` | Dates de traitement, 24 commits/offsets, arrêt après batch 11 et reprise au batch 12. |
| `frames.json.frames[]` | 24 **états cumulés sauvegardés** des comptes géographiques zone-heure, avec statut `partial` sauf le dernier `final`, pour animer le rejeu sans Spark. |

La page devra appeler ce mode **« animation de résultats historiques sauvegardés »**. `active_spark_query=false` et `dataset_kind=historical_streaming_result_animation` interdisent de le présenter comme une exécution active. Les compteurs d'un frame intermédiaire sont provisoires ; seul le dernier état représente le résultat final. Les horodatages de dépôt et de commit sont des temps de traitement en UTC ; les heures des pickups restent civiles, sans instant UTC reconstruit.

## Reproduction et limites

Depuis la racine du projet, un audit léger du run existant, sans Spark :

```powershell
$p = Join-Path $env:TEMP 'smart-mobility-python311\python.exe'
& $p -B scripts/16_export_streaming_monitor.py
$LASTEXITCODE
```

Le script crée **un nouvel export versionné à chaque appel** ; il relit les entrées, snapshots et journaux du checkpoint sans les modifier. Pour reproduire le traitement de 7C sur un nouveau run, voir les deux commandes `--source-dir ... --stop-after 12`, puis `--run-dir ...` dans `docs/step7C_streaming_validation_report.md`. Ne jamais réutiliser le checkpoint du run de référence pour une expérience indépendante. Le Python 3.11 utilisé ici se trouve sous `%TEMP%` et n'est pas une installation durable garantie.

Limites : les données sont historiques, le traitement est en micro-batches **sur une seule machine Windows de 8 Go**, et le test de reprise est un arrêt contrôlé. La résistance à une panne brutale au milieu d'un commit, aux événements tardifs hors ordre, au changement d'heure, à une source en temps réel ou à un cluster distribué n'a pas été démontrée. Le message `taskkill: Access denied` reste observable lors du nettoyage PySpark dans l'environnement restreint, malgré `STREAM_STOPPED`, `SPARK_STOPPED` et un code natif 0. Le dataset ne fournit pas d'ID unique de trajet ; l'absence de doublons **introduits par la reprise** est établie par égalité des fichiers et des deltas d'agrégats, sans prétendre que la source est dépourvue de lignes identiques.

**Conclusion :** tous les contrôles définis pour l'étape 7 sur ces deux expériences locales passent. L'étape 7 Structured Streaming est terminée et validée dans ce périmètre. L'étape 8 n'est pas commencée.
