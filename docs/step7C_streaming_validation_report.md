# Étape 7C — validation du rejeu d'une journée complète

## Périmètre et préparation

Le périmètre est **le 1er octobre 2026, de 00:00 à 23:59:59 en heure civile historique du pickup**. Le Parquet nettoyé contient réellement **145 831 trajets**, dont **145 634 pickups géographiques admissibles** et **197 pickups de zones spéciales 264/265**. Ce flux est un rejeu de trajets historiques, pas un flux reçu des taxis en temps réel.

`scripts/15_prepare_streaming_day.py` a lu seulement les sept colonnes nécessaires avec PyArrow, filtré la journée, puis écrit tous les vrais trajets dans **24 fichiers Parquet horaires** sous `data/streaming_replay/step7C_oct01_full_20261215T142354Z_ecdcd123/`. Leurs tailles vont de **556 à 10 606 lignes** ; ensemble, ils occupent **1,19 Mio**. Le manifeste `manifest.json` consigne l'ordre, les comptes par heure et la somme **145 831 = 145 634 + 197**. Aucun Pandas, Spark ou traitement du mois complet n'a été utilisé pour cette préparation. L'échantillon 7A de 388 lignes et les anciens runs n'ont pas été modifiés.

Avant Spark, la mémoire libre observée était d'environ **0,9 Gio** sur les 8 Go physiques. L'état prévu était borné à 24 heures × au plus 265 IDs PU, soit au plus 6 360 clés de zone et heure, et chaque lot contenait au plus 10 606 événements. Le volume de l'état était donc modeste, mais la faible mémoire libre rendait imprudent un lancement continu sans observation. Nous avons traité 12 heures, mesuré la mémoire, arrêté proprement, puis repris les 12 heures restantes. Après la première moitié, la mémoire libre observée était d'environ **1,45 Gio** ; à la fin, environ **1,93 Gio**. Ces valeurs sont des instantanés système, pas des pics garantis.

## Pipeline et modifications

Le pipeline 7B `scripts/14_run_structured_streaming.py` reste fondé sur `readStream`, `writeStream`, `maxFilesPerTrigger=1`, agrégation stateful `complete`, snapshots idempotents par `batch_id` et checkpoint persistant. Seules les adaptations nécessaires à 7C ont été ajoutées : `--source-dir`, `--stop-after`, vérification de totaux dynamiques d'après le manifeste, enregistrement des arrivées, métriques `StreamingQueryProgress`, et comparaison batch explicite par zone, par heure et par zone-heure. L'argument absent conserve la source 7A par défaut ; le script 13 n'a pas été modifié. La copie des fichiers dans `input/` est publiée atomiquement, un fichier à la fois. `processAllAvailable()` attend chaque déclenchement avant la publication suivante.

Le run 7C est `data/streaming_replay/structured_streaming/20261215T142534Z-fa0b6c82/`. `arrivals/` contient 24 horodatages de dépôt ordonnés de `batch-001.parquet` à `batch-024.parquet` ; ils vont de **14:26:04Z à 14:29:25Z**. Ces heures décrivent l'arrivée **simulée**. L'agrégation emploie `pickup_date` et `pickup_hour_of_day`, recoupés avec `tpep_pickup_datetime` (heure civile historique NTZ). Aucun temps de traitement ni conversion UTC arbitraire n'entre dans la clé de demande. `bad_time=0` sur les 24 snapshots.

Commandes exécutées depuis la racine du projet :

```powershell
$p = Join-Path $env:TEMP 'smart-mobility-python311\python.exe'
& $p -B scripts/15_prepare_streaming_day.py
& $p -B scripts/14_run_structured_streaming.py --source-dir data/streaming_replay/step7C_oct01_full_20261215T142354Z_ecdcd123 --stop-after 12 2>&1 | Tee-Object -FilePath docs/step7C_first_half.log
$native = $LASTEXITCODE; Write-Output "NATIVE_EXIT=$native"; exit $native
```

Puis, dans un nouveau PowerShell, reprise contrôlée du même run et du même checkpoint :

```powershell
$p = Join-Path $env:TEMP 'smart-mobility-python311\python.exe'
& $p -B scripts/14_run_structured_streaming.py --run-dir data/streaming_replay/structured_streaming/20261215T142534Z-fa0b6c82 2>&1 | Tee-Object -FilePath docs/step7C_resume.log
$native = $LASTEXITCODE; Write-Output "NATIVE_EXIT=$native"; exit $native
```

## Micro-batches et performances

Les valeurs ci-dessous viennent de `progress/batch-NNN.json` pour `numInputRows` et `durationMs.triggerExecution`. La durée inclut le traitement Spark du batch ; elle n'est pas une latence réelle des taxis.

| Batch / heure | Événements | Durée (s) | Batch / heure | Événements | Durée (s) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 / 00h | 3 313 | 12,412 | 12 / 12h | 6 134 | 11,335 |
| 1 / 01h | 1 563 | 4,025 | 13 / 13h | 6 475 | 4,221 |
| 2 / 02h | 827 | 3,781 | 14 / 14h | 7 442 | 3,952 |
| 3 / 03h | 556 | 3,752 | 15 / 15h | 8 119 | 3,615 |
| 4 / 04h | 643 | 3,586 | 16 / 16h | 8 396 | 3,478 |
| 5 / 05h | 1 298 | 3,509 | 17 / 17h | 9 932 | 3,476 |
| 6 / 06h | 2 820 | 3,547 | 18 / 18h | 10 606 | 3,566 |
| 7 / 07h | 5 397 | 3,540 | 19 / 19h | 9 729 | 3,417 |
| 8 / 08h | 6 960 | 3,551 | 20 / 20h | 9 734 | 3,389 |
| 9 / 09h | 6 882 | 3,800 | 21 / 21h | 9 811 | 3,291 |
| 10 / 10h | 5 921 | 3,829 | 22 / 22h | 9 724 | 3,434 |
| 11 / 11h | 6 170 | 3,605 | 23 / 23h | 7 379 | 3,313 |

Somme des durées de déclenchement : **103,424 s** ; médiane **3,576 s**, minimum **3,291 s**, maximum **12,412 s**. Les batches 0 et 12 incluent le chargement initial de l'état lors du démarrage et de la reprise. Le déclencheur était fixé à 2 s ; Spark a averti que plusieurs déclenchements dépassaient cette cadence, sans perte d'événements.

La durée de la phase de reprise, démarrage et vérification compris, est **127,048 s** selon `result_manifest.json`. Pour les deux processus réunis, les horodatages de création et de dernière écriture des journaux couvrent environ **214,150 s** d'exécution active ; ce calcul exclut la pause entre les deux processus et reste une approximation par horodatages de fichiers. Débit moyen correspondant : **environ 681 événements/s** ; pendant les seuls déclenchements mesurés : **environ 1 410 événements/s**. Ces débits concernent la simulation locale et l'écriture répétée de snapshots complets.

La mesure `psutil` après chaque batch a relevé **66,18 à 105,01 Mio RSS** pour le Python pilote et **592,36 à 733,75 Mio RSS** pour ses processus enfants Spark. Le maximum **échantillonné** de leur somme est **830,67 Mio**. Ce n'est ni un pic continu ni la mémoire totale de Windows ; le budget de heap driver configuré restait **2 Go**, avec `local[2]` et quatre partitions SQL. Un seul processus Spark a fonctionné à la fois.

## Conservation, comparaison batch et reprise

Après 12 lots, `PAUSED_RESULT` indiquait **42 350 événements**, dont **42 289 admissibles** et **61 spéciaux**. `STREAM_STOPPED` et `SPARK_STOPPED` ont été imprimés, puis le processus s'est terminé avec le code natif **0**. La reprise avec le **même checkpoint** a produit les batches 12 à 23 ; les anciens batches 0 à 11 n'ont pas été rejoués. Le checkpoint final possède **24 offsets et 24 commits**, les sorties **24 snapshots**, et la somme des 24 deltas est **145 831**. Aucun fichier de la deuxième moitié n'a été perdu.

Le résultat final donne **145 831 = 145 634 + 197** et **3 332 cellules détaillées**. La somme des comptes géographiques est **145 634**. `batch_comparison.json` a été calculé indépendamment par lecture PyArrow des **24 fichiers de rejeu**, puis confronté au dernier Parquet streaming : totaux égaux, **0 écart sur les cellules détaillées**, et comparaisons **identiques par zone, par heure et sur les 3 292 cellules géographiques zone-heure**. L'agrégat batch détaillé a aussi été conservé dans `batch_reference.parquet` (3 332 lignes) et relu contre `snapshots/batch-023/aggregates.parquet/` avec égalité exacte. Aucun résultat n'a été ajusté pour obtenir l'égalité. `result_manifest.json` porte `status=final` ; les snapshots antérieurs restent des états partiels. La reprise testée est un **arrêt contrôlé**, pas une panne brutale ou une corruption du checkpoint.

## Difficultés, limites et conclusion

Le magasin d'état Spark a signalé au redémarrage qu'il relisait son snapshot et ses deltas de version 12 ; ce message indiquait lui-même que c'est normal au premier batch d'une requête reprise. Aucun échec de requête ni discordance n'a été observé. Une première commande auxiliaire de création du Parquet de référence contenait une erreur de syntaxe Python et s'est arrêtée avant écriture ; la commande corrigée a produit et vérifié l'artefact avec code 0. La cadence demandée de 2 s n'a pas été tenue : les traitements ont généralement pris 3 à 4 s. L'environnement restreint émet encore `ERROR: Access denied` lors du `taskkill` de fermeture PySpark, comme diagnostiqué en 7B.1 ; les deux processus ont imprimé les marqueurs d'arrêt et `NATIVE_EXIT=0`. Après la validation, `Get-Process` ne montrait aucun Python ni Java Spark restant ; les deux Java visibles appartenaient à l'IDE.

**Conclusion :** le pipeline a conservé et agrégé exactement les trajets d'une journée entière, a repris après un arrêt contrôlé sans doublon, et ses sorties sont relisibles sans Spark. Cette validation ne démontre pas la reprise après panne brutale, le traitement de trajets tardifs hors ordre, le passage à l'heure d'hiver ni une extension multi-mois. Aucune phase 7D, modification du dashboard ou extension multi-mois n'a été commencée.
