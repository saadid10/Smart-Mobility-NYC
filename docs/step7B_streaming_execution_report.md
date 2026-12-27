# Étape 7B — exécution Structured Streaming

## Exécution et stratégie

Le pipeline `scripts/14_run_structured_streaming.py` a exécuté les API `readStream` et `writeStream` de Spark 4.2.1. Il utilise une **agrégation stateful native** en mode `complete`, puis `foreachBatch` pour écrire un snapshot complet de l'état après chaque micro-batch. Un snapshot est écrit dans un dossier temporaire puis publié par renommage atomique avec son `summary.json`. Le `batch_id` rend le commit idempotent : si Spark rejoue un batch après un arrêt entre la publication et le commit du checkpoint, le callback reconnaît le snapshot déjà publié et ne le réadditionne pas. Aucun watermark n'est appliqué.

Le run est `data/streaming_replay/structured_streaming/20261215T140429Z-4f9339a5/`. Les neuf fichiers 7A ont été copiés **dans l'ordre du manifeste**, un par un, vers `input/` ; la copie est d'abord écrite hors de l'entrée puis renommée. Après chaque dépôt, `processAllAvailable()` attend la consommation. `maxFilesPerTrigger=1` a produit effectivement neuf micro-batches, et non un traitement batch unique. Spark était seul, en `local[2]`, driver `2g`, quatre partitions shuffle. Les sorties et le checkpoint sont propres à ce run.

Commande de lancement depuis la racine du projet, avec le Python 3.11.9 temporaire déjà utilisé dans le projet :

```powershell
$p = Join-Path $env:TEMP 'smart-mobility-python311\python.exe'
& $p -B scripts/14_run_structured_streaming.py 2>&1 | Tee-Object -FilePath docs/step7B_streaming_execution.log
```

Commande de reprise du **même** run, sans déposer à nouveau les fichiers déjà présents :

```powershell
& $p -B scripts/14_run_structured_streaming.py --run-dir data/streaming_replay/structured_streaming/20261215T140429Z-4f9339a5 2>&1 | Tee-Object -FilePath docs/step7B_streaming_resume.log
```

Le dossier `input/` contient neuf Parquet. Les copies ont l'horodatage `pickup_hour` converti physiquement de nanosecondes à microsecondes, sans changement de valeur ; cela évite une ambiguïté de lecture de l'annotation Parquet écrite par PyArrow en 7A. Les neuf originaux 7A restent intacts. Le schéma explicite du flux fixe les deux timestamps en `timestamp_ntz`. Seul `tpep_pickup_datetime`, recoupé avec `pickup_date` et `pickup_hour_of_day`, représente l'heure civile historique du pickup. La date de dépôt du fichier représente l'arrivée simulée, sans être utilisée pour l'agrégation. Aucune conversion UTC arbitraire n'a été faite. Le fuseau de session Spark a été fixé à UTC pour éviter une dépendance à la machine, sans convertir les valeurs NTZ.

## Micro-batches observés

| Batch | Lignes du lot | Cumul reçus | Cumul admissibles | Cumul spéciales | Cellules dans le snapshot |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 48 | 48 | 46 | 2 | 40 |
| 1 | 48 | 96 | 94 | 2 | 86 |
| 2 | 48 | 144 | 142 | 2 | 127 |
| 3 | 48 | 192 | 190 | 2 | 169 |
| 4 | 48 | 240 | 236 | 4 | 210 |
| 5 | 48 | 288 | 284 | 4 | 251 |
| 6 | 48 | 336 | 332 | 4 | 298 |
| 7 | 48 | 384 | 380 | 4 | 335 |
| 8 | 4 | **388** | **384** | **4** | **338** |

Chaque `summary.json` du dossier `snapshots/batch-NNN/` enregistre le delta, les compteurs cumulés, le nombre de cellules, le chemin du Parquet et l'heure du commit. Le dernier snapshot contient les 338 cellules `(PULocationID, pickup_date, pickup_hour_of_day, is_valid_nyc_pu)` ; **335 cellules géographiques** portent les 384 pickups admissibles, et trois cellules de zones spéciales portent les quatre autres trajets. Ces cellules ne sont pas encore complétées par la grille de zéros batch. Les snapshots intermédiaires sont des états **partiels** ; seul `result_manifest.json` avec `status=final` désigne le résultat vérifié.

## Conservation, comparaison et reprise

- Les neuf fichiers attendus sont dans `input/`, et les neuf IDs 0 à 8 ont un commit et un offset dans le checkpoint.
- La somme des deltas vaut **388** ; aucun batch vide ou double n'a été enregistré.
- **388 = 384 + 4** ; les quatre événements spéciaux sont conservés dans les snapshots et exclus uniquement du total géographique.
- Aucune discordance entre `tpep_pickup_datetime`, `pickup_date` et `pickup_hour_of_day` : `bad_time=0` dans tous les batches.
- La somme des 335 cellules admissibles vaut **384**. Une lecture PyArrow indépendante des neuf Parquet originaux 7A, regroupée par les mêmes clés, est **identique cellule par cellule** au dernier snapshot. Cela contrôle aussi la conservation des identifiants PU et des heures civiles. Les IDs DO existent dans les événements d'entrée, mais l'agrégation de demande ne les utilise pas.
- Après relance sur le même dossier et le même checkpoint : toujours **neuf** snapshots, **neuf** commits, **neuf** offsets et **388** événements. Aucun dixième micro-batch ni doublon. La reprise n'a pas prétendu tester une interruption au milieu d'un batch ; ce scénario relève de 7C.
- Le résultat est relisible sans Spark dans `result_manifest.json`, `session.json` et les Parquet `snapshots/batch-NNN/aggregates.parquet/`. Le dernier snapshot est le résultat final de 7B ; les sorties sont isolées des données historiques et des applications.

Durée mesurée du premier lancement, démarrage Spark et contrôles inclus : **82,158 s**. Durée de la relance avec checkpoint : **57,688 s**. Le déclencheur était réglé à deux secondes, mais Spark a signalé plusieurs batches plus lents, environ 3,5 à 12 secondes chacun. La durée de la relance inclut surtout le démarrage et l'arrêt de Spark ; aucun nouvel événement n'y a été traité.

## Problèmes et limites observés

La première exécution a émis un avertissement Spark UI lié à l'accès à des JAR de l'installation Python Windows. L'UI a ensuite été désactivée dans le script ; le flux, les snapshots et les contrôles ont fonctionné. Spark a aussi averti que l'exécution dépassait le déclencheur de deux secondes ; celui-ci est une cadence demandée, pas une garantie de latence.

**Anomalie de fermeture :** les deux commandes PowerShell ont affiché `RUN_RESULT` avec tous les contrôles réussis, puis `ERROR: Access denied` à la fermeture de l'environnement et ont retourné un code shell 1. Aucun traceback Python n'a été émis. Les neuf commits du checkpoint, les neuf snapshots, le manifeste final et la relance sans doublon sont présents et vérifiés. L'origine exacte du message de fermeture reste à diagnostiquer ; le code de retour n'est donc pas présenté comme un succès propre. Pour un traitement automatisé, cette anomalie doit être résolue ou surveillée séparément du statut des artefacts. Elle ne change pas les sommes observées de 7B.

Le Python 3.11 fonctionnel est dans `%TEMP%` et n'est pas garanti à long terme. La démonstration ne couvre que les 1er et 2 octobre ; elle ne valide ni le changement d'heure de fin octobre, ni la gestion d'un événement retardé. Ces essais appartiennent à 7C, qui n'a pas été commencée.

## Batch et micro-batch, en termes simples

En **batch processing**, Spark lit d'un coup un ensemble de données déjà disponible et calcule un résultat final. En **micro-batch processing**, Spark attend les nouveaux fichiers ; à chaque déclenchement, il lit seulement les nouveaux événements, met à jour son état et produit un nouvel état provisoire. Ici, les neuf fichiers sont arrivés l'un après l'autre : les compteurs sont passés de 48 à 388, puis le dernier état a été validé par comparaison batch.
