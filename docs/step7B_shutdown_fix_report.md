# Étape 7B.1 — diagnostic de fermeture Structured Streaming

## Cause établie

Les journaux 7B plaçaient `ERROR: Access denied` **après** `RUN_RESULT`, sans traceback Python. Un test minimal Spark, sans streaming ni données, a reproduit la même séquence. Une trace de création de sous-processus (`docs/step7B_shutdown_trace.log`) a identifié précisément, après le retour de `spark.stop()`, la commande lancée lors de la fermeture de PySpark :

```text
TRACE_AFTER_STOP
TRACE_POPEN ['cmd', '/c', 'taskkill', '/f', '/t', '/pid', '37980']
ERROR: Access denied
NATIVE_EXIT=0
```

Le PID est celui du lanceur `spark-submit.cmd` créé par PySpark pendant ce test. Le message provient du **`taskkill` de nettoyage du sous-processus Spark**, et non d'une exception dans la requête ou dans `spark.stop()`. Un processus Python de test créé dans la même session a confirmé le refus indépendamment de Spark : `taskkill /f /t /pid <PID du processus de test>` a rendu **code 1**, stderr `ERROR: Access denied`, puis le processus de test a été arrêté par son propre parent Python. `Get-CimInstance Win32_Process` est aussi refusé avec `Access denied` dans cette session. Ces faits établissent une restriction de gestion des processus dans **cet environnement d'exécution** ; ils ne prouvent pas que le même refus se produirait dans un terminal PowerShell ordinaire.

Le code natif du Python Spark minimal était **0** malgré le message tardif de `taskkill`. Les anciens lancements avec `2>&1 | Tee-Object` avaient été rapportés comme code shell 1 ; ils ne capturaient pas explicitement `$LASTEXITCODE` après la pipeline. Les nouveaux lancements propagent le **vrai code natif Python** sans le forcer : `$native = $LASTEXITCODE; ...; exit $native`. Dans les deux validations, `$native=0` et le processus de commande a terminé avec **code 0 réel**. Le message `taskkill` n'a pas été masqué.

## Correction ciblée

Fichier modifié : `scripts/14_run_structured_streaming.py` uniquement. Le bloc `finally` utilise désormais un `try/finally` imbriqué : `spark.stop()` est toujours appelé même si `query.stop()` lève une exception. Après `query.stop()`, le script vérifie `query.isActive` et émet `STREAM_STOPPED` ; après le retour de `spark.stop()`, il émet `SPARK_STOPPED`. Une erreur de ces appels reste une erreur, sans retour 0 forcé. L'agrégation, la copie des neuf fichiers, les snapshots, le checkpoint et les contrôles de conservation sont inchangés. Aucun arrêt de processus système ni changement de permissions Windows n'a été tenté.

Le `taskkill` de PySpark reste hors du contrôle de ce script. Les marqueurs prouvent que les deux appels API d'arrêt sont revenus normalement ; la sortie de `Get-Process` après les tests ne montrait aucun processus Python ni Java Spark restant. Les deux Java visibles appartenaient à l'IDE. L'inventaire détaillé via CIM était indisponible, donc cette conclusion se limite aux processus visibles par `Get-Process`.

## Commandes et validations

Depuis la racine du projet, nouveau run versionné sans toucher au run 7B historique :

```powershell
$p = Join-Path $env:TEMP 'smart-mobility-python311\python.exe'
& $p -B scripts/14_run_structured_streaming.py 2>&1 | Tee-Object -FilePath docs/step7B_shutdown_new_run.log
$native = $LASTEXITCODE
Write-Output "NATIVE_EXIT=$native"
exit $native
```

Run créé : `data/streaming_replay/structured_streaming/20261215T141339Z-a04d1b86/`. Durée de traitement et vérification **80,225 s**. Résultat : **9 micro-batches**, **388 événements**, **384 admissibles**, **4 spéciaux**, **338 cellules**, somme géographique **384**, comparaison batch indépendante **identique**. Neuf snapshots, neuf offsets et neuf commits sont présents. Les marqueurs `STREAM_STOPPED` et `SPARK_STOPPED` sont présents. `NATIVE_EXIT=0` et code de commande **0**.

Reprise du même run, avec le même checkpoint :

```powershell
& $p -B scripts/14_run_structured_streaming.py --run-dir data/streaming_replay/structured_streaming/20261215T141339Z-a04d1b86 2>&1 | Tee-Object -FilePath docs/step7B_shutdown_resume_validation.log
$native = $LASTEXITCODE
Write-Output "NATIVE_EXIT=$native"
exit $native
```

Durée **47,021 s** ; aucun nouveau micro-batch, toujours **9 snapshots**, **9 offsets**, **9 commits** et les mêmes totaux. `STREAM_STOPPED`, `SPARK_STOPPED`, `NATIVE_EXIT=0`, code de commande **0**. Le manifeste final et le dernier Parquet sont relisibles. Le run 7B historique `20261215T140429Z-4f9339a5` et son checkpoint ont été préservés.

Pour reproduire le diagnostic dans un PowerShell ordinaire, exécuter la commande de reprise ci-dessus depuis la racine du projet et relever **à la fois** la ligne `NATIVE_EXIT`, le code de commande (`$LASTEXITCODE` après l'appel direct, ou `$native` après `Tee-Object`) et la présence éventuelle de `ERROR: Access denied`. Cela n'ajoute aucun événement au run existant. Un nouveau rejeu complet doit, lui, être lancé sans `--run-dir` afin de créer un checkpoint distinct.

## Limite restante

Dans cet environnement restreint, PySpark émet encore `ERROR: Access denied` depuis son `taskkill` de fermeture. Le pipeline et les API d'arrêt ont réussi, le vrai code Python est 0 et aucun processus Spark résiduel n'a été observé. La disparition du message dans un terminal Windows ordinaire n'a pas été vérifiée ici. Les phases 7C et 7D n'ont pas été commencées.
