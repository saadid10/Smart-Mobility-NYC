# R01 — Environnement Python du projet : validé localement

## État vérifié depuis cette session

L'utilisateur a créé `.venv` à la racine du projet depuis son terminal PowerShell. `C:\Users\Mahdi\Desktop\ProjetSparkIADATA\.venv\pyvenv.cfg` indique `version = 3.11.9` et pointe vers l'alias WindowsApps `C:\Users\Mahdi\AppData\Local\Microsoft\WindowsApps\PythonSoftwareFoundation.Python.3.11_qbz5n2kfra8p0\python.exe`. Dans le terminal utilisateur, `sys.base_prefix` pointe vers l'installation permanente `C:\Program Files\WindowsApps\PythonSoftwareFoundation.Python.3.11_3.11.2544.0_x64__qbz5n2kfra8p0`. Aucun autre Python n'a été installé.

**Limite de cette session Codex :** l'exécutable Store de base existe mais son lancement renvoie `The file cannot be accessed by the system`. Le lancement direct de `.venv\Scripts\python.exe` renvoie `Unable to create process using ...` et le code **101**, car la `.venv` dépend de ce même exécutable. Les résultats ci-dessous ont donc été exécutés et rapportés par l'utilisateur dans son terminal normal ; Codex a vérifié la présence et le contenu du verrou sur disque, sans répéter les tests.

L'ancien Python `%TEMP%\smart-mobility-python311\python.exe` et l'installateur Python.org précédemment téléchargé restent présents ; ils n'ont pas été utilisés pour créer cette `.venv` et ne sont plus nécessaires pour R01. L'essai antérieur d'installation utilisateur avait renvoyé le code 5 ; une demande d'exécution élevée avait été rejetée automatiquement par la politique de sandbox. Aucun PATH global ni autre Python n'a été modifié.

## Versions et contraintes

`requirements-lock-tested.txt`, produit après `R01_CHECKS_OK`, existe à la racine et contient **42 versions verrouillées**. Versions principales constatées dans ce fichier : PySpark 4.2.1, PyArrow 24.0.0, GeoPandas 1.2.1, FastAPI 0.141.1, Uvicorn 0.46.0, Requests 2.33.1, BeautifulSoup 4.14.3, tqdm 4.67.3, pandas 2.2.3, Pydantic 2.13.4, pytest 9.1.1, httpx 0.28.1, Starlette 1.10.0 et pip 24.0. `constraints-tested-temp.txt` a servi de contrainte de reconstruction ; le verrou décrit la `.venv` réellement testée.

Java 17.0.12, Spark 4.2.1, Scala embarqué 2.13.18, Node 24.12.0 et npm 11.6.2 ont été vérifiés pendant 8-PRE ; aucun traitement lourd n'a été relancé. Sous la `.venv` permanente, l'utilisateur rapporte : installation des dépendances réussie, `IMPORTS_OK`, `pip check` sans dépendance cassée, **7/7 tests backend, 4/4 tests D01, 2/2 tests T01**, `PYSPARK_WORKER_OK`, driver et worker pointant tous deux vers `.venv\Scripts\python.exe`, arrêt Spark réussi et marqueur final `R01_CHECKS_OK`. Le seul avertissement backend est une dépréciation Starlette/httpx, sans échec.

## Procédure pour les prochaines exécutions dans le terminal normal

```powershell
Set-Location 'C:\Users\Mahdi\Desktop\ProjetSparkIADATA'
& .\scripts\verify_r01.ps1
```

Le script utilise **exclusivement** `.venv\Scripts\python.exe`. Cette commande sert à revérifier l'environnement si des dépendances changent ; elle n'est pas nécessaire pour clôturer R01 aujourd'hui. Si le sandbox Codex bloque Python Store lors d'une étape future, exécuter la commande de cette étape depuis ce même terminal normal, avec l'interpréteur explicite et les variables PySpark indiquées ci-dessous, puis conserver la sortie et le code de retour dans le rapport du run.

Si la politique PowerShell interdit le script, lancer uniquement pour ce processus :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\verify_r01.ps1
```

## Commandes d'usage

Dans un nouveau PowerShell à la racine du projet :

```powershell
$venvPython = (Resolve-Path '.\.venv\Scripts\python.exe').Path
$env:PYSPARK_PYTHON = $venvPython
$env:PYSPARK_DRIVER_PYTHON = $venvPython
& $venvPython scripts\test_pyspark_worker.py
```

Pour les futurs scripts Spark, conserver ces deux variables et utiliser `& $venvPython scripts\NOM_DU_SCRIPT.py` seulement après validation de l'étape concernée. Pour FastAPI, depuis la racine du projet :

```powershell
Push-Location backend
& ..\.venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

`.gitignore` exclut `.venv/`. R01 est **clos pour l'environnement PowerShell local**, sur la base des résultats rapportés par l'utilisateur et du verrou constaté. L'inaccessibilité de Python Store depuis le sandbox Codex reste une limite d'exécution de l'agent, sans invalider les contrôles locaux. Aucune donnée, modèle ou sortie historique n'a été modifié pendant cette reprise R01.
