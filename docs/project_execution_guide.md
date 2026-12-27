# Guide d'exécution reproductible — Windows, étape 10A

## Préparer le projet

Utiliser une copie complète du projet et ouvrir **PowerShell normal** à sa racine. Le dashboard lit les exports scientifiques validés ; le dépôt seul, sans `data/processed/` et `data/streaming_replay/`, ne suffit pas. Ne régénérer ni modèles ni checkpoints pour une simple démonstration. Matériel cible : Windows, 8 Go de RAM, GTX 1050 Ti. Prérequis historiques : Python 3.11.9, Java 17, Node.js/npm ; le verrou Python est `requirements-lock-tested.txt`, celui du frontend est `frontend/package-lock.json`. Les traitements Spark/Scala historiques sont documentés dans les rapports 6–8 et ne sont pas nécessaires au démarrage de l'interface.

Les artefacts nécessaires au dashboard sont : `data/processed/hourly_demand.parquet`, `ml_predictions.parquet`, `hourly_demand_2026_seasons_v1.parquet`, `step8c_manifest_v1.json`, `step8e_v1/`, les exports GraphX indiqués dans `backend/app/core/config.py`, `taxi_zones_4326.geojson`, `data/streaming_replay/monitor_exports/` et `frontend/public/taxi_zones_4326.geojson`. Les données brutes ne sont pas lues par FastAPI. Si les gros fichiers sont distribués séparément, copier l'archive validée sans écraser l'original, conserver les manifestes et exécuter le vérificateur ci-dessous. Le dépôt n'a pas de lien de téléchargement d'artefacts garanti ; demander l'archive contrôlée au responsable du projet.

```powershell
# Depuis la racine du projet ; ne pas utiliser l'alias Python Microsoft Store.
.\.venv\Scripts\python.exe --version
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\check_dashboard.ps1
.\.venv\Scripts\python.exe scripts\step10a_verify_artifacts.py
```

Si `.venv` n'existe pas sur une **nouvelle machine**, installer un Python 3.11.9 stable puis créer l'environnement seulement sur cette nouvelle copie et installer le verrou : `py -3.11 -m venv .venv`, `.\.venv\Scripts\python.exe -m pip install -r requirements-lock-tested.txt`. L'audit 10A n'a pas recréé l'environnement existant. Pour le frontend : `Set-Location frontend; npm.cmd ci; Set-Location ..`. Ne pas lancer ces commandes d'installation si l'environnement du projet est déjà présent et sain.

## Démarrer, dans deux terminaux PowerShell

```powershell
# Terminal 1, depuis la racine : FastAPI. Le script détecte le port occupé sans tuer de processus.
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\start_backend.ps1
```

```powershell
# Terminal 2, depuis la racine : Vite.
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\start_frontend.ps1
```

Ouvrir `http://127.0.0.1:5173/#/overview` dans Edge. L'API répond sur `http://127.0.0.1:8000`, la documentation OpenAPI sur `/docs`. Les scripts utilisent `$PSScriptRoot` et ne dépendent pas du nom d'utilisateur ou de l'emplacement de la copie. Ils signalent un port déjà occupé ; identifier un serveur inconnu avant de le fermer manuellement. Si la politique de sécurité interdit `-ExecutionPolicy Bypass`, utiliser la politique autorisée par votre établissement ou les commandes Python/npm directes, sans changer la politique globale.

```powershell
Invoke-RestMethod http://127.0.0.1:8000/api/health
Invoke-RestMethod http://127.0.0.1:8000/api/streaming/summary
Invoke-RestMethod http://127.0.0.1:8000/api/demand/analytics?month=2026-01
```

`/api/health` doit indiquer `status=ok` et `spark_initialized=false`. Le résumé streaming doit décrire le rejeu historique, 24 micro-batches et 145 831 événements. Ne pas afficher « Live » : l'animation est dans le navigateur, pas un flux externe actif.

## Vérifier sans traitement massif

```powershell
# Racine du projet : le PYTHONPATH évite ModuleNotFoundError: No module named 'app'.
$env:PYTHONPATH = (Join-Path (Get-Location) 'backend')
.\.venv\Scripts\python.exe -m pytest backend\tests -q
.\.venv\Scripts\python.exe -m pytest scripts\test_step8d_protocol.py scripts\test_temporal_contract.py -q
.\.venv\Scripts\python.exe scripts\step10a_verify_artifacts.py
Set-Location frontend
npm.cmd test
npm.cmd run lint
npm.cmd run build
```

La commande de tests scientifiques ci-dessus inclut un test temporel sur **trois lignes synthétiques** qui ouvre Spark `local[1]`. Il ne lance aucun pipeline de données du projet. Pour éviter toute session Spark lors d'une simple démonstration, omettre cette commande ou ajouter `-k "not test_arrow_and_spark_parquet"` ; les tests backend/frontend et le vérificateur PyArrow restent utilisables. Les scripts historiques de pipeline Spark n'ont pas été relancés en 10A. Les captures Edge automatisées de 10A sont dans `artifacts/step10A/`. Pour la vérification manuelle : parcourir les cinq pages, sélectionner une zone et basculer 2D/3D, utiliser Fullscreen et les tooltips, rejouer les batches 0–23 avec Pause/Reset puis vérifier 145 831 et 24/24. La carte reste utilisable avec ses limites TLC locales si les tuiles externes échouent.

## Diagnostic

- `ModuleNotFoundError: app` : lancer pytest depuis la racine avec `PYTHONPATH=backend` comme ci-dessus.
- Python `.venv` inaccessible dans un terminal : exécuter `& .\.venv\Scripts\python.exe --version` dans votre PowerShell normal, puis vérifier les droits/antivirus ; ne pas substituer silencieusement l'alias Microsoft Store.
- Port 8000 ou 5173 occupé : `Get-NetTCPConnection -LocalPort 8000,5173 -State Listen | Select-Object LocalPort,OwningProcess`, puis `Get-CimInstance Win32_Process -Filter "ProcessId = <PID>"` après avoir remplacé le PID. Ne tuer aucun processus non identifié.
- Tuiles externes absentes : les limites TLC locales restent disponibles ; vérifier la connexion uniquement si le fond routier est requis.
- Après remplacement **autorisé** d'un export : arrêter puis redémarrer FastAPI pour vider ses caches en mémoire, contrôler de nouveau les empreintes.

La preuve détaillée des contrôles et leurs limites figurent dans [le rapport 10A](step10A_final_validation_report.md).
