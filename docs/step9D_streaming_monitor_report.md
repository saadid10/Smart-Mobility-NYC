# Étape 9D — Streaming Monitor

## Périmètre et source

La page `#/streaming` visualise exclusivement le rejeu historique local du **1er octobre 2026**. Source immuable : `data/streaming_replay/monitor_exports/step7D_20261215T143653Z_938c2ad4/` (`monitor.json`, `frames.json`, `audit.json`). Les 24 états sauvegardés servent de positions de lecture. Les KPI finaux sont **145 831 événements, 145 634 pickups géographiques, 197 événements de zones spéciales, 24 batches et 24 commits**. La comparaison batch versus streaming est identique sur **3 332 cellules détaillées**. L'arrêt contrôlé suit le batch 11 ; le batch 12 commence après reprise depuis le même checkpoint. Aucun dataset, checkpoint, modèle ou résultat scientifique n'a été modifié.

## Implémentation

`backend/app/services/streaming_service.py` lit les JSON une fois avec un cache borné à un export et vérifie les IDs, les compteurs des frames et les totaux de l'audit. `backend/app/api/streaming_routes.py` expose summary, batches, batch individuel, timeline, zones courantes/cumulatives, série d'une zone, recovery et consistency. Les réponses de carte contiennent seulement les comptes par zone nécessaires à l'image demandée. Aucun endpoint ne démarre Spark.

`frontend/src/pages/StreamingMonitorPage.tsx` présente les KPI synchronisés, la carte TLC réutilisée de 9C, le rejeu 0,5× à 4×, les graphiques, la table des commits et les panneaux de reprise/validation. `useStreamingReplay.ts` fait avancer un index de frame : les compteurs sont lus du batch et les zones correspondantes sont chargées puis appliquées dans un même état. Le retour en arrière et Reset relisent l'état enregistré ; ils ne soustraient ni n'ajoutent des événements dans le navigateur. Les timers sont nettoyés au changement de page. Les durées et débits Spark affichés dans la table viennent des mesures enregistrées dans `monitor.json` ; la vitesse d'animation est identifiée séparément.

Le contrôle d'extrusion de `DemandMap` est réutilisé sans recréer la carte à chaque batch. La carte conserve sa géométrie TLC locale et son fallback 2D. Les couleurs et hauteurs encodent les nombres réels de pickups ; aucune position GPS individuelle ou trajectoire de taxi n'a été générée.

## Vérifications exécutées

- `npm.cmd test` : **14 tests réussis**, dont trois nouveaux tests de l'export 7D. Ils vérifient les 24 IDs/heures, les cumuls, les sommes géographiques, la frontière 11/12 et la comparaison exacte ; les tests des pages précédentes passent également.
- Suite `backend/tests` : **25 tests réussis**, dont cinq tests ciblés 9D sur les routes FastAPI et les 24 états cartographiques. Exécutée avec l'interpréteur Python 3.11 temporaire déjà présent dans `%TEMP%/smart-mobility-python311` et `PYTHONPATH=backend`.
- `npm.cmd run lint` : réussi sans avertissement.
- `npm.cmd run build` : réussi. Vite conserve un avertissement de taille de chunks, sans erreur de compilation.
- `node tests/streamingBrowserCheck.mjs` : réussi dans **Microsoft Edge headless avec WebGL SwiftShader**. Le test contrôle Play/Pause/Reset, les pas avant/arrière, un changement de vitesse pendant la lecture sans double comptage, le scope de carte, la sélection d'une zone, le passage 2D/3D, la frontière de reprise et les compteurs finaux. Les images montrent de vraies extrusions 3D.
- Le même parcours Edge a réussi avec **FastAPI réel** : le backend lisait l'export 7D sur le port 8001, les requêtes du navigateur vers 8000 étant relayées par Playwright vers 8001 car 8000 était déjà occupé. `GET /api/streaming/summary` a renvoyé 145 831 / 145 634 / 197 et `active_spark_query=false`.

Les captures Edge sont dans `artifacts/step9D/` : `initial.png`, `running.png`, `dynamic_3d.png`, `checkpoint_boundary.png`, `checkpoint_panel.png`, `final.png`, `final_full.png`, `mobile.png` et `mobile_map.png`. Cette première série utilise un harnais de test qui sert les JSON 7D sauvegardés à la place de FastAPI. La **seconde série**, sous `artifacts/step9D/real_api/`, montre les états principaux avec les réponses de l'API FastAPI réelle.

Les tests FastAPI ciblés sont dans `backend/tests/test_streaming_api.py`. L'exécutable `.venv` pointe vers le Python Microsoft Store 3.11 et ne peut pas être lancé dans ce sandbox. L'interpréteur Python 3.11 temporaire, déjà installé pour les validations antérieures, a permis d'exécuter les tests et de lancer FastAPI sans modifier `.venv` ni installer de dépendance. Dans le PowerShell Windows normal, utiliser `.venv` comme ci-dessous.

## Vérification dans le PowerShell Windows normal

Depuis la racine du projet, dans deux terminaux :

```powershell
$env:PYTHONPATH = "$PWD\backend"
& .\.venv\Scripts\python.exe -m pytest backend/tests -q
& .\.venv\Scripts\python.exe -m uvicorn app.main:app --app-dir backend --host 127.0.0.1 --port 8000
```

```powershell
cd frontend
npm.cmd test
npm.cmd run lint
npm.cmd run build
npm.cmd run dev -- --host 127.0.0.1 --port 5173
```

Ouvrir `http://127.0.0.1:5173/#/streaming` dans Edge. Vérifier l'état initial à zéro, Play/Pause, la frontière après le batch 11 (**42 350 événements**), le premier batch repris 12 (**48 484**), puis le batch 23 (**145 831 = 145 634 + 197**). Tester les scopes current/cumulative et les modes 2D/3D. L'API peut être inspectée à `http://127.0.0.1:8000/docs` ; `GET /api/streaming/summary` doit confirmer `active_spark_query=false`.

## Limites

La validation 7D démontre la conservation et la concordance sur **une exécution locale avec arrêt contrôlé**. Elle ne prouve pas la reprise après panne brutale, la tolérance aux pannes sur cluster ou la scalabilité distribuée. L'interface n'est pas un moniteur live de taxis. Les horodatages historiques, les commits Spark et l'animation du navigateur restent distincts.
