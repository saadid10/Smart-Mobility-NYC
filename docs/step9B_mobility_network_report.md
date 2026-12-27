# Étape 9B — Mobility Network

**Périmètre exclusif : octobre 2026.** La page `#/network` lit les artefacts GraphX validés en 6B, 6C et 6D. Les quatre mois de Demand Analytics ne sont pas le périmètre du graphe. Aucun calcul Spark, GraphX, ML ou streaming n'a été relancé.

## Sources et contrat de lecture

- Export 6B : `data/processed/graph/2026-10/20261214T195654Z-a41f309d/` (`vertices.parquet`, `edges_od.parquet`, `run_manifest.json`).
- Analyse 6C : `data/processed/graph/2026-10/analysis-20261214T200618Z-38fc67fa/` (`vertex_metrics.parquet`, `top_corridors.parquet`, `graph_summary.json`, `analysis_manifest.json`).
- Géométries TLC locales : `frontend/public/taxi_zones_4326.geojson`, identiques au référentiel validé des 263 zones géographiques.

Le backend lit ces petits exports avec PyArrow et les garde en mémoire dans un seul cache de service. Il vérifie au chargement que les nombres de sommets, d'arêtes, de trajets et de boucles correspondent au résumé validé. Les réponses portent toutes `source.period=2026-10` et les chemins des deux runs. Aucun des 4,36 millions de trajets nettoyés n'est lu lors d'une requête HTTP.

| Mesure GraphX globale | Valeur validée |
| --- | ---: |
| Sommets TLC | 263 |
| Arêtes OD orientées | 37 135 |
| Trajets représentés | 4 337 309 |
| Arêtes en boucle | 247 |
| Trajets en boucle | 171 843 |
| Arêtes hors boucle | 36 888 |
| Composantes connexes faibles | 6 |
| Sommets isolés | 5 : 103, 104, 105, 110, 199 |

Le premier corridor est **237 Upper East Side South → 236 Upper East Side North : 29 766 trajets** ; l'inverse est un corridor distinct de **25 542** trajets. Le premier PageRank topologique est **132 JFK Airport : 1,698467**. Le PageRank est calculé sur la topologie dirigée, sans pondération par le nombre de trajets et sans boucles. Les degrés comptent les voisins distincts hors boucles ; les strengths comptent les trajets et incluent les boucles. Les composantes sont faibles, pas des communautés ni des composantes fortement connexes. Les filtres d'affichage ne recalculent aucune de ces mesures globales.

## API et performance

Les nouvelles routes sont documentées par OpenAPI (`/docs`) et dans `backend/README.md` : `/api/graph/summary`, `/vertices`, `/vertices/{id}`, `/edges`, `/vertices/{id}/flows`, `/corridors`, `/pagerank` et `/components`. Les réponses de flux sont triées par volume, limitées à 100 lignes et paginées par `offset`. Les boucles restent dans les métriques et sont indiquées comme volumes exclus des lignes cartographiques.

Mesure ponctuelle dans le processus Python : chargement initial des exports **235,6 ms**, mémoire résidente de **82,0 à 94,3 Mo** ; sélection des flux entrants de la zone 132 après chargement **1,5 ms**. Les temps HTTP et de rendu navigateur ne sont pas inclus. La carte n'affiche jamais simultanément les 37 135 arêtes : elle limite les lignes à Top 10, 20, 50 ou 100.

## Interface

La page reprend la sidebar, les panneaux, les couleurs et les conventions Dark Data Intelligence. Elle comprend quatre KPI, carte MapLibre, filtres zone/direction/Top N, corridors interactifs, PageRank, détails du sommet, degrés et volumes entrants/sortants, six composantes et isolés. Les arcs relient les centroïdes TLC ; leur épaisseur suit le nombre de trajets. Un point marque la destination. **Ces lignes représentent des relations OD, pas les itinéraires routiers empruntés.** Les 247 boucles ne sont jamais dessinées comme des déplacements entre zones distinctes.

La carte réutilise les délais, la validation des 263 géométries, le worker local et le fond sombre de repli de 9A.1. Les états de chargement, d'erreur et de liste vide sont présents. Un sommet isolé reste sélectionnable : ses degrés et volumes sont nuls, sans ligne OD. La disposition mobile à 390 px n'a pas de débordement horizontal.

## Validation

- Tests backend ciblés : nombres et conservation des trajets, PageRank, corridors, entrants/sortants, boucles, pagination, composantes et sommets isolés.
- Tests frontend ciblés : paramètres des filtres, construction des arcs orientés, conservation des volumes et exclusion des boucles.
- Contrôle Edge par DevTools : 263 géométries et 20 flux au départ, JFK entrant Top 10, puis sommet isolé 103 avec zéro ligne. Les KPI d'octobre restent visibles. Le navigateur a rechargé Overview (4 359 650 pickups d'octobre) et Demand Analytics (15 427 659 pickups des quatre mois et carte prête) sans régression constatée.
- Avec `tiles.openfreemap.org` bloqué volontairement, les 263 limites et les 20 flux restent visibles sur fond sombre local.
- Captures : `artifacts/step9b_network_desktop.png`, `artifacts/step9b_network_fallback.png`, `artifacts/step9b_network_mobile.png`.
- Suite complète finale : **15 tests backend** et **9 tests frontend** réussis ; `oxlint` sans avertissement ; build TypeScript/Vite réussi. Vite conserve son avertissement de taille des bundles MapLibre/Recharts, déjà présent en 9A.

Exécuter depuis la racine du projet :

```powershell
cd backend
& 'C:\Users\Mahdi\AppData\Local\Temp\smart-mobility-python311\python.exe' -m pytest -q tests
& 'C:\Users\Mahdi\AppData\Local\Temp\smart-mobility-python311\python.exe' -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

Dans un autre terminal :

```powershell
cd frontend
& 'C:\Program Files\nodejs\npm.cmd' test
& 'C:\Program Files\nodejs\npm.cmd' run lint
& 'C:\Program Files\nodejs\npm.cmd' run build
& 'C:\Program Files\nodejs\npm.cmd' run dev -- --host 127.0.0.1
```

Le test navigateur reproductible est `frontend/tests/networkBrowserCheck.mjs` avec Edge DevTools sur le port 9224. La version normale, `BLOCK_TILES=1` et `MOBILE=1` ont été exercées. L'étape 9B s'arrête ici ; 9C et 9D ne sont pas commencées.
