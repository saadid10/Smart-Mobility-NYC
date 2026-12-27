# Étape 9A — Demand Analytics

**Statut : implémentation et contrôles automatisés terminés.** Périmètre historique : janvier, avril, juillet et octobre 2026 uniquement. Il ne s'agit pas d'une couverture annuelle continue.

## Sources et conservation

L'API lit `data/processed/hourly_demand_2026_seasons_v1.parquet`, partitionné par `year=2026/month=1,4,7,10`, avec PyArrow et les seules colonnes `PULocationID`, `pickup_date`, `hour`, `pickup_count`, `Borough`, `Zone`. Le manifeste source est `data/processed/step8c_manifest_v1.json`. Les huit fichiers Parquet ont été contrôlés par taille et SHA-256 contre ce manifeste dans les tests. Aucun trajet brut ou nettoyé n'est chargé dans FastAPI ; Spark n'est pas lancé par l'API.

| Mois | Cellules zone-heure | Pickups éligibles | Jours observés | Moyenne par jour |
| --- | ---: | ---: | ---: | ---: |
| Janvier | 195 672 | 3 718 951 | 31 | 119 966,16 |
| Avril | 189 360 | 3 825 196 | 30 | 127 506,53 |
| Juillet | 195 672 | 3 523 862 | 31 | 113 672,97 |
| Octobre | 195 672 | 4 359 650 | 31 | 140 633,87 |
| **Total des quatre mois** | **776 376** | **15 427 659** | **123** | **125 428,12** |

Les valeurs de référence de l'étape 8 sont 15 452 332 trajets bruts, 15 452 230 trajets nettoyés et 15 427 659 pickups géographiques éligibles. La grille contient 263 zones TLC, EWR inclus, et 332 648 cellules à demande nulle. Les zones spéciales 264 et 265 ne figurent pas dans cette grille. Les nombres de trajets ne sont pas des KPI calculés sur la grille : ils restent des références documentaires de l'étape 8.

## Application

La page `#/demand` conserve la sidebar et le thème Dark Data Intelligence. Elle présente des KPI, une courbe journalière avec coupure visuelle entre les mois absents, un profil horaire, les totaux et moyennes journalières par mois, une heatmap heure × jour de semaine, la carte TLC interactive, les classements des zones et boroughs et une comparaison ouvrables/week-end. Les filtres mois, borough, zone, date et heure s'appliquent à toutes les visualisations. Les cartes utilisent le GeoJSON TLC local. Les cellules à zéro sont distinguées des cellules sans données ; une sélection limitée à une période absente affiche un état vide. Les états de chargement et d'erreur sont présents. Les composants restent navigables au clavier via boutons, liens et champs natifs.

L'Overview conserve ses visuels historiques d'octobre et affiche un lien vers le catalogue quatre mois. Les métriques GBT visibles sur l'Overview restent explicitement attribuées à octobre. Les résultats GraphX et Streaming n'ont pas été modifiés.

## API

`GET /api/demand/analytics` est documenté dans OpenAPI (`/docs`) et dans `backend/README.md`. Paramètres : `month=all|2026-01|2026-04|2026-07|2026-10`, `borough`, `zone_id`, `start_date`, `end_date`, `hour`. La réponse contient le périmètre, la source, les unités, les KPI et toutes les séries de la page. Les dates civiles `pickup_date` et `hour` sont utilisées dans le fuseau `America/New_York` ; aucun décalage fixe n'est appliqué à `pickup_hour`. Le champ `elapsed_ms` mesure le calcul serveur de la réponse, sans le transport HTTP ni le rendu navigateur.

## Validation et performance

- Tests backend : **11 réussis** (`python -m pytest -q tests`), y compris les 7 tests historiques. Les totaux mensuels, les 776 376 clés de grille et les sommes des KPI, séries, classements et carte concordent. Les SHA-256 et tailles des huit parts sont égaux au manifeste 8C.
- Tests frontend : **2 réussis** (`npm.cmd test`) ; requête de filtrage et conservation du statut zéro dans les données cartographiques.
- `npm.cmd run build` : TypeScript et Vite réussis. `npm.cmd run lint` : réussi, sans erreur. Les bundles MapLibre et Recharts dépassent l'avertissement de 500 Ko de Vite ; leur chargement mérite une optimisation ultérieure si l'usage le justifie.
- Mesure locale dans le processus Python : mémoire résidente de **81,8 à 163,6 Mo** lors du premier balayage quatre mois ; réponse calculée en **7 600,2 ms**. Le filtre avril/Queens a pris **923,8 ms**, avec **166,8 Mo** résidents. Ce sont deux mesures ponctuelles, pas un benchmark de charge concurrente. L'API lit les mois séquentiellement par lots de 32 768 lignes et ne conserve pas les trajets.

Un rendu réel sous Edge sans interface a confirmé la page, les chiffres, les graphiques et les classements (`artifacts/step9a_demand_full.png`). La carte MapLibre est restée en chargement dans ce navigateur sans interface, où l'accélération graphique était indisponible ; un délai de chargement affiche désormais une erreur explicite. La carte et la mise en page mobile restent à vérifier dans un navigateur interactif normal à `http://127.0.0.1:5173/#/demand` : fond de carte, polygones, sélection, infobulles et recadrage après filtre.

## Commandes de démarrage et contrôle Windows

Depuis la racine du projet, utiliser l'interpréteur Python déjà validé localement et les dépendances existantes :

```powershell
cd backend
& 'C:\Users\Mahdi\AppData\Local\Temp\smart-mobility-python311\python.exe' -m pytest -q tests
& 'C:\Users\Mahdi\AppData\Local\Temp\smart-mobility-python311\python.exe' -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

Dans un second terminal :

```powershell
cd frontend
& 'C:\Program Files\nodejs\npm.cmd' test
& 'C:\Program Files\nodejs\npm.cmd' run lint
& 'C:\Program Files\nodejs\npm.cmd' run build
& 'C:\Program Files\nodejs\npm.cmd' run dev -- --host 127.0.0.1
```

Le parcours automatique principal est `#/demand` ; `#/overview` reste le module historique d'octobre. Aucun travail 9B, 9C ou 9D n'a été commencé.
