# Étape 9A.1 — Rétablissement de la carte Demand Analytics

## Diagnostic

Le GeoJSON local `frontend/public/taxi_zones_4326.geojson` répond en HTTP 200 (4 468 376 octets). Son SHA-256 est identique au référentiel `data/processed/taxi_zones_4326.geojson`. Il contient 265 entrées TLC, dont **263 géométries distinctes** et les deux zones spéciales sans géométrie. Le module worker MapLibre est servi en HTTP 200 par Vite et présent dans le build (524 269 octets). La carte dispose d'un conteneur non nul : environ 670 × 526 px dans le navigateur de vérification.

Le défaut déterminant se trouvait dans l'initialisation : `Promise.allSettled` attendait la requête du style externe avant de créer MapLibre, sans délai maximal. Le délai de 15 secondes existant ne commençait qu'après cette attente. Ensuite, les limites TLC n'étaient ajoutées qu'au `load` global, qui peut rester en attente de ressources cartographiques externes. Un style ou des tuiles lents pouvaient donc maintenir « Loading map and TLC zones... ». La page démontait aussi la carte à chaque changement de filtre, relançant inutilement le style, le GeoJSON et le worker.

Dans Edge sans interface **après correction**, le style et les tuiles externes ont répondu en HTTP 200, WebGL était disponible et aucune erreur de worker n'a été observée. La requête externe exacte qui a bloqué le navigateur de l'utilisateur n'est pas identifiable depuis cet environnement. La console a seulement signalé un motif de sprite `wood-pattern` absent, sans effet sur l'affichage des géométries ; un 404 de ressource mineure a également été observé.

## Correction ciblée

- Le style externe expire après 3,5 s et le GeoJSON local après 10 s. Le délai global de 20 s commence avant les requêtes.
- Les 263 géométries sont validées avant l'ajout de la source. Les couches TLC sont ajoutées à `style.load`, sans attendre l'achèvement des tuiles externes.
- Si le style distant ne devient pas utilisable sous 7 s, MapLibre passe au fond sombre local avec les polygones TLC. Les erreurs de GeoJSON, dimensions, worker ou WebGL produisent un message explicite.
- La carte reste montée pendant le rafraîchissement des filtres : elle conserve le worker et les limites locales, puis actualise les états et couleurs des zones avec les nouveaux volumes.
- Le thème, la sidebar, la disposition, les contrôles, le fond sombre et la légende restent identiques.

## Vérifications

Un contrôle navigateur par protocole DevTools a confirmé : carte prête, 263 géométries, conteneur non nul et absence de chargement infini. La capture avec les tuiles disponibles est `artifacts/step9a1_map_fixed.png`. En bloquant volontairement `tiles.openfreemap.org`, la carte reste visible et colorée sur fond local (`artifacts/step9a1_map_local_fallback.png`). En bloquant le GeoJSON local, un message d'erreur remplace le chargement.

Les filtres conservent la carte prête et actualisent les valeurs réelles : maximum de coloration **686 874** pickups sur les quatre mois, **160 343** en janvier, **152 586** pour Queens en janvier et **152 586** pour la zone 132 sélectionnée. Le KPI janvier affiche **3 718 951** pickups. Les statuts `available`, `zero`, `missing` et `outside` sont contrôlés par test ciblé. Aucun nouveau téléchargement cartographique n'a été observé lors de ces changements de filtres après maintien du composant.

Les vérifications finales passent : **5 tests frontend**, **4 tests backend 9A**, lint sans avertissement, build TypeScript/Vite réussi et contrôle navigateur DevTools avec assertions sur les quatre états de filtres. Le build conserve son avertissement existant concernant la taille des bundles MapLibre/Recharts. Aucun dataset, modèle ou résultat Spark n'a été modifié. Aucun travail 9B n'a été commencé.

Pour reproduire le contrôle navigateur, démarrer FastAPI et Vite comme indiqué dans le rapport 9A, puis lancer Edge sans interface avec `--remote-debugging-port=9223`. Exécuter `node frontend/tests/mapBrowserCheck.mjs` depuis la racine ; définir `BLOCK_TILES=1` ou `BLOCK_GEO=1` pour les scénarios de repli.
