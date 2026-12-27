# Étape 9C.2 — Tooltips cartographiques

## Correction

- Les cartes Overview et Demand Analytics partagent désormais un tooltip MapLibre sombre sur les zones TLC en 2D et en 3D.
- AI Forecasting affiche la zone, le borough, l'identifiant TLC, la métrique sélectionnée, les autres indicateurs réels, le nombre d'observations et la période. Le survol des colonnes deck.gl reprend le même composant.
- Mobility Network affiche les zones et les corridors OD en 2D, ainsi que les arcs deck.gl en 3D. Le tooltip des corridors donne l'origine, la destination, le volume réel de trajets et la période d'octobre 2026. Sa position est bornée dans la carte et il passe au-dessus des arcs.
- Le fond des popups et leurs pointes utilisent `#111C2E`. Texte principal `#F1F5F9`, secondaire `#94A3B8`, valeurs `#2DD4BF`, bordure `#334155`, rayon 8 px. Les boutons et curseurs de carte suivent ces couleurs.

## Vérification

Le script `frontend/tests/visual_validation.mjs` a ouvert les quatre pages dans Microsoft Edge en mode headless, avec WebGL SwiftShader. Les réponses API de validation proviennent des exports locaux sauvegardés ; aucune donnée scientifique n'a été modifiée. Pour chaque carte, les modes 2D et 3D ont été contrôlés au survol : présence du tooltip, couleurs calculées du fond, du texte, de la valeur et de la pointe, ainsi que position à l'intérieur de la carte. Les arcs 3D ont été vus sur la capture Mobility Network.

Captures : `artifacts/step9C2/overview_{3d,2d}_tooltip.png`, `demand_{3d,2d}_tooltip.png`, `forecast_{3d,2d}_tooltip.png`, `network_{3d,2d}_tooltip.png`.

`npm.cmd run lint` : réussi sans avertissement. `npm.cmd run build` : réussi. Vite signale uniquement la taille de certains chunks existants.

Le fond de carte distant a parfois été indisponible pendant la validation Edge ; le fond local de secours et les géométries TLC sont restés interactifs. Aucun traitement Spark ni entraînement MLlib n'a été lancé.
