# Étape 6D — Validation finale GraphX et contrat pour Mobility Network

## 1. Décision et périmètre

**L'étape 6 (GraphX) est validée pour le périmètre d'octobre 2026.** Les contrôles 6D ont été exécutés le 14 décembre 2026 par relecture des Parquet et JSON existants avec PyArrow 24.0.0. Aucun calcul Spark, GraphX ou traitement des trajets bruts n'a été relancé en 6D. Les résultats 6B/6C n'ont pas été modifiés.

Runs examinés :

- 6B, export OD : `data/processed/graph/2026-10/20261214T195654Z-a41f309d/` ;
- 6C, métriques GraphX : `data/processed/graph/2026-10/analysis-20261214T200618Z-38fc67fa/`.

## 2. Résumé des phases et environnement

| Phase | Travail validé | Sortie principale |
| --- | --- | --- |
| 6A | Java 17.0.12, Spark 4.2.1, Scala 2.13.18 et GraphX vérifiés sur un petit graphe | `scripts/11_graphx_synthetic_check.scala` et rapport 6A |
| 6B | Agrégation distribuée des trajets en 263 sommets et 37 135 couples OD | `vertices.parquet/`, `edges_od.parquet/`, `excluded_flows.parquet/`, manifeste |
| 6C | Degrés, strengths, boucles, PageRank, composantes faibles et corridors calculés en GraphX | `vertex_metrics.parquet/`, `top_corridors.parquet/`, résumé et manifeste |
| 6D | Relecture indépendante et rapprochement des résultats ; contrat de consommation documenté | Le présent rapport ; aucune nouvelle donnée |

6B a utilisé PySpark 4.2.1 avec Python 3.11.9. 6C a utilisé `spark-shell.cmd`, Spark 4.2.1 / Scala 2.13.18 / Java 17.0.12, en `local[2]`, driver 2 Go et quatre partitions SQL. Les durées mesurées dans les scripts sont **79,515 s** pour 6B et **22,622 s** pour 6C, hors démarrage du shell. En 6D, seul PyArrow a relu les petits datasets agrégés ; aucun pic mémoire de Spark n'a été mesuré pendant cette phase.

## 3. Architecture des données

| Source | Colonnes utiles | Rôle |
| --- | --- | --- |
| 6B `vertices.parquet/` | `id: int64`, `Zone`, `Borough`, `service_zone`, `centroid_lon`, `centroid_lat`, `area_km2` | Référentiel des 263 zones, dont EWR/Newark ; coordonnées des nœuds/corridors |
| 6B `edges_od.parquet/` | `src: int64`, `dst: int64`, `trip_count: int64`, `is_self_loop` | Ensemble exhaustif des 37 135 couples OD admissibles ; sélection d'une zone et de ses destinations |
| 6B `excluded_flows.parquet/` | `reason`, `src`, `dst`, `trip_count` | Comptage explicite des flux vers ou depuis 264/265 hors du graphe |
| 6C `vertex_metrics.parquet/` | `id`, `Zone`, `Borough`, `in_degree`, `out_degree`, `in_strength`, `out_strength`, `self_loop_trips`, `pagerank_topology`, `component_id`, `is_isolated` | Carte et classements de toutes les zones, même isolées |
| 6C `top_corridors.parquet/` | `rank`, `src`, `dst`, libellés et boroughs, `trip_count`, `share_graph_trips` | Top 20 global des corridors orientés hors boucles |
| 6C `graph_summary.json` | Comptes, composantes, top 10 des métriques, top 20 des corridors | Vue de synthèse directement lisible |

Les polygones restent dans `data/processed/taxi_zones_4326.geojson`. La jointure de carte utilise **`LocationID` (GeoJSON) = `id` (métriques)**. Les zones 264 et 265 n'ont pas de polygone et ne font pas partie des 263 sommets. Les dossiers `.parquet/` sont des datasets Spark, contenant ici chacun une petite part Snappy. Aucune base supplémentaire n'est nécessaire pour les sorties 6D.

## 4. Audit final de cohérence

L'audit a recalculé avec PyArrow les métriques de **chaque** sommet à partir des 37 135 arêtes OD : volumes entrants/sortants, voisins distincts hors boucles et trajets intra-zone. Il a recalculé les composantes faibles par parcours non orienté, puis comparé chaque `component_id`. Il a recomposé et comparé les top 10 du résumé et les 20 corridors Parquet, avec leurs noms, rangs, parts et sens. Les scores PageRank n'ont pas été recalculés hors GraphX ; leurs 263 valeurs ont été vérifiées comme finies et non négatives, et leur classement a été comparé entre Parquet et JSON. Le manifeste 6B a été rapproché du SHA-256 enregistré en 6C.

| Contrôle | Valeur observée / résultat |
| --- | --- |
| Sommets 6B et métriques 6C | 263 IDs uniques, mêmes 263 IDs ; EWR inclus, 264/265 exclus |
| Arêtes 6B | 37 135 couples OD uniques, extrémités présentes, poids positifs |
| Boucles | 247 arêtes ; indicateur exact ; 171 843 trajets intra-zone |
| Arêtes hors boucles | 36 888 |
| Conservation des trajets 6B | **4 366 059 = 6 409 + 22 341 + 4 337 309** |
| Conservation des pickups géographiques | **4 359 650 = 4 337 309 + 22 341** |
| Strengths entrants / sortants | **4 337 309 / 4 337 309**, égaux au poids total des arêtes |
| Degrés entrants / sortants | **36 888 / 36 888**, égaux au nombre d'arêtes hors boucles |
| Composantes connexes faibles | **6** : une de 258 sommets et cinq de taille 1 |
| Sommets isolés | **103, 104, 105, 110, 199** ; degrés et strengths nuls |
| PageRank GraphX | 263 scores finis, non négatifs ; ordre Parquet/JSON concordant |
| Sorties relues | Parquet Snappy, schémas et nombres de lignes attendus ; JSON et source 6B cohérents |

### Rapprochement avec Spark SQL

Les couples `237→236 = 29 766` et `236→237 = 25 542` correspondent exactement au [rapport Spark SQL de l'étape 4](step4_analytics_report.md). Les boucles `237→237 = 19 584` et `236→236 = 18 032` correspondent également. Les flux `132→265 = 6 520` et `138→265 = 1 799` sont retrouvés dans le bilan exclu de 6B, puisque 265 n'est pas un sommet GraphX.

Pour les **dix principales zones de pickup** du rapport SQL, `out_strength + départs vers une destination hors graphe` redonne exactement le total SQL. Exemples : zone 237, `202 671 + 369 = 203 040` ; zone 132, `145 674 + 6 603 = 152 277`. Les dix égalités ont été exécutées, sans écart. La différence de périmètre explique pourquoi un volume de départ GraphX ne doit pas être présenté comme le total de tous les pickups géographiques.

## 5. Classements réels

### Départs : top 10 par `out_strength`

| Rang | ID | Zone | Trajets vers une zone du graphe |
| ---: | ---: | --- | ---: |
| 1 | 237 | Upper East Side South | 202 671 |
| 2 | 236 | Upper East Side North | 181 058 |
| 3 | 161 | Midtown Center | 171 469 |
| 4 | 132 | JFK Airport | 145 674 |
| 5 | 142 | Lincoln Square East | 135 339 |
| 6 | 162 | Midtown East | 127 719 |
| 7 | 79 | East Village | 121 778 |
| 8 | 186 | Penn Station/Madison Sq West | 120 979 |
| 9 | 230 | Times Sq/Theatre District | 115 273 |
| 10 | 138 | LaGuardia Airport | 114 617 |

Ce classement localise les pôles d'émission de trajets **à l'intérieur du graphe**. Il peut guider l'analyse des besoins au départ, en tenant compte des flux exclus vers 264/265 pour une comparaison avec les pickups géographiques complets.

### Arrivées : top 10 par `in_strength`

| Rang | ID | Zone | Trajets reçus depuis le graphe |
| ---: | ---: | --- | ---: |
| 1 | 236 | Upper East Side North | 182 454 |
| 2 | 237 | Upper East Side South | 180 834 |
| 3 | 161 | Midtown Center | 143 247 |
| 4 | 142 | Lincoln Square East | 117 524 |
| 5 | 230 | Times Sq/Theatre District | 114 087 |
| 6 | 239 | Upper West Side South | 112 590 |
| 7 | 162 | Midtown East | 112 508 |
| 8 | 170 | Murray Hill | 112 026 |
| 9 | 141 | Lenox Hill West | 107 132 |
| 10 | 68 | East Chelsea | 106 986 |

Ce classement indique où se concentrent les arrivées **provenant d'un sommet du graphe**. Une zone peut attirer beaucoup de trajets sans occuper le même rang parmi les départs.

### Centralité : top 10 par `pagerank_topology`

| Rang | ID | Zone | Score GraphX (arrondi à 6 décimales) |
| ---: | ---: | --- | ---: |
| 1 | 132 | JFK Airport | 1,698467 |
| 2 | 231 | TriBeCa/Civic Center | 1,626702 |
| 3 | 162 | Midtown East | 1,606395 |
| 4 | 246 | West Chelsea/Hudson Yards | 1,601605 |
| 5 | 48 | Clinton East | 1,594625 |
| 6 | 87 | Financial District North | 1,591217 |
| 7 | 140 | Lenox Hill East | 1,580855 |
| 8 | 138 | LaGuardia Airport | 1,576992 |
| 9 | 234 | Union Sq | 1,549449 |
| 10 | 228 | Sunset Park West | 1,529254 |

Ce classement décrit une **position dans le réseau orienté de relations entre zones**, pas le nombre de passagers. Son intérêt est de repérer des zones connectées à d'autres zones elles-mêmes importantes dans la topologie. Le PageRank utilisé par GraphX est non pondéré, calculé en 20 itérations avec `resetProbability=0.15`, sans boucles.

### Corridors orientés : top 10 hors boucles

| Rang | Origine → destination | Trajets |
| ---: | --- | ---: |
| 1 | 237 Upper East Side South → 236 Upper East Side North | 29 766 |
| 2 | 236 Upper East Side North → 237 Upper East Side South | 25 542 |
| 3 | 161 Midtown Center → 237 Upper East Side South | 12 380 |
| 4 | 237 Upper East Side South → 161 Midtown Center | 11 541 |
| 5 | 161 Midtown Center → 236 Upper East Side North | 10 197 |
| 6 | 142 Lincoln Square East → 239 Upper West Side South | 9 854 |
| 7 | 237 Upper East Side South → 162 Midtown East | 9 776 |
| 8 | 239 Upper West Side South → 142 Lincoln Square East | 9 391 |
| 9 | 236 Upper East Side North → 161 Midtown Center | 9 002 |
| 10 | 239 Upper West Side South → 238 Upper West Side North | 8 981 |

Les corridors montrent les liaisons les plus utilisées et leur **orientation** ; les deux sens d'un même couple de zones peuvent avoir des volumes différents. Pour une carte, ils doivent être affichés avec une limite lisible, sans suggérer que seuls ces dix ou vingt liens existent.

### Trajets intra-zone : top 10

| Rang | ID | Zone | Trajets restant dans la zone |
| ---: | ---: | --- | ---: |
| 1 | 237 | Upper East Side South | 19 584 |
| 2 | 236 | Upper East Side North | 18 032 |
| 3 | 132 | JFK Airport | 6 893 |
| 4 | 161 | Midtown Center | 6 521 |
| 5 | 239 | Upper West Side South | 6 178 |
| 6 | 142 | Lincoln Square East | 5 463 |
| 7 | 141 | Lenox Hill West | 5 350 |
| 8 | 68 | East Chelsea | 4 946 |
| 9 | 79 | East Village | 4 929 |
| 10 | 238 | Upper West Side North | 4 359 |

Ces trajets participent aux volumes d'entrée et de sortie, mais aucune boucle n'ajoute de degré. Les zones isolées **103, 104, 105, 110 et 199** ont chacune zéro volume et zéro degré dans ce graphe mensuel ; elles doivent rester visibles avec un état « aucune relation observée », plutôt que disparaître de la carte.

## 6. Sens des indicateurs et limites scientifiques

- `in_degree` / `out_degree` : nombre de **zones distinctes** reliées, hors boucles. Une arête de 1 trajet et une arête de 10 000 trajets contribuent chacune de 1 au degré.
- `in_strength` / `out_strength` : **sommes des trajets** sur les arêtes entrantes/sortantes, boucles comprises. L'unité est le trajet, pas le véhicule unique ni le passager.
- `pagerank_topology` : centralité de la **topologie orientée non pondérée**. Elle ne mesure pas directement les volumes, la fréquentation, la demande future ou le nombre de passagers. Sa valeur dépend des paramètres et du périmètre ; elle n'est pas une probabilité à afficher en pourcentage.
- Les six composantes sont **faiblement connexes** : les sens des arêtes sont ignorés pour cette seule analyse. Elles ne démontrent ni accessibilité aller-retour ni communauté fonctionnelle.
- Le graphe agrège **octobre 2026 entier** ; il ne décrit ni variations horaires, ni causalité, ni stabilité sur d'autres mois. Un filtre d'affichage borough ou zone ne recalcule ni PageRank ni composantes. Ces métriques gardent toujours leur périmètre mensuel global.
- Les zones 264/265, sans géométrie valide, ne sont pas des sommets. Les 22 341 trajets à départ géographique valide et destination hors graphe sont exclus des strengths ; leur bilan reste accessible en 6B. EWR/Newark est inclus dans les 263 zones géométriques : le périmètre n'est pas limité aux cinq boroughs de NYC.

## 7. Contrat de données prévu pour FastAPI et React

**Contrat documentaire uniquement.** Aucun endpoint ni composant React n'a été créé en 6D. Le backend futur doit lire les petites sorties pré-agrégées 6B/6C avec PyArrow ou équivalent, sans démarrer Spark ou GraphX à la requête.

| Vue future | Champs de réponse proposés | Source et règle |
| --- | --- | --- |
| Synthèse réseau | `period`, `input_run_id`, `analysis_run_id`, `vertices`, `edges`, `graph_trips`, `self_loop_edges`, `weak_component_count` | `graph_summary.json` et `analysis_manifest.json` |
| Carte des zones | `id`, `Zone`, `Borough`, `in_strength`, `out_strength`, `in_degree`, `out_degree`, `pagerank_topology`, `component_id`, `is_isolated` | Toutes les lignes de `vertex_metrics.parquet/`, jointes au GeoJSON par `LocationID=id` |
| Classement | `rank`, `id`, `Zone`, `Borough`, `metric`, `value`, `unit`, `scope` | Trier `vertex_metrics.parquet/`, ex æquo par `id` ; unités `trips`, `zones` ou `score` |
| Corridors | `src`, `dst`, `src_zone`, `dst_zone`, `trip_count`, `share_graph_trips`, `is_self_loop` | Top global dans `top_corridors.parquet/` ; corridors filtrés ou exhaustifs depuis `edges_od.parquet/` avec libellés de `vertices.parquet/` |
| Zone sélectionnée | métriques de la zone, `top_destinations` avec `dst`, `Zone`, `Borough`, `trip_count`, `is_self_loop` | Métrique 6C + arêtes 6B où `src=id`, triées par volume ; une boucle doit être explicitement marquée |
| Flux hors graphe, si affichés | `reason`, `src`, `dst`, `trip_count` | `excluded_flows.parquet/` ; séparés du graphe principal |

Règles de contrat à conserver lors de l'implémentation :

1. Toutes les réponses portent sur `period="2026-10"` et la granularité **mensuelle agrégée** ; aucune série horaire n'est fournie par GraphX 6C. Fournir les identifiants des deux runs pour la traçabilité.
2. Le filtre `borough` limite les lignes **affichées** d'un classement ou de la carte selon le borough du sommet ; les métriques restent calculées sur le graphe global. Un filtre `zone_id` sélectionne une zone et, pour les destinations, les arêtes dont elle est la source. Définir explicitement le sens de tout filtre de corridors par borough avant l'API.
3. Les `strengths` comptent uniquement les trajets avec les deux extrémités dans les 263 sommets ; pour obtenir le total de pickups géographiques d'une zone, additionner séparément les arêtes `destination_out_of_graph` ayant cette source, avec un libellé distinct. Ne jamais additionner une ligne `pickup_out_of_graph` à une zone valide.
4. `share_graph_trips` a pour dénominateur **4 337 309**, le total des trajets représentés par le graphe, boucles comprises. Les classements de corridors excluent les boucles ; les strengths les incluent. Exposer ce périmètre dans les métadonnées et les légendes.
5. Les identifiants TLC sont des entiers `int64` dans les Parquet ; JavaScript les manipule ici sans perte (IDs 1 à 265). La jointure cartographique doit utiliser l'ID, jamais le nom de zone. Les sommets isolés doivent figurer dans la réponse carte et dans le détail d'une zone.
6. `top_corridors.parquet/` ne contient que les **20** premiers corridors globaux. Il ne peut pas fournir les principales destinations de toutes les zones ; utiliser `edges_od.parquet/` (37 135 lignes, une petite part compressée d'environ 146 Ko). Aucun nouvel agrégat 6D n'est donc justifié.

## 8. Reproduction et traçabilité

Pour refaire **l'analyse 6C** avec les mêmes entrées, utiliser la commande documentée dans [le rapport 6C](step6C_graphx_analysis_report.md), depuis la racine du projet, avec `SPARK_HOME`, `JAVA_HOME` et `HADOOP_HOME` configurés :

```powershell
$commands = ":load scripts/12_graphx_analysis.scala`n:quit"
$commands | & "$env:SPARK_HOME/bin/spark-shell.cmd" --master 'local[2]' --driver-memory 2g --conf spark.sql.shuffle.partitions=4 --conf spark.default.parallelism=2 --conf spark.sql.session.timeZone=UTC --conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false
```

Cette commande créerait **un nouveau run** et n'a pas été relancée en 6D. Pour reproduire le contrôle 6D sans Spark : lire les datasets Parquet avec PyArrow ; recalculer les sommes et degrés par `src`/`dst`, ignorer les boucles pour les degrés, comparer chaque ligne aux métriques 6C, comparer les composantes non orientées et les classements, puis vérifier les manifestes. Les contrôles de cette phase ont été exécutés en lecture seule avec le Python 3.11.9/PyArrow 24.0.0 déjà disponible pendant 6B ; cet interpréteur se trouve dans `%TEMP%` et ne constitue pas une installation pérenne.

## 9. Conclusion

Les exports et métriques GraphX sont cohérents, traçables et suffisants pour préparer une future page **Mobility Network** sans relancer Spark. **L'étape 6 complète est validée.** Le passage à l'étape 7 peut être envisagé après validation de cette phase par l'utilisateur ; aucune phase 7, nouvelle page React, route FastAPI ou tâche Structured Streaming n'a été commencée ici.
