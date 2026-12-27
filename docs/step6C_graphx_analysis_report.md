# Étape 6C — Analyse des flux réels avec Scala et GraphX

## Statut et exécution

**Phase 6C exécutée et validée le 14 décembre 2026.** Le script lit exclusivement le run 6B `20261214T195654Z-a41f309d` et écrit dans un nouveau run `analysis-20261214T200618Z-38fc67fa`. Aucun fichier 6B n'a été écrasé. La durée mesurée **dans le script** est de **22,622 s** ; le lancement du shell et la compilation REPL s'ajoutent à cette durée.

Environnement observé : Spark **4.2.1**, Scala **2.13.18**, Java **17.0.12**, `local[2]`, driver **2 Go**, `spark.sql.shuffle.partitions=4`, deux partitions par RDD d'entrée. L'interface Spark UI était désactivée. Une seule session Scala/Spark a servi à cette analyse.

## Construction et périmètre

Les datasets `vertices.parquet/` et `edges_od.parquet/` de 6B ont été lus comme des dossiers Parquet. Leurs colonnes obligatoires ont été contrôlées : `id`, `src`, `dst` et `trip_count` sont des `Long`. Les 263 identifiants de sommets sont uniques ; les 37 135 couples OD sont uniques, de poids strictement positif ; les jointures anti ont trouvé **0 source et 0 destination absentes**. Le manifeste 6B a été relu et son empreinte SHA-256 est conservée dans le manifeste 6C.

Le graphe orienté GraphX est construit avec **tous** les sommets, y compris les isolés, et toutes les arêtes agrégées. La vue `topology` enlève les boucles seulement pour les degrés, les composantes et le PageRank. Les volumes et le bilan intra-zone utilisent le graphe complet.

Extraits du [script Scala](../scripts/12_graphx_analysis.scala) réellement exécuté :

```scala
val graph = Graph(vertexRdd, edgeRdd, ("UNKNOWN", "UNKNOWN")).cache()
val topology = graph.subgraph(epred = e => e.srcId != e.dstId).cache()
val incoming = graph.aggregateMessages[Long](c => c.sendToDst(c.attr), _ + _).collect().toMap
val outgoing = graph.aggregateMessages[Long](c => c.sendToSrc(c.attr), _ + _).collect().toMap
val inDegree = topology.inDegrees.collect().toMap
val outDegree = topology.outDegrees.collect().toMap
val component = topology.connectedComponents().vertices.collect().toMap
val rank = topology.staticPageRank(20, 0.15).vertices.collect().toMap
```

Les `collect()` portent sur des métriques par sommet, donc sur 263 lignes au plus. Le top 20 des corridors est obtenu par `takeOrdered`, sans collecter toutes les arêtes. Chaque ligne de `vertex_metrics.parquet/` est construite à partir du référentiel complet des sommets, avec des zéros explicites pour les métriques absentes des sommets isolés.

## Résultats de graphe

| Mesure | Valeur calculée |
| --- | ---: |
| Sommets | 263 |
| Arêtes complètes | 37 135 |
| Arêtes hors boucles | 36 888 |
| Arêtes en boucle | 247 |
| Trajets représentés | 4 337 309 |
| Trajets intra-zone | 171 843 |
| Composantes connexes faibles | 6 |
| Plus grande composante faible | 258 sommets |
| Sommets isolés | 5 : 103, 104, 105, 110, 199 |

Les cinq isolés forment chacun une composante de taille 1. L'autre composante contient 258 sommets. Il s'agit de **composantes faibles** : l'orientation est ignorée pour la connectivité. Ce résultat ne décrit ni des composantes fortement connexes ni des communautés.

### Classements observés

| Rang | Strength entrante : zone (trajets) | Strength sortante : zone (trajets) | PageRank topologique : zone (score) |
| ---: | --- | --- | --- |
| 1 | 236 Upper East Side North (182 454) | 237 Upper East Side South (202 671) | 132 JFK Airport (1,698467) |
| 2 | 237 Upper East Side South (180 834) | 236 Upper East Side North (181 058) | 231 TriBeCa/Civic Center (1,626702) |
| 3 | 161 Midtown Center (143 247) | 161 Midtown Center (171 469) | 162 Midtown East (1,606395) |
| 4 | 142 Lincoln Square East (117 524) | 132 JFK Airport (145 674) | 246 West Chelsea/Hudson Yards (1,601605) |
| 5 | 230 Times Sq/Theatre District (114 087) | 142 Lincoln Square East (135 339) | 48 Clinton East (1,594625) |

En degré entrant sans boucle, les zones 132 (JFK Airport) et 140 (Lenox Hill East) ont chacune **222** origines distinctes. En degré sortant sans boucle, 132 (JFK Airport) atteint **256** destinations distinctes, puis 138 (LaGuardia Airport) **252**. Les classements complets top 10 sont dans `graph_summary.json` ; les métriques des 263 zones sont dans `vertex_metrics.parquet/`.

| Rang | Corridor orienté hors boucle | Trajets |
| ---: | --- | ---: |
| 1 | 237 Upper East Side South → 236 Upper East Side North | 29 766 |
| 2 | 236 Upper East Side North → 237 Upper East Side South | 25 542 |
| 3 | 161 Midtown Center → 237 Upper East Side South | 12 380 |
| 4 | 237 Upper East Side South → 161 Midtown Center | 11 541 |
| 5 | 161 Midtown Center → 236 Upper East Side North | 10 197 |

Les deux premiers flux correspondent exactement aux valeurs du rapport Spark SQL de l'étape 4. Les flux inverse sont des corridors distincts. Les trajets vers 264/265 sont exclus ici selon le périmètre 6B, et les boucles sont conservées dans les strengths et dans `self_loop_trips` mais exclues du classement des corridors.

## Interprétation des métriques

- **Degré** : nombre de zones distinctes reliées à une zone, sans compter les boucles ni le nombre de courses. Le degré entrant compte les origines ; le degré sortant compte les destinations.
- **Strength** : nombre de trajets entrants ou sortants. Une boucle compte une fois dans chaque sens. C'est la mesure de volume pour les flux réels.
- **PageRank** : centralité calculée sur la topologie orientée **non pondérée** par GraphX, avec **20 itérations** et `resetProbability=0.15`. Chaque arête entre deux zones compte comme une relation, quel que soit son `trip_count`. Un score élevé ne signifie donc pas nécessairement le plus grand nombre de trajets ; il ne faut ni l'interpréter comme un volume, ni supposer que la somme des scores vaut 1.

## Contrôles exécutés

| Contrôle | Résultat |
| --- | --- |
| Sommets du graphe et des métriques | 263, identifiants uniques, aucun sommet implicite `UNKNOWN` |
| Arêtes GraphX et poids | 37 135 ; **4 337 309** trajets, comme 6B |
| Boucles | 247 arêtes ; 171 843 trajets, comme 6B |
| Somme in_strength = somme out_strength | **4 337 309 = 4 337 309** |
| Somme in_degree = somme out_degree | **36 888 = 36 888** arêtes hors boucles |
| Isolés | 5 conservés, avec degrés et strengths nuls |
| PageRank | 263 scores finis et non négatifs |
| Composantes faibles | 258 + 1 + 1 + 1 + 1 + 1 = 263 sommets |
| Relecture Spark des Parquet et JSON | Nombre de lignes, schémas, IDs, strengths et manifestes validés |
| Relecture indépendante PyArrow | Schémas, 263/20 lignes, unicité, totaux, boucles, PageRank et Snappy validés |
| Manifeste source 6B | SHA-256 recalculé et identique à celui enregistré dans le manifeste 6C |

Les contrôles du code comparent les résultats aux valeurs **lues dans le manifeste 6B**, puis aux invariants de conservation ; les nombres de graphe ne sont pas forcés dans le calcul.

## Sorties et commande

Run 6C : `data/processed/graph/2026-10/analysis-20261214T200618Z-38fc67fa/`

- `vertex_metrics.parquet/` : 263 sommets, degrés, strengths, volume intra-zone, PageRank topologique, composante faible et indicateur d'isolement.
- `top_corridors.parquet/` : top 20 des corridors orientés hors boucles, libellés d'origine et de destination, volume et part des trajets du graphe.
- `graph_summary.json` : bilan et classements directement exploitables par une future API.
- `analysis_manifest.json` : source 6B, paramètres, environnement, chemins, durée et contrôles.

Commande exécutée dans PowerShell depuis la racine du projet :

```powershell
$commands = ":load scripts/12_graphx_analysis.scala`n:quit"
$commands | & "$env:SPARK_HOME/bin/spark-shell.cmd" --master 'local[2]' --driver-memory 2g --conf spark.sql.shuffle.partitions=4 --conf spark.default.parallelism=2 --conf spark.sql.session.timeZone=UTC --conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false
```

Le shell a rendu le **code 0** et le marqueur `GRAPHX_6C_PASS`. Le REPL a signalé une `AccessDeniedException` pour `C:\.scala_history_jline3`, déjà observée en 6A : seul l'historique interactif est concerné, et les calculs et relectures ont réussi. Le journal de cette exécution a été conservé dans `%TEMP%`, hors du projet.

## Limites et suite

Les résultats portent sur **un mois agrégé**. PageRank ne pondère pas les trajets ; la connectivité faible ne rend pas compte de l'accessibilité orientée. Le top 20 est destiné à la présentation, tandis que les metrics par sommet couvrent les 263 zones. Les sorties peuvent être servies par FastAPI et affichées dans Mobility Network sans relancer GraphX, après une intégration distincte. **Ni 6D, ni Structured Streaming, ni l'extension multi-mois n'ont été commencés.**
