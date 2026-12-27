# Plan de l'étape 6 — GraphX avec Scala

Date : 14 décembre 2026. **Plan uniquement, en attente de validation.** Aucun fichier Scala, export OD ou résultat GraphX n'a été créé. Les noms ci-dessous sont des propositions de futurs livrables.

## 1. Objectif et questions métier

Construire un graphe orienté des flux de taxis entre les zones TLC pour identifier les pôles de départ/arrivée, les corridors dominants et la connectivité. Distinguer volume de trajets, nombre de voisins et centralité topologique. Les résultats doivent être explicables au jury et lisibles ensuite par Streamlit sans relancer Spark.

Sources : `data/processed/yellow_taxi_clean.parquet` et `data/processed/taxi_zones_4326.geojson`. La grille horaire ne contient pas les destinations ; les tops SQL ne constituent pas une liste exhaustive d'arêtes.

## 2. Périmètre proposé

- Période : octobre 2026, déjà filtrée dans les trajets nettoyés. Aucun téléchargement ni nouvelle préparation globale.
- Sommets : les 263 zones avec géométrie, y compris les zones isolées ; exclusion de 264/265. EWR/Newark est conservé pour cohérence avec le référentiel existant et explicitement nommé dans le rapport.
- Arêtes : une ligne par couple `(PULocationID, DOLocationID)` dont les deux extrémités appartiennent aux sommets. Poids entier positif = nombre de lignes de trajets selon les règles de nettoyage existantes. Les montants négatifs n'entraînent pas de suppression supplémentaire.
- Les départs géographiques vers 264/265 sont exclus du graphe principal, mais comptabilisés dans un bilan séparé. Ne pas comparer sans ajustement le poids total du graphe aux 4 359 650 départs de la grille.
- Conserver les boucles `src == dst` dans la table OD exhaustive pour la conservation des volumes. Pour les degrés de connectivité et le PageRank, créer une vue sans boucles, afin de mesurer les relations entre zones. Publier séparément le volume intra-zone.
- Ne pas filtrer les sommets avec `is_active_zone`, ni limiter les arêtes à un Top N avant calcul. Les tops sont des sorties de présentation.

Avec 263 sommets, le nombre maximal de couples agrégés est 69 169 avec boucles, 68 906 sans boucles. Ce sont des bornes théoriques, pas des nombres observés. L'agrégation du mois est la partie la plus coûteuse ; le graphe agrégé reste petit.

## 3. Contrats de fichiers à produire après validation

Tous les nouveaux résultats seront placés sous `data/processed/graph/2026-10/<run_id>/`, sans écraser les sorties existantes. Formats principaux : Parquet Snappy ; export CSV UTF-8 optionnel des petites tables de résultats pour inspection.

| Sortie proposée | Schéma minimal et contraintes |
|---|---|
| vertices.parquet | `id: long` unique, `Zone: string`, `Borough: string`, `service_zone: string`, `centroid_lon/lat: double`, `area_km2: double` ; 263 lignes |
| edges_od.parquet | `src: long`, `dst: long`, `trip_count: long`, `is_self_loop: boolean` ; clé src/dst unique, poids > 0 |
| excluded_flows.parquet | `reason: string`, `trip_count: long` ; catégories disjointes de départs/destinations hors périmètre |
| vertex_metrics.parquet | id, in/out degree sans boucles, in/out strength avec boucles, self_loop_trips, pagerank_topology, component_id |
| top_corridors.parquet | src, dst, libellés, trip_count, part du volume graphe ; top hors boucles |
| run_manifest.json | Période, sources/empreintes, versions, paramètres, règles de périmètre, comptes, durées, contrôles et statut |
| docs/step6_graphx_report.md | Méthode, résultats réellement calculés, interprétation, limites et environnement |

Les géométries restent dans le GeoJSON : inutile de les sérialiser dans chaque sommet GraphX. Les métriques absentes pour les sommets isolés sont remplies explicitement (degrés et volumes à zéro), sans perdre ces sommets lors des jointures.

## 4. Déroulement séquentiel

### 6A — Vérifier l'environnement sans lancer le mois complet

1. Identifier le Python réellement fonctionnel et le répertoire PySpark utilisé pour le modèle ; relever les versions plutôt que se fier au PATH.
2. Vérifier Java, JAVA_HOME, HADOOP_HOME et les droits d'écriture dans le futur dossier de sortie.
3. Localiser `bin/spark-shell.cmd` et les JAR `spark-graphx_2.13-...`, `scala-library-...` et Spark. Les rapports historiques mentionnent Spark 4.2.1 et Scala 2.13.18 ; vérifier leur présence effective et leur alignement. Ne pas mélanger des JAR de versions différentes.
4. Choisir le shell Scala fourni par cette distribution Spark. Aucun besoin de cluster, de Maven/sbt ou de service Kafka pour cette étape.
5. Démarrer une seule session locale puis tester GraphX sur trois ou quatre sommets synthétiques. Si Python est bloqué mais le shell Scala fonctionne, envisager l'export directement en Scala après adaptation du plan, sans installation automatique.

Commandes de diagnostic envisagées, non exécutées dans cette consolidation :

```powershell
Get-Command python, java -ErrorAction SilentlyContinue
python --version
java -version
python -B -c "import pathlib, pyspark; print(pyspark.__version__); print(pathlib.Path(pyspark.__file__).resolve().parent)"
```

Après identification du chemin, exemple de lancement futur depuis la racine du projet :

```powershell
# Remplacer le chemin par celui vérifié à l'étape 6A.
$sparkGraphRoot = 'C:/chemin/verifie/vers/pyspark'
& "$sparkGraphRoot/bin/spark-shell.cmd" --master 'local[2]' --driver-memory 2g --conf spark.sql.shuffle.partitions=4 --conf spark.default.parallelism=2 --conf spark.sql.session.timeZone=UTC
```

Dans le REPL Scala, charger ensuite le futur script avec `:load scripts/12_graphx_analysis.scala`. Cette procédure évite de supposer que le commutateur de préchargement `-i` ou `-I` est identique dans toutes les versions. Vérifier l'aide du shell installé avant d'automatiser le lancement. Le script devra propager les échecs et arrêter proprement la session ; automatisation seulement après un essai synthétique concluant. Référence : [démarrage Spark Shell](https://spark.apache.org/docs/4.2.1/quick-start.html).

### 6B — Exporter les entrées agrégées

Futur script proposé : `scripts/11_export_graph_inputs.py`.

1. Lire les attributs des 263 zones avec géométrie ; contrôler unicité et intégrité des IDs.
2. Lire seulement les colonnes PU/DO nécessaires dans le Parquet nettoyé. Le mois est déjà filtré ; éviter de réinterpréter les timestamps pour cet export mensuel.
3. Classer les trajets en catégories disjointes : départ hors graphe ; départ dans le graphe et destination hors graphe ; deux extrémités dans le graphe. Raffiner les destinations 264/265 pour le bilan sans double comptage.
4. Agréger toutes les paires éligibles avec un compteur long. Ne pas collecter les millions de trajets en Python et ne pas dupliquer une arête par course.
5. Écrire sommets/arêtes et bilan dans un nouveau répertoire de run, en 1–2 partitions pour les petites sorties. Arrêter cette session avant de démarrer Scala.
6. Relire les sorties produites, contrôler schémas, clés, sommes et références ; n'annoncer le run prêt qu'après ces contrôles.

### 6C — Construire et analyser le graphe Scala

Futur script proposé : `scripts/12_graphx_analysis.scala`.

- Lire les Parquet avec schémas attendus ; utiliser des VertexId de type Long et des poids Long.
- Construire `Graph` sur tous les sommets. Vérifier les références avant construction pour éviter de créer silencieusement des sommets par défaut.
- Calculer les volumes entrants/sortants par somme des poids et le volume intra-zone depuis les arêtes complètes.
- Construire la vue sans boucles pour les degrés et la connectivité : `inDegrees`/`outDegrees` y représentent le nombre de relations entrantes/sortantes distinctes, pas le nombre de courses.
- Calculer PageRank topologique avec un nombre d'itérations fixé (point de départ : 20, resetProbability 0.15), puis conserver les paramètres dans le manifeste.
- Calculer éventuellement les composantes connexes faibles pour repérer les zones isolées ; ne pas les présenter comme des communautés de mobilité ou des composantes fortement connexes.
- Joindre les métriques au référentiel complet, exporter les résultats et libérer les caches.

**Attention à la pondération : le PageRank standard GraphX ne prend pas automatiquement `trip_count` comme poids de transition.** Il représente ici la topologie des connexions. Les intensités de flux sont mesurées par les strengths et les corridors. Un PageRank pondéré serait une extension distincte nécessitant une normalisation par somme des poids sortants et une politique explicite pour les sommets sans sortie ; il n'est pas nécessaire pour la première version. Références : [guide GraphX](https://spark.apache.org/docs/4.2.1/graphx-programming-guide.html) et [implémentation PageRank Apache Spark](https://github.com/apache/spark/blob/master/graphx/src/main/scala/org/apache/spark/graphx/lib/PageRank.scala) ; la branche master doit être recoupée avec la version installée avant codage.

### 6D — Vérifier, interpréter et préparer la démonstration

Exporter les classements, expliquer les différences entre hub de volume et centralité topologique, montrer les volumes intra-zone et les flux exclus. Présenter les écarts éventuels avec les tops Q5 existants à périmètre identique. Ne pas inventer les classements avant exécution.

Le rapport donnera les commandes réellement utilisées, les durées et une observation de la mémoire. Les résultats devront être consommables par une future interface sans démarrer GraphX.

## 5. Tests et critères d'acceptation

| Test | Attendu |
|---|---|
| Petit graphe synthétique | Orientation, degrés, sommes de poids et boucle vérifiés à la main |
| Sommet isolé | Conservé dans vertices et métriques ; degrés/strengths à zéro |
| Arête vers 264/265 | Exclue du graphe principal et comptabilisée au bilan |
| Doublons OD synthétiques | Agrégés en une seule arête, poids égal à leur somme |
| Référentiel | 263 IDs uniques ; endpoints des arêtes tous présents |
| Conservation globale | Somme des catégories disjointes = 4 366 059 trajets nettoyés documentés |
| Conservation des départs géographiques | Poids graphe + départs géographiques vers 264/265 = 4 359 650, sous les règles existantes |
| Strengths | Somme des in_strength = somme des out_strength = somme trip_count, boucles incluses |
| Degrés sans boucles | Somme in_degree = somme out_degree = nombre d'arêtes sans boucles |
| PageRank | Valeurs finies, non négatives ; paramètres et convention de normalisation documentés, pas d'hypothèse arbitraire somme=1 |
| Reproductibilité | Deux petits essais mêmes entrées/paramètres : métriques entières identiques, scores comparés avec tolérance ; tri déterministe des ex æquo par ID |
| Relecture des sorties | Schémas et nombre de lignes conformes ; manifeste valide et bilan sans écart |

Les contrôles peuvent commencer sur des fixtures synthétiques ; les parcours complets seront réservés à l'exécution explicitement autorisée. Le nombre total d'arêtes et leur poids seront mesurés, pas supposés à partir des seuls tops SQL.

## 6. Budget Windows / 8 Go RAM

- Un processus Spark à la fois : export PySpark, arrêt, puis Scala. Pas de notebook ou dashboard Spark concurrent.
- Point de départ : local[2], heap driver 2g, 4 partitions SQL et 2–4 partitions du graphe. Augmenter seulement après mesure et avec de la marge système.
- Le heap JVM n'est pas toute la RAM. Surveiller Java/Python et la mémoire disponible ; réduire la concurrence en cas de pagination.
- Lire seulement PU/DO pour l'agrégation, aucun cache des trajets complets, aucun collect global. Mettre en cache uniquement le graphe agrégé si nécessaire, puis unpersist.
- Ne pas lancer d'entraînement, de nouvelle acquisition ou de conversion géographique. Les sorties historiques sont des entrées en lecture seule.
- Si l'environnement échoue au petit test, corriger ce point avant le batch ; ne pas augmenter arbitrairement la mémoire.

## 7. Conditions de démarrage

Validation demandée sur ce plan : graphe mensuel des 263 zones TLC, EWR inclus, 264/265 exclus et comptabilisés, boucles conservées pour les volumes mais retirées pour la connectivité, PageRank topologique explicitement nommé, sorties versionnées et exécution séquentielle locale. Après validation seulement : création des scripts, tests synthétiques, puis export et analyse du mois. Aucun module Streaming ou Streamlit n'est inclus dans cette implémentation.
