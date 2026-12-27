# Étape 6B — Export des entrées GraphX réelles

## Statut et périmètre

**Export exécuté et validé le 14 décembre 2026.** Périmètre : trajets nettoyés d'octobre 2026, graphe orienté des zones TLC avec géométrie valide. L'export ne calcule aucune mesure GraphX et n'utilise ni GraphX ni Spark ML.

Run : `20261214T195654Z-a41f309d`  
Durée mesurée par le script : **79,515 s**.

## Environnement réellement utilisé

| Élément | Valeur |
| --- | --- |
| Système | Windows |
| Python | 3.11.9, `C:\Users\Mahdi\AppData\Local\Temp\smart-mobility-python311\python.exe` |
| PySpark / Spark | 4.2.1 / 4.2.1 |
| Java | 17.0.12, `JAVA_HOME=C:\Program Files\Java\jdk-17` |
| Hadoop Windows | `HADOOP_HOME=C:\hadoop` (`winutils.exe` et `hadoop.dll` présents) |
| Spark | `local[2]`, driver `2g`, `spark.sql.shuffle.partitions=4` |

La commande `python` résout vers un alias WindowsApps inutilisable ; `py -3.11` ne fonctionne pas non plus. Le Python 3.13.5 trouvé sous `AppData\Local\Programs` n'a pas de bibliothèque standard complète. L'interpréteur Python 3.11.9 temporaire employé pendant API-1 est encore fonctionnel : les imports PySpark 4.2.1/PyArrow 24.0.0 et un travail Spark avec worker Python ont été vérifiés avant l'export. **Cet emplacement `%TEMP%` n'est pas une dépendance permanente** : le script utilise l'interpréteur choisi au lancement. Pour reproduire ultérieurement, fournir un Python 3.11 stable avec PySpark 4.2.1 et régler `PYSPARK_PYTHON` et `PYSPARK_DRIVER_PYTHON` vers cet exécutable. Aucune nouvelle version de Python, Java ou Spark n'a été installée pendant 6B.

## Sources et méthode

- `data/processed/yellow_taxi_clean.parquet` : dataset Spark de quatre fichiers, **4 366 059** lignes ; seules les colonnes `PULocationID` et `DOLocationID` (`int32` à la source) sont lues. Elles sont converties en `long` pour GraphX.
- `data/processed/taxi_zones_4326.geojson` : 265 features avec `LocationID`, `Zone`, `Borough`, `service_zone`, `centroid_lon`, `centroid_lat`, `area_km2` et indicateurs de géométrie. Les 263 zones géométriques deviennent des sommets, dont EWR/Newark (ID 1). Les zones 264 et 265, sans géométrie, n'en deviennent pas. Les sommets isolés restent dans le référentiel.
- La catégorie `pickup_out_of_graph` est évaluée en premier. Parmi les autres trajets, `destination_out_of_graph` désigne un départ dans le graphe et une arrivée hors du graphe. `eligible` désigne deux extrémités dans le graphe. Ces catégories sont disjointes, y compris quand les deux extrémités sont hors graphe.
- Les trajets éligibles sont agrégés par couple OD en PySpark. Seul ce petit agrégat est mis en cache ; les millions de trajets ne sont ni collectés ni chargés dans Pandas. Les boucles sont conservées.
- Les sources ont été identifiées par SHA-256 dans le manifeste ; leurs empreintes ont été recalculées après l'export et correspondent.

## Résultats

| Mesure | Valeur observée |
| --- | ---: |
| Sommets | 263 |
| Arêtes OD distinctes | 37 135 |
| Trajets représentés par les arêtes | 4 337 309 |
| Arêtes en boucle | 247 |
| Trajets en boucle | 171 843 |
| Sommets isolés | 5 : 103, 104, 105, 110, 199 |
| Lignes OD du bilan exclu | 580 |
| Départ hors graphe | 6 409 |
| Départ dans le graphe, destination hors graphe | 22 341 |

### Détail des zones spéciales exclues

| Catégorie | Zone 264 | Zone 265 | Total |
| --- | ---: | ---: | ---: |
| Départ hors graphe | 4 407 | 2 002 | 6 409 |
| Destination hors graphe après départ valide | 3 120 | 19 221 | 22 341 |

Les flux issus de 264/265 sont classés par départ, même si leur destination est elle aussi hors du graphe ; ils ne réapparaissent pas dans la seconde catégorie.

## Contrôles de qualité

| Contrôle | Résultat |
| --- | --- |
| 263 IDs de sommet uniques ; 264/265 absents ; EWR présent | Réussi |
| Sommets isolés préservés | Réussi : 5 IDs listés ci-dessus |
| Toutes les extrémités des arêtes appartiennent au référentiel | Réussi, jointures anti : 0 source / 0 destination manquante |
| Un seul enregistrement par couple OD | Réussi |
| `src`, `dst`, `id`, `trip_count` en `long` (`int64`) ; poids > 0 | Réussi |
| Indicateur de boucle égal à `(src == dst)` | Réussi |
| Conservation 1 : trajets nettoyés | **4 366 059 = 6 409 + 22 341 + 4 337 309** |
| Conservation 2 : pickups géographiques | **4 359 650 = 4 337 309 + 22 341** |
| Relecture Spark des trois Parquet : schémas, nombres de lignes, poids et catégories | Réussi |
| Relecture indépendante PyArrow : schémas, unicité, boucles, totaux et compression Snappy | Réussi |
| Manifeste JSON relu et empreintes sources recalculées | Réussi |

Comparaison au [rapport Spark SQL de l'étape 4](step4_analytics_report.md), sur les mêmes trajets nettoyés et avec le même périmètre de départ géographique : `237→236 = 29 766`, `236→237 = 25 542`, `237→237 = 19 584`, `236→236 = 18 032`, `132→265 = 6 520`, `138→265 = 1 799`. Les six valeurs observées correspondent. Les deux derniers couples sont dans le bilan exclu, puisque 265 n'est pas un sommet.

## Fichiers générés

Racine du run : `data/processed/graph/2026-10/20261214T195654Z-a41f309d/`

- `vertices.parquet/` : dataset Parquet Snappy, un fichier `part-*.parquet` (263 lignes ; 12 952 octets pour la part).
- `edges_od.parquet/` : dataset Parquet Snappy, un fichier `part-*.parquet` (37 135 lignes ; 146 033 octets pour la part).
- `excluded_flows.parquet/` : dataset Parquet Snappy, un fichier `part-*.parquet` (580 lignes ; 5 305 octets pour la part).
- `run_manifest.json` : environnement, empreintes SHA-256, règles de périmètre, résultats, contrôles et chemins des sorties.

Les chemins `.parquet/` désignent des **datasets Spark** et se lisent comme des dossiers. Un nouvel identifiant UTC avec suffixe aléatoire est créé à chaque exécution ; le mode d'écriture `errorifexists` empêche tout écrasement d'un run antérieur.

## Commandes exécutées

Depuis la racine du projet dans PowerShell, après vérification de Java, Hadoop, des schémas Parquet et d'un petit travail PySpark :

```powershell
$runtime = Join-Path $env:TEMP 'smart-mobility-python311\python.exe'
& $runtime -m py_compile scripts/11_export_graph_inputs.py
$env:PYSPARK_PYTHON = $runtime
$env:PYSPARK_DRIVER_PYTHON = $runtime
$env:PYSPARK_SUBMIT_ARGS = '--driver-memory 2g pyspark-shell'
& $runtime scripts/11_export_graph_inputs.py
```

Le processus d'export a renvoyé **code 0** et `GRAPH_EXPORT_6B_PASS`. Spark a imprimé ensuite `ERROR: Access denied` lors de l'arrêt sous Windows, sans modifier le code de sortie ; les trois datasets et le manifeste ont été relus avec succès après fermeture du processus. La relecture indépendante a été faite avec PyArrow 24.0.0 depuis le même Python 3.11.9. Le fichier `.pyc` produit par la vérification de syntaxe a été supprimé.

## Préparation pour 6C

Les fichiers sont prêts à être lus par Scala Spark/GraphX : identifiants `Long`, couples OD orientés, poids `Long`, sommets isolés conservés et références valides. **6C n'a pas été lancée.** Pour une relance de 6B, sélectionner d'abord un Python 3.11 pérenne ; le chemin temporaire consigné ici ne doit pas être repris comme dépendance du projet.
