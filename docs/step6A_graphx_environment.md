# Phase 6A — Environnement Scala / GraphX et test synthétique

Date : 14 décembre 2026. Périmètre autorisé : uniquement diagnostic et petit test synthétique. Phases 6B, 6C et 6D non commencées.

## 1. Verdict

**Le moteur GraphX fonctionne dans spark-shell.cmd.** Le test exécuté avec quatre sommets et cinq arêtes a réussi, avec `local[2]`, un driver de `2g`, les assertions validées, le marqueur `GRAPHX_SYNTHETIC_PASS` et le code de sortie `0`.

**Le chemin Python 3.11 du projet reste inaccessible dans cette session.** Le lanceur Scala fonctionne indépendamment de Python, car SPARK_HOME est déjà défini. La présence du package PySpark sur disque ne prouve pas son importabilité actuelle.

Passage à 6B : GraphX est validé pour les opérations testées. L'export prévu en PySpark nécessite d'abord de rendre accessible un Python compatible et de vérifier son import PySpark. Une alternative serait un export Scala, mais ce serait une adaptation du plan à valider. Aucun export OD n'est lancé et aucune correction d'environnement n'est appliquée ici.

## 2. Environnement réellement observé

| Composant | Preuve / résultat |
|---|---|
| Java dans le PATH | C:/Program Files/Common Files/Oracle/Java/javapath/java.exe ; `java -version` : 17.0.12, VM 64 bits |
| JAVA_HOME | C:/Program Files/Java/jdk-17 ; Java utilisé par Spark confirmé à 17.0.12 |
| Python dans le PATH | Alias WindowsApps ; appel direct à python3.11 : « The file cannot be accessed by the system » |
| Lanceur py.exe | Accessible ; `py -0p` recense 3.13 par défaut et 3.11 ; cela ne garantit pas leur exécution |
| Python 3.11 via py | `py -3.11 -B -c ...` échoue, code 101, accès impossible au chemin WindowsApps du package Python 3.11 |
| PySpark | `version.py` lu sur disque : 4.2.1 ; import Python non validé |
| Spark | spark-shell.cmd --version retourne 4.2.1, code 0 ; version confirmée ensuite par le contexte du test |
| Scala | Compilateur embarqué et runtime 2.13.18 effectivement exécutés ; scala/scalac autonomes non trouvés dans le PATH |
| GraphX | JAR spark-graphx_2.13-4.2.1.jar présent et classes exécutées avec succès |
| Hadoop local | HADOOP_HOME=C:/hadoop ; winutils.exe (119 296 octets) et hadoop.dll (78 848 octets) présents ; écritures Parquet non testées |

SPARK_HOME et emplacement réel du shell :

```text
C:/Users/Mahdi/AppData/Local/Packages/PythonSoftwareFoundation.Python.3.11_qbz5n2kfra8p0/LocalCache/local-packages/Python311/site-packages/pyspark
<SPARK_HOME>/bin/spark-shell.cmd
```

Le wrapper spark-shell.cmd appelle spark-shell2.cmd puis spark-submit2.cmd. Les scripts de lancement ont été lus ; find-spark-home.cmd ne cherche à résoudre SPARK_HOME via Python que si cette variable est absente. Cela explique pourquoi le shell Scala fonctionne malgré l'échec Python.

JAR examinés :

| Fichier | Taille en octets |
|---|---:|
| scala-library-2.13.18.jar | 5 940 741 |
| scala-compiler-2.13.18.jar | 12 343 847 |
| scala-reflect-2.13.18.jar | 3 814 367 |
| spark-core_2.13-4.2.1.jar | 16 011 195 |
| spark-graphx_2.13-4.2.1.jar | 431 997 |
| spark-repl_2.13-4.2.1.jar | 37 233 |
| spark-sql_2.13-4.2.1.jar | 14 889 106 |

La suffixation `_2.13` correspond à la version binaire Scala 2.13 ; library/compiler/reflect partagent 2.13.18 et les modules Spark partagent 4.2.1. L'exécution confirme cette compatibilité pour la construction du graphe, les sous-graphes, degrés, triplets et agrégations de messages. Ce test ne certifie pas encore les écritures Parquet ni tous les algorithmes GraphX.

## 3. Commandes réellement exécutées

Toutes les commandes ont été exécutées depuis la racine du projet, en PowerShell. Aucun outil ni dépendance installé. Les variables lues sont celles de la session ; aucune variable système persistante modifiée.

Diagnostic des exécutables et versions :

```powershell
Get-Command java,python,python3.11,py,spark-shell,spark-submit,scala,scalac -ErrorAction SilentlyContinue
Get-Item Env:JAVA_HOME,Env:HADOOP_HOME,Env:SPARK_HOME
java -version
py -0p
python3.11 -B -c "import sys,pyspark; print(sys.version); print(sys.executable); print(pyspark.__version__); print(pyspark.__file__)"
py -3.11 -B -c "import sys,pyspark; print(sys.version); print(sys.executable); print(pyspark.__version__)"
& "$env:SPARK_HOME/bin/spark-shell.cmd" --version
& "$env:JAVA_HOME/bin/java.exe" -cp "$env:SPARK_HOME/jars/scala-library-2.13.18.jar;$env:SPARK_HOME/jars/scala-compiler-2.13.18.jar;$env:SPARK_HOME/jars/scala-reflect-2.13.18.jar" scala.tools.nsc.Main -version
```

Les fichiers de lancement, version.py et noms/tailles des JAR ont été lus avec Get-Content/Get-ChildItem ; les composants Hadoop ont été examinés avec Get-Item. Les échecs Python précèdent le test Scala et ne sont pas masqués par celui-ci.

Commande exacte du test et de sa capture :

```powershell
$commands = ":load scripts/11_graphx_synthetic_check.scala`n:quit"
$commands | & "$env:SPARK_HOME/bin/spark-shell.cmd" --master 'local[2]' --driver-memory 2g --conf spark.sql.shuffle.partitions=4 --conf spark.default.parallelism=2 --conf spark.sql.session.timeZone=UTC 2>&1 | ForEach-Object { $_.ToString() } | Tee-Object -FilePath docs/step6A_graphx_synthetic.log
$shellExit=$LASTEXITCODE
"SHELL_EXIT=$shellExit" | Tee-Object -FilePath docs/step6A_graphx_synthetic.log -Append
if ($shellExit -ne 0 -or -not (Select-String -LiteralPath docs/step6A_graphx_synthetic.log -Pattern '^GRAPHX_SYNTHETIC_PASS$' -Quiet)) {
    throw 'GraphX synthetic validation failed: inspect log'
}
```

Le contrôle exige à la fois un code zéro et le marqueur, car un REPL peut sortir normalement même après une erreur de compilation. Le programme ferme explicitement Spark et retourne 1 si une assertion échoue. Le `:quit` de secours sert uniquement si le fichier ne termine pas le shell comme prévu. La source a été écrite en UTF-8 sans BOM ; le journal Tee-Object est en UTF-16LE sous le Windows PowerShell utilisé.

## 4. Programme Scala livré

Source complète avec commentaires en français : [11_graphx_synthetic_check.scala](../scripts/11_graphx_synthetic_check.scala).

Le programme ne lit aucun fichier de données. Il construit en mémoire :

- sommets 1=A, 2=B, 3=C, 4=Isolé ;
- arêtes 1→2 (10), 1→3 (5), 2→3 (7), 3→1 (4), 2→2 (3).

Les poids sont des Long. La topologie sans boucles sert aux degrés. Les volumes sont calculés sur le graphe complet via `aggregateMessages` : `sendToDst` pour les entrants, `sendToSrc` pour les sortants. Les résultats sont comparés à une table attendue écrite explicitement, calculée à la main. La lecture des triplets vérifie également les labels de source/destination et les poids, pas seulement les sommes.

Les collect sont bornés à quatre sommets et cinq arêtes. Aucun PageRank, export OD ou traitement de données réelles n'est inclus dans cette phase.

## 5. Résultats réellement calculés

Extraits du [journal complet](step6A_graphx_synthetic.log) :

```text
ENV Spark=4.2.1 Scala=2.13.18 Java=17.0.12
CONFIG master=local[2] driver=2g maxHeapBytes=2147483648
```

| Sommet | Degré entrant sans boucle | Degré sortant sans boucle | Volume entrant avec boucle | Volume sortant avec boucle | Volume intra-zone |
|---|---:|---:|---:|---:|---:|
| 1 — A | 1 | 2 | 4 | 15 | 0 |
| 2 — B | 1 | 1 | 13 | 10 | 3 |
| 3 — C | 2 | 1 | 12 | 4 | 0 |
| 4 — Isolé | 0 | 0 | 0 | 0 | 0 |

```text
EDGE 1->2 weight=10
EDGE 1->3 weight=5
EDGE 2->2 weight=3
EDGE 2->3 weight=7
EDGE 3->1 weight=4
TOTAL weight=29 incoming=29 outgoing=29
GRAPHX_SYNTHETIC_PASS
SHELL_EXIT=0
```

Assertions passées : 4 sommets conservés, 5 arêtes complètes, 4 sans boucles, somme des degrés entrants = somme des degrés sortants = 4 ; somme des poids = somme des volumes entrants = somme des volumes sortants = 29. La boucle 2→2 ajoute 3 à chacun des volumes de B mais n'ajoute aucun degré dans la vue sans boucles. Le sommet isolé est explicitement conservé avec des zéros.

Le maxHeap de 2 147 483 648 octets confirme la limite JVM demandée. Cela ne mesure pas le pic de RAM total. Un relevé Get-Process a montré deux processus Java, sans attribution certaine à tous les processus de cette machine : aucune conclusion de pic mémoire ni arrêt d'un processus tiers n'en a été tiré.

## 6. Problèmes observés et corrections seulement proposées

### Python 3.11 inaccessible — bloquant pour le chemin PySpark de 6B

L'appel direct échoue avant exécution du code Python ; py -3.11 échoue aussi (code 101). Le problème observable porte sur l'accès/lancement des alias WindowsApps dans ce contexte. Le diagnostic ne permet pas de conclure à une installation Python corrompue ni à une incompatibilité PySpark. Aucune installation, réparation, modification d'ACL ou élévation n'a été tentée.

Proposition avant 6B : vérifier le même appel dans le terminal utilisateur et identifier un interpréteur déjà installé et accessible. Si une réparation ou une installation est nécessaire, demander l'accord avant de la réaliser. Alternative à discuter : export OD en Scala avec le shell désormais vérifié. Aucune de ces options n'est mise en oeuvre ici.

### Avertissement Spark UI — non bloquant pour ce calcul

Jetty signale `Unable to mount` puis `AccessDeniedException` pour les ressources UI contenues dans spark-core_2.13-4.2.1.jar, au passage par `toRealPath` / ZIP filesystem. Le contexte Spark démarre malgré cet avertissement. Le chargement des classes et les calculs GraphX réussissent : ce n'est donc pas un échec global de lecture du JAR. L'affichage de la Web UI n'a pas été validé.

Proposition éventuelle : pour un prochain essai sans interface, désactiver temporairement l'UI via `--conf spark.ui.enabled=false`, ou diagnostiquer séparément l'accès aux ressources. Aucun changement appliqué dans le test consigné.

### Historique du REPL — non bloquant

JLine ne peut pas écrire `C:/.scala_history_jline3` (AccessDeniedException). Cela concerne l'historique interactif, pas les données du projet. Le chargement du script continue. Pour une future automatisation, définir une destination d'historique accessible ou désactiver l'historique après vérification de l'option adaptée au REPL installé. Aucun changement du dossier utilisateur Java ou des droits effectué ici.

Le message sur `jdk.incubator.vector` est un avertissement de lancement. Les lignes `System.Management.Automation.RemoteException` proches des barres de progression proviennent de la capture du flux natif stderr par PowerShell ; le contrôle de réussite repose sur les assertions, le marqueur et le code de sortie, pas sur leur absence.

## 7. Intégrité et décision de suite

Une comparaison SHA-256 des 133 fichiers préexistants sous data/ et scripts/ avant/après confirme **zéro modification et zéro disparition**. Le seul ajout sous scripts/ est le test synthétique Scala. Aucun script des étapes 1–5, donnée brute, Parquet ou modèle n'a été modifié. Aucun entraînement ni traitement du dataset complet effectué ; aucun fichier OD créé. Le dossier spark-warehouse reste vide après le test.

Livrables créés :

- scripts/11_graphx_synthetic_check.scala ;
- docs/step6A_graphx_synthetic.log ;
- docs/step6A_graphx_environment.md.

**Phase 6A : test GraphX réussi, réserve Python pour l'export PySpark.** La phase 6B attend la validation utilisateur et la résolution du chemin Python ou la validation explicite d'une alternative Scala. Phases 6C/6D non commencées.
