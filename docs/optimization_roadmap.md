# AUDIT-01 — Feuille de route priorisée

**15 décembre 2026.** Plan issu de [l'audit global](global_project_audit.md). Il décrit des travaux futurs ; **aucune correction ni étape 8A n'a été commencée pendant l'audit**. Les coûts sont des estimations qualitatives d'effort, pas des temps mesurés. Ordre proposé pour une machine Windows de 8 Go et un délai court.

## Décision et chemin critique

**GO SOUS CONDITIONS pour 8A (acquisition brute seulement).** Aucun P0 établi. Exiger un mois explicite, une source officielle, un manifeste d'acquisition et la préservation d'octobre avant la première nouvelle donnée. Formaliser et tester le temps civil de New York **avant** le premier nettoyage/grille multi-mois. Geler le protocole ML **avant** le réentraînement. Les pages supplémentaires ne doivent pas retarder ces prérequis.

```mermaid
flowchart LR
  P[Provenance et Python stable] --> A[8A : acquérir mois explicites]
  T[Contrat heure civile / DST] --> G[Préparer grille multi-mois versionnée]
  A --> G
  G --> M[Protocole ML gelé et entraînements séquentiels]
  M --> API[Sélection d'artefacts validés dans API]
  API --> UI[Pages React restantes]
```

## 1. Corrections immédiates, avant 8A

| Ordre | ID / priorité | Action vérifiable | Critère de fin | Effort / risque |
| --- | --- | --- | --- | --- |
| 1 | D01 / P1 | Imposer `--month` ou une liste explicite ; persister pour chaque source TLC URL, mois, taille, date/heure UTC, `Last-Modified` si disponible et SHA-256 calculé après téléchargement ; journaliser le fichier local et le statut de vérification. | Chaque nouveau brut a un manifeste non ambigu ; octobre et ses empreintes restent inchangés. | Faible ; vérifier que relance ne remplace pas un brut validé. |
| 2 | R01 / P1 | Choisir un Python 3.11 stable hors `%TEMP%`, documenter Java/Spark/Scala et versions Python testées, fournir commandes PowerShell depuis la racine. Ne pas installer pendant cet audit. | `python` ou commande explicite fonctionne sur nouveau terminal ; `pip check` et les 7 tests API passent après installation future. | Moyen ; variations de dépendances. |
| 3 | T01 / P1 | Écrire le contrat temps : TLC `timestamp_ntz` = heure civile New York ; clé date+heure et choix sur répétition DST ; UTC réservé aux horodatages techniques, session Spark explicitement fixée. | Exemple et test documentés sur transition automne/printemps ; résultat PyArrow/Spark conforme, sans règle `+1 h` globale. | Moyen ; changement de schéma/clé dans les nouveaux runs seulement. |

**Séquence courte recommandée :** 1 et 2 permettent l'acquisition 8A. La règle 3 peut être finalisée parallèlement à la collecte brute mais doit être acceptée avant les transformations 8B. Acquérir août et septembre 2026 ne doit pas écraser `data/raw/yellow_taxi/yellow_tripdata_2026-10.parquet` ni les sorties d'octobre.

## 2. Avant reconstruction et réentraînement ML

| Ordre | ID / priorité | Action | Critère de fin | Effort / risque |
| --- | --- | --- | --- | --- |
| 4 | T01 / P1 | Produire une nouvelle grille versionnée à clés civiles explicites ; comparer date, heure, zone et total avec les bruts/clean de chaque mois ; tester la transition DST. | Aucune heure perdue ou fusionnée silencieusement ; somme grille = pickups admissibles, écart UTC/civil expliqué. | Moyen à élevé ; une migration peut empêcher une comparaison naïve avec octobre historique. |
| 5 | A01 / P1 | Rendre chemins et périodes paramétrables dans scripts de préparation ; manifeste de run avec entrées, schémas, paramètres et contrôles ; garder les runs validés en lecture seule. | Nouveau run multi-mois sans écraser modèle, prédictions, GraphX ni streaming d'octobre. | Moyen ; références croisées à actualiser. |
| 6 | M01 / P1 | Prédéfinir Train/Validation/Test et horizon one-step-ahead. Réserver un Test futur non regardé ; si indisponible, signaler qu'octobre n'est plus vierge. Comparer historique court/long, lag24, lag168, RF et GBT sur mêmes cellules. | Tableau unique de périmètres et splits enregistré **avant** toute recherche d'hyperparamètres ; pas de fit encodeur hors Train. | Faible pour protocole, moyen/élevé pour exécution ; trop de candidats consomment RAM/temps. |
| 7 | M02 / P1 | Évaluer par borough, zone, heure, zéro/non-zéro et quantile de demande ; publier MAE/RMSE, biais, effectifs et erreurs de pointe. | Le score global n'est jamais présenté sans diagnostics locaux ; la baseline gagnante sur Validation est explicitement discutée. | Faible ; petites strates peuvent être instables. |

**Budget 8 Go :** un seul processus Spark à la fois, départ `local[2]`, driver 2 Go et 4 partitions SQL pour les nouveaux runs, traitement séquentiel des mois/candidats. Utiliser Parquet projeté et agrégations Spark ; ne charger ni 4,36 M ni trois mois de courses dans Pandas. Les paramètres sont un point de départ déjà éprouvé en streaming, **pas une performance ML multi-mois garantie**. Mesurer durée/RSS et décider ensuite si cache ou nombre de partitions doit changer.

## 3. Backend, dashboard et tests après données validées

| Ordre | ID / priorité | Action | Critère de fin | Effort / risque |
| --- | --- | --- | --- | --- |
| 8 | A01 / P1 | Ajouter un catalogue de runs `status=validated`, période et schéma ; FastAPI choisit explicitement un artefact compatible et renvoie `run_id`/périmètre dans les réponses. | Aucune combinaison silencieuse de grille, prédictions et graphe de périodes différentes. | Moyen ; règles de compatibilité à définir. |
| 9 | Q01 / P2 | Étendre les tests API : date hors période, schéma manquant, artefact absent, sélection de run, zéro/missing, cache, contrat GraphX/Streaming ; garder les 7 tests existants. | Tests de contrats légers sans Spark ; sorties représentatives chargées en fixtures réduites. | Moyen ; fixtures à maintenir. |
| 10 | B01 / P2 | Profiler le chargement et les scans FastAPI après trois mois ; filtrage Arrow ou préagrégats **si** la latence/RAM devient problématique. | Mesures avant/après sur mêmes requêtes ; pas d'optimisation spéculative. | Moyen ; gestion du cache/invalidation. |
| 11 | U01/U02 / P2 | Graduations de graphique adaptatives ; `fitBounds` sur le borough filtré avec sélection zone prioritaire ; tests visuels desktop/mobile. | Pas de « 0k » répété pour petites valeurs et cadrage cohérent borough/zone. | Faible ; EWR et petits polygones à vérifier. |
| 12 | Pages prévues | Demand Analytics : grille ; Mobility Network : métriques et corridors GraphX ; AI Forecasting : comparaisons et limites ; Streaming Monitor : 24 états historiques et point de reprise. Réutiliser types, hooks, service et filtre de période. | Chaque page affiche provenance/run, états loading/error/empty, périmètre ; Monitor est clairement une **animation de rejeu historique**, jamais un flux live. | Moyen à élevé ; la qualité d'interprétation compte plus que le nombre de graphes. |

La page Mobility Network peut utiliser les sorties 6B/6C déjà suffisantes ; ne pas relancer GraphX pour un algorithme supplémentaire. Le Monitor peut utiliser l'export 7D existant ; ne pas relancer Structured Streaming pour une animation UI. FastAPI reste lecteur d'artefacts, sans Spark à la requête.

## 4. Optimisations facultatives ou conditionnées à une mesure

| ID | Proposition | Quand la faire | Ce qu'il faut éviter |
| --- | --- | --- | --- |
| S01 / P2 | Réduire scans RDD répétés ou le garder comme démonstrateur indépendant | Si étape 4 est réexécutée sur trois mois ; comparer durée réelle | Mettre tout le clean en cache sur 8 Go sans mesure |
| B01 / P2 | Préagréger par date/zone ou pousser des prédicats PyArrow | Si API multi-mois montre latence/RSS élevés | Préoptimiser l'Overview d'un mois qui fonctionne |
| Frontend / P2 | Vérifier poids réseau compressé, lazy loading carte, responsive et navigation clavier | Avant soutenance, sur la build finale | Introduire un état global ou framework supplémentaire sans besoin |
| R02 / P2 | `.gitignore` racine, attributions TLC/OpenFreeMap et licence du code | Avant dépôt GitHub/publication | Ajouter données brutes, modèles ou checkpoints volumineux par erreur |
| H01 / P3 | Archiver fixture Overview inutilisée et indexer les rapports courants | À la fin, après stabilisation | Supprimer les rapports historiques utiles à la traçabilité |

## 5. Finalisation et preuve de qualité

1. **Traçabilité :** matrice source → run clean → grille → modèle/graphe/streaming → API/UI, avec versions et SHA des entrées utiles.
2. **Validation données :** volumes par mois, identifiants TLC, 263 zones géométriques/EWR, 264–265 spéciaux, zéros de grille, clés uniques, tests DST ; rapporter tout écart au lieu d'ajuster les chiffres.
3. **Validation ML :** mêmes observations pour toutes les méthodes, Test futur gelé, score global et strates, distinction rolling one-step vs horizon réel ; conserver anciens résultats sans les présenter comme nouveau Test.
4. **Validation applications :** sept tests actuels plus contrats des nouveaux endpoints, lint, test manuel clavier/mobile et filtres ; démarrage FastAPI/React via deux commandes PowerShell simples avec environnement stable.
5. **Soutenance :** montrer la question métier, les conservations, les décisions méthodologiques, les limites local/DST/pointes de demande. Ne pas revendiquer une scalabilité distribuée, un flux réel de taxis ou une tolérance à panne brutale.

## Ce qui ne vaut pas le coût maintenant

Kafka, Docker, cluster simulé, nouvel algorithme GraphX sans question métier, multiples mois de tuning exhaustif, réécriture complète FastAPI/React, nouveau modèle profond sans baseline équitable. Ces ajouts augmenteraient le risque d'intégration sans résoudre les faiblesses vérifiées par AUDIT-01.
