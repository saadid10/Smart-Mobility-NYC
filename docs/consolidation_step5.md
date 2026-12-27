# Consolidation après l'étape 5

Date : 14 décembre 2026. Périmètre : documentation uniquement, avant GraphX.

## 1. Méthode et niveau de preuve

Les scripts d'acquisition et 01–10, les rapports Markdown, la source LaTeX, le manifeste de dépendances, les métadonnées JSON des modèles courant/archivé et l'inventaire des artefacts ont été examinés. La documentation technique Apache Spark/Arrow a été consultée pour les conventions temporelles et GraphX.

Aucun entraînement, aucune session Spark, aucune installation ni modification de données n'a été effectué. Les Parquet n'ont pas été relus avec un moteur de données : les volumes et scores sont ceux des rapports historiques, confrontés au code et aux artefacts présents. Le précédent audit de session a constaté l'échec des alias Python WindowsApps et d'un interpréteur Python 3.13 ; cela ne démontre pas que l'environnement utilisé lors des entraînements était défectueux. Le PDF est conservé, non extrait et non recompilé ; sa source LaTeX a été examinée.

Un inventaire SHA-256 des 146 fichiers initiaux a été conservé en mémoire avant édition pour contrôler les changements à la fin. Il ne constitue pas un manifeste de provenance des téléchargements d'origine.

## 2. État consolidé et corrections documentaires

Les étapes 1–5 sont réalisées : ingestion, exploration, préparation, RDD/SQL et MLlib. La présence des sorties et des métadonnées corrobore les rapports d'exécution. GraphX, Structured Streaming et Streamlit ne sont pas commencés. Aucun pourcentage global d'effort n'est déduit du simple nombre d'étapes.

| Document | Correction documentaire |
|---|---|
| README racine | Architecture, données, avancement réel, limites ML, commandes et contraintes RAM |
| data/README.md | Les données préparées ne sont plus présentées comme futures ; renvoi vers l'inventaire actuel |
| audit_avancement_2026-12-13.md | Bandeau historique : état avant nettoyage, estimation 22 % obsolète |
| diagnostic_anomalies_etape_3A.md | Bandeau historique : décisions appliquées ensuite en 3B |
| data_exploration_report.md | Rapport de jalon historique ; ses prochaines étapes sont déjà réalisées |
| data_cleaning_report.md et audit_step3B_consistency.md | Rapports de jalon conservés ; renvoi vers l'état courant |
| step4_analytics_report.md | ML désormais réalisé ; GraphX reste à faire |
| audit_step5_final.md | Audit historique de l'ancien modèle malgré le nom « final » |
| step5_ml_report.md et step5_causal_correction_report.md | Précision sur l'inférence : historiques externes au PipelineModel et scores d'export arrondis |
| consolidation_step5.md | Présent audit et recommandations non appliquées |
| plan_graphx_step6.md | Plan détaillé, aucune implémentation |

Les bandeaux ajoutés aux rapports préservent leur contenu initial et leur chronologie. Les formulations anciennes contradictoires doivent se lire comme des constats à leur date. Le PDF et le LaTeX restent des instantanés ; leurs mentions d'autonomie, de décalage UTC fixe et de sauvegarde atomique sont nuancées ici.

## 3. Résultats ML et portée scientifique

Source chiffrée : [rapport ML](step5_ml_report.md), [comparaison avant/après](step5_causal_correction_report.md). Modèle courant : `GBT_iter50_depth6_lr0.08`. Les métadonnées confirment 50 arbres, profondeur 6, pas 0.08, seed 42, subsamplingRate 0.8, 27 composantes et Spark 4.2.1. L'assembleur courant contient `zone_cum_mean` ; l'archive contient `zone_train_mean`.

| Périmètre 263 zones | Train | Validation | Test |
|---|---:|---:|---:|
| Heures | 403 | 86 | 87 |
| Observations | 105 989 | 22 618 | 22 881 |
| Début, heure métier documentée | 08/10 00h | 24/10 19h | 28/10 09h |
| Fin | 24/10 18h | 28/10 08h | 31/10 23h |

Après 168 heures d'amorçage, 151 488 observations sont exploitables. La causalité des fenêtres dépend d'une ligne unique par zone et par heure, d'une grille continue et d'un ordre temporel correct : un `lag(..., 24)` décale 24 lignes, pas intrinsèquement 24 heures.

- **Test final GBT : MAE 4.858, RMSE 13.704, R² 0.9593.** Sur les 258 zones actives : MAE 4.949, RMSE 13.836, R² 0.9592.
- **Validation : lag168h est meilleur**, RMSE 10.015 contre 11.296 pour GBT. La boucle de sélection compare quatre modèles MLlib, sans inclure les baselines dans `best_entry`.
- Test : la référence hebdomadaire obtient RMSE 14.497. Le gain du GBT est d'environ 5,5 %, sur cette fenêtre seulement.
- Les observations réelles de validation/test sont utilisées comme historique pour les heures suivantes : conforme à un rolling one-step-ahead si elles sont disponibles à temps, pas à une prévision multi-horizon autonome.
- Un mois ne démontre ni robustesse annuelle ni transférabilité à d'autres villes. Le test ne couvre que 87 heures et a déjà été examiné avant/après correction : les prochaines décisions nécessitent une nouvelle période de test préservée.
- R² n'est pas une exactitude en pourcentage ; l'importance de `lag_168h` (60,08 % dans le rapport) n'est pas une précision ni une preuve causale. L'effet d'Halloween reste une hypothèse explicative.
- `is_active_zone` est calculé sur tout le mois ; il n'entre ni dans les features ni dans le filtre principal d'apprentissage. Son usage comme filtre futur nécessiterait une définition fondée sur le passé.

### Contrat d'inférence à expliciter avant toute utilisation future

Le PipelineModel comporte deux StringIndexerModel, un OneHotEncoderModel, un VectorAssembler et un GBTRegressionModel. Il reçoit :

- `Borough`, `service_zone`, `area_km2` ;
- `zone_cum_mean`, `lag_1h`, `lag_2h`, `lag_24h`, `lag_168h`, `rolling_mean_3h`, `rolling_mean_24h` ;
- `hour_num`, `dow_num`, `hour_sin`, `hour_cos`, `dow_sin`, `dow_cos`, `is_weekend_num`.

Les identifiants et l'heure doivent être conservés pour relier les prédictions aux zones. La cible de l'heure à prévoir n'est pas nécessaire au modèle. En revanche, `build_causal_features()` est une fonction de préparation d'un jeu historique étiqueté, avec une date de début codée en dur : ce n'est pas encore une API d'inférence pour une heure future sans cible.

La moyenne cumulative nécessite une somme et un nombre d'observations depuis l'origine convenue, pas seulement les 168 dernières heures. Les autres lags nécessitent au moins sept jours d'historique complet. L'heure inconnue doit être distincte d'une heure observée sans course (zéro) ; ne pas fabriquer des observations futures nulles remplacées par zéro dans l'état historique.

Le clipping à zéro et l'arrondi à deux décimales sont faits hors pipeline. Le contrôle de rechargement compare des prédictions arrondies à deux décimales : `max_diff=0` ne prouve pas une identité bit à bit des valeurs non arrondies. Le rapport annonce une MAE de 4.859 depuis l'export arrondi contre 4.858 avant arrondi. Conserver cette distinction dans les vérifications futures.

## 4. Audit temporel Spark / PyArrow

### Constats vérifiés et incertitudes

1. Le rapport d'exploration décrit les timestamps des trajets bruts comme `timestamp_ntz` (heure civile sans fuseau).
2. Le script 05 calcule `pickup_hour` via `date_trunc` et les durées via `unix_timestamp`. Le script 07 construit son calendrier avec des littéraux `TIMESTAMP` et `sequence`. Les scripts ne fixent ni `spark.sql.session.timeZone` ni `spark.sql.timestampType`.
3. Le script 10 utilise `pickup_hour` pour les fenêtres/splits et des casts `timestamp` pour les bornes. Les résultats dépendent donc de l'interprétation temporelle aux étapes de conversion.
4. L'ancien audit ML rapporte des heures PyArrow inférieures d'une heure aux heures affichées par Spark. Ce décalage est un constat historique sur des bornes, pas une preuve de fuseau métier ni de cohérence sur toutes les lignes.
5. Le fuseau réellement utilisé lors de chaque écriture n'a pas été journalisé dans le dépôt. Le fuseau de cette session ou celui de Windows aujourd'hui ne permet pas de le déduire rétrospectivement. Aucun contrôle runtime des schémas Parquet ni des transitions DST n'a été effectué ici.

Spark distingue les timestamps avec interprétation de session (LTZ) des heures civiles sans fuseau (NTZ). Un instant et son affichage local doivent être distingués. Référence : [types Spark 4.2.1](https://spark.apache.org/docs/4.2.1/sql-ref-datatypes.html). La documentation [Arrow sur les timestamps](https://arrow.apache.org/docs/python/timestamps.html) décrit également les effets du fuseau de session lors des conversions ; elle ne valide pas à elle seule la sémantique des Parquet du projet.

### Convention proposée pour les nouveaux modules — non appliquée

| Champ / usage | Convention |
|---|---|
| `pickup_local_ntz` | Heure civile originale, sans fuseau incorporé ; convention métier America/New_York explicitée |
| `event_time_utc` | Instant converti une seule fois depuis l'heure locale avec America/New_York ; UTC pour stockage/interchange et fenêtres streaming |
| `pickup_date_local`, `hour_local`, jour ISO | Dérivés de l'heure civile métier, pas d'une date UTC |
| Session Spark des futurs modules | `spark.sql.session.timeZone=UTC`, types explicitement choisis ; conversion locale explicite |
| PyArrow / Pandas | UTC conscient du fuseau pour les instants, heure locale sans fuseau pour les champs NTZ ; ne pas confondre localisation et conversion |
| Affichage | Conversion d'un instant UTC valide vers America/New_York ; libellé du fuseau dans l'interface |

Exemple de contrat à tester ultérieurement : `2026-10-08 00:00` à New York correspond à `2026-10-08 04:00Z`. Ne pas interpréter directement les anciens `pickup_hour` comme des instants NYC validés et ne pas leur appliquer systématiquement +1 h. Changer le fuseau de session ne répare pas des instants mal encodés.

Pour le dashboard sur les sorties existantes, reconstruire provisoirement une heure civile d'affichage avec `pickup_date` + `hour`, après contrôle de cohérence, et la présenter comme heure métier documentée. Cela ne reconstitue pas automatiquement un instant fiable. Le graphe OD mensuel peut éviter toute conversion temporelle en utilisant la table déjà limitée à octobre.

Pour une future extension multi-mois, gérer les heures locales ambiguës ou inexistantes au changement d'heure : une heure sans offset peut être impossible à désambiguïser. Prévoir un statut de qualité et une règle explicite ; ne jamais deviner silencieusement. Une journée n'a pas toujours 24 heures, et « même heure locale la semaine précédente » n'est pas toujours équivalent à un décalage de 168 heures UTC. L'amorçage, les clés et les fenêtres doivent alors être revus.

### Vérifications légères proposées, non exécutées

- Lire les schémas et annotations Parquet avec PyArrow ; inspecter les unités et `isAdjustedToUTC`, les bornes et les colonnes locales.
- Comparer un petit échantillon de `pickup_hour` avec `pickup_date` + `hour`, au début/à la fin du mois et autour des changements d'heure des fuseaux potentiellement impliqués.
- Vérifier 744 heures métier distinctes et une clé unique par zone/heure sur octobre, sans décalage de date.
- Tester sur quelques timestamps synthétiques les conversions aller-retour Spark/PyArrow et les cas DST ; journaliser types, fuseau de session et fuseau JVM.
- Toute migration future doit produire des artefacts versionnés séparés, après décision explicite, sans réécrire les sorties de référence actuelles.

## 5. Données réutilisables pour les prochains modules

Schémas ci-dessous établis à partir des sélections du code et des rapports, sans relecture des lignes Parquet.

| Source | Structure utile | Réutilisation / limites |
|---|---|---|
| yellow_taxi_clean.parquet | PU/DO IDs, libellés, flags, dates, mesures brutes et nettoyées ; 46 colonnes | Source des arêtes OD et des événements historiques ; projeter tôt ; environ 134,74 Mio compressés |
| taxi_zones_4326.geojson | LocationID, Borough, Zone, service_zone, surface, centroïdes, flags, geometry | Référentiel des sommets et carte ; 265 entrées, 263 géométries confirmées ; environ 4,26 Mio |
| hourly_demand.parquet | Clé zone/heure ; pickup_count, moyennes, revenu nettoyé, comptes e-hail/négatifs, calendrier, métadonnées | Grille complète et référence batch pour le streaming ; environ 1,82 Mio ; ne contient pas DOLocationID |
| ml_predictions.parquet | split, model_name, zone/libellés, heure/date, lags 1/24/168, actual_pickup_count, pred_baseline_lag24, pred_best_model | Comparaison réel/prédit ; environ 0,37 Mio ; lag_168h sert directement de baseline hebdomadaire |
| models/demand_best_model | Cinq stages, paramètres et arbres | Inférence future après préparation des features ; inutile à charger pour visualiser les prédictions existantes |

### GraphX

Les trajets nettoyés contiennent les deux extrémités ; `hourly_demand` ne permet pas de reconstruire les destinations. Les requêtes Q5 affichent seulement des tops : elles ne fournissent pas un graphe complet exporté. Prévoir sommets, toutes les arêtes OD agrégées, métriques et manifeste de périmètre. Voir le [plan GraphX](plan_graphx_step6.md).

### Structured Streaming

Prévoir un petit export d'événements de 1–2 jours (heure événement, PU, DO et éventuellement flags), des lots ordonnés, un dossier d'arrivée distinct, un checkpoint dédié et une sortie d'agrégats. `maxFilesPerTrigger=1` borne le nombre de fichiers, pas leur taille ni leur ordre métier : publier les lots successivement selon un manifeste. Ne pas utiliser les quatre grosses partitions de trajets comme simulation horaire.

Définir le retard admissible, le watermark et le mode de sortie avant implémentation. Vérifier la clôture des dernières fenêtres, la reprise et l'absence de doublons au rejeu. Comparer au batch uniquement sur le même sous-ensemble et la même politique de retard. Un agrégat streaming absent n'est pas automatiquement un zéro avant clôture. Présenter ce module comme un rejeu historique, pas comme un flux TLC temps réel.

### Streamlit

Réutiliser le GeoJSON, la grille horaire et les prédictions. Afficher les baselines, le split et le fuseau ; ne pas extrapoler la couverture de validation/test à tout le mois. Préparer les métriques d'erreur par zone/jour/heure, les tops OD et résultats GraphX. Mettre en cache uniquement ces petits résultats.

Les sommes de pickup_count se réagrègent exactement. En revanche, la moyenne des `avg_*` horaires n'est pas une moyenne des trajets : les dénominateurs de valeurs valides ne sont pas tous exportés. Pour des KPI économiques exacts, exporter ultérieurement sommes et comptes valides par métrique depuis les trajets nettoyés. `total_revenue_clean` exclut les montants neutralisés : ce n'est pas un revenu net comptable.

## 6. Reproductibilité et mémoire

| Constat | Recommandation restante |
|---|---|
| requirements.txt utilise seulement des minima | Créer ultérieurement un environnement isolé, relever les versions réellement compatibles et figer un manifeste ; ne pas inventer un lock depuis les seuls rapports |
| Modèle écrit avec Spark 4.2.1 | Préserver cette référence et tester le rechargement avant toute mise à niveau ; aligner Spark/Scala/GraphX |
| Java/Hadoop documentés historiquement | Vérifier JAVA_HOME, HADOOP_HOME, accès aux exécutables et commandes de version avant exécution |
| Python WindowsApps inaccessible dans l'audit précédent | Identifier un interpréteur valide ; configurer les workers avec le même interpréteur ; ne pas réinstaller automatiquement |
| Chemins relatifs dans 01–10 | Lancer depuis la racine ; centraliser ultérieurement les chemins à partir du fichier source |
| Dates et totaux figés dans 05/07/08/09/10 | Paramétrer période et contrôles avant ajout d'autres mois ; les téléchargements seuls ne suffisent pas |
| local[*], driver 2g/3g, partitions SQL 8 | Futurs modules : local[2], driver 2g, 4 partitions initiales, exécutions séquentielles et mesures RAM |
| Quelques caches ML sur les splits agrégés | Ne pas extrapoler le commentaire « <60 Mo » à une mesure ; jamais de cache intégral des trajets ni collect/toPandas massif |
| Écriture temporaire puis suppression de l'ancienne cible | Ce remplacement n'est pas atomique de bout en bout ; prévoir versions de sorties et publication après validation |
| Téléchargeur susceptible de remplacer un fichier invalide | Son idempotence ne garantit pas l'immutabilité ; protéger l'archive et reproduire dans un autre emplacement |
| Pas de tests dédiés ni journal complet de run | Prévoir contrôles ciblés, identifiant de run, versions, paramètres, chemins, empreintes et compte rendu |
| LaTeX référence des figures sous un chemin personnel externe | Rapatrier ultérieurement figures et génération dans docs ; PDF non reproductible depuis le seul dossier actuel |

Ne pas modifier les réglages des scripts historiques pendant cette phase. La mémoire du driver est un budget heap JVM, pas une limite de RAM totale. La configuration doit être fixée au lancement lorsque nécessaire, puis vérifiée ; voir [configuration Spark](https://spark.apache.org/docs/4.2.1/configuration.html). Fermer les sessions précédentes et éviter Spark Python, spark-shell et dashboard simultanés.

Le README distingue les diagnostics sans Spark, les scripts analytiques et ceux qui écrivent ou entraînent. Aucun script existant ne propose un mode de vérification légère universel : ne pas lancer `main()` pour simplement vérifier un artefact.

## 7. Contrôles d'acceptation et bilan

Contrôles effectués pendant la consolidation :

- Lecture statique des scripts et rapprochement avec les rapports ; présence des sorties et de l'archive.
- Lecture des métadonnées JSON : correction zone_cum_mean, cinq stages, paramètres GBT et dimension 27.
- Lecture JSON du GeoJSON : 265 entrées, 263 géométries non nulles ; ceci ne remplace pas une nouvelle validation topologique.
- Vérification finale des liens locaux Markdown et des empreintes avant/après pour limiter les changements à la documentation.

Contrôles futurs légers, sans entraînement :

| Contrôle | Résultat attendu / limite |
|---|---|
| Métadonnées Parquet brut/clean | 4 366 094 / 4 366 059 lignes documentées ; schémas attendus |
| Grille horaire, colonnes sélectionnées | 195 672 lignes ; 263 zones ; unicité zone/heure ; 4 359 650 pickups ; 88 746 zéros |
| Prédictions, colonnes sélectionnées | 45 499 lignes ; 22 618 val + 22 881 test ; pas de doublon de clé ; aucune valeur cible/prédiction manquante |
| Métriques depuis l'export | RMSE proche de 13.704, R² proche de 0.9593 ; MAE proche de 4.859 à cause de l'arrondi |
| Test synthétique de causalité | Modifier y(t) et le futur ne change aucune feature de t ; les zéros observés sont conservés |
| Inférence de rechargement sur un petit échantillon | Même prétraitement et post-traitement ; tolérance d'arrondi documentée |
| Temps et DST | Conversions explicites, aucune conversion constante +1h, ambiguïtés détectées |

Les résultats des anciens entraînements n'ont pas été réexécutés ni certifiés numériquement à nouveau. Aucune correction temporelle, de sauvegarde ou de code n'est appliquée. Le plan GraphX constitue le prochain livrable à valider avant implémentation.

### Résultat des contrôles documentaires de cette consolidation

- 29 liens Markdown locaux vérifiés : aucune cible manquante ; blocs de code correctement fermés.
- Comparaison SHA-256 : 11 fichiers existants modifiés, tous documentaires ; 2 documents créés ; aucun fichier supprimé ; 135 fichiers initiaux inchangés.
- Les scripts, requirements.txt, données brutes, Parquet, modèles, PDF et source LaTeX font partie des fichiers inchangés.
- Pour les 9 rapports annotés, le texte initial a été comparé avant/après retrait du bandeau ajouté : contenu historique identique.
- Aucun entraînement, traitement Spark, téléchargement de données, installation ou test numérique des métriques exécuté. Les références techniques web ont été consultées en lecture seule.
