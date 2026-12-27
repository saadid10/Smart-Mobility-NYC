# 10A — Audit final, optimisation et validation globale

**Date :** 20 décembre 2026. **Périmètre :** audit en lecture seule d'abord, puis corrections ciblées de code/documentation. Aucun nouveau téléchargement, entraînement, pipeline de données Spark, calcul GraphX ou Structured Streaming. Un test temporel historique a toutefois ouvert une petite session Spark `local[1]` sur un Parquet synthétique, sans lire ou remplacer les artefacts scientifiques. Les artefacts scientifiques d'origine n'ont pas été modifiés. Les preuves sont dans `artifacts/step10A/`.

## A. Résumé exécutif

Les cinq pages fonctionnent avec la véritable API FastAPI et les exports historiques validés. Les contrôles PyArrow/SHA-256 confirment les volumes source, la grille, le test ML, le graphe et le rejeu 7D. Les trois branches ML, GraphX et streaming partagent la préparation des trajets mais restent indépendantes. Le modèle final reste `jan_apr_LR`. Une lenteur mesurée de Demand Analytics à chaud et une course entre Pause et une réponse réseau streaming ont été corrigées sans changer les résultats. La livraison est **GO SOUS CONDITIONS** : revalider les commandes `.venv` dans le PowerShell Windows normal et faire la revue visuelle humaine des captures finales. La première requête Demand Analytics reste autour de six secondes sur ce poste et mérite d'être annoncée pendant la soutenance.

## Méthode et preuves

- Inventaire `README`, scripts, docs, notebook exécuté, données et manifestes, API, frontend, verrous ; lecture légère de métadonnées/colonnes Parquet avec `scripts/step10a_verify_artifacts.py` ; preuve `artifact_audit.json`.
- API mesurée sur un processus Uvicorn local neuf, port 8001, requêtes HTTP séquentielles ; `http_before.json` et `http_after.json` : une requête à froid puis cinq à chaud par endpoint, médiane et P95 par méthode du rang supérieur. La taille est celle du corps HTTP. Mesures propres à cette machine et à ses caches système.
- Cinq pages parcourues dans Edge headless avec API FastAPI réelle, réponses 8000 redirigées vers le port de test 8001 ; cartes WebGL SwiftShader, 2D, mobile et captures `baseline/` et `final/`. Le navigateur headless valide le rendu logiciel ; une revue dans Edge normal avec GTX 1050 Ti reste souhaitable.
- Survol effectif des cinq cartes en 3D et 2D : dix popups affichées dans les limites de leur carte ; styles calculés `rgb(17,28,46)` pour le fond, `rgb(241,245,249)` pour le texte et `rgb(51,65,85)` pour la bordure. Preuves `final/tooltip_audit.json` et captures `final/*_tooltip_*.png`.
- Tests HTTP contrôlés : `/api/health` 200, mois absent/zone spéciale invalides 422, batch hors plage 404, snapshot zone hors plage 422 (`http_error_checks.json`). Aucune copie d'artefact scientifique n'a été altérée pour simuler une erreur.
- Les scripts PowerShell de démarrage passent l'analyse syntaxique ; `start_frontend.ps1` a reconnu un serveur existant sans le tuer. La politique d'exécution locale exige `-ExecutionPolicy Bypass` au niveau du processus. Le Python `.venv` n'est pas accessible dans le sandbox ; les tests backend ont utilisé un Python 3.11 temporaire, avec les mêmes dépendances installées. Les commandes livrées ciblent `.venv`.
- Après le redémarrage de l'API de test pour charger le handler PyArrow, une première tentative Edge a rencontré `ECONNREFUSED` avant l'ouverture du port. Le journal `final/browser_audit_startup_retry.log` est conservé ; après `/api/health=ok`, le parcours final a réussi sur les cinq pages, sans erreur console.

## Audit scientifique et architecture

**Sources et nettoyage.** Les quatre Parquet bruts correspondent aux SHA-256 du manifeste 8B. Les 15 452 332 trajets bruts donnent 15 452 230 nettoyés, soit 102 exclus ; les pickups géographiques totalisent 15 427 659. Les 263 zones polygonales excluent les zones spéciales 264/265 sans géométrie. La grille 8C a 776 376 clés `(zone,date,heure)` uniques, 599 640 observations ML après initialisation des historiques. Les sommes et zéros enregistrés concordent par mois ; l'audit ne crée aucun mois manquant. Les heures sont interprétées selon `America/New_York`, comme heures civiles. La cible est le **pickup observé**, approximation de la demande ; elle ne mesure pas la demande latente. Voir la [matrice de traçabilité](final_data_lineage.md).

**ML.** Le script de features 8C partitionne les fenêtres par zone, année et mois ; les lags et moyennes mobiles se terminent à `t-1`, ce qui évite l'utilisation de la cible courante et réinitialise les historiques entre mois discontinus. Le notebook 8D ajuste le pipeline sur Train, choisit sur Validation et n'ouvre pas le Test pour sélectionner le modèle. Train avril : 145 176 ; Train janvier+avril : 296 664 ; validation 8–19 juillet : 75 744 ; test 20–31 juillet : 75 744. Le protocole figé et les métriques conservent `jan_apr_LR`, sans refit. Validation : MAE 4,0404, RMSE 10,8791, R² 0,9556. Sur les prédictions de Test exportées, le recalcul donne brut MAE 3,880119, RMSE 10,095711, R² 0,962580 ; corrigé à zéro MAE 3,762316, RMSE 10,082430, R² 0,962679. Les 12 565 valeurs brutes négatives restent présentes et la colonne corrigée est exactement `max(0, brute)`. Les SHA-256 du protocole, du manifeste 8C, de l'archive 8D, du notebook exécuté, du checkpoint `jan_apr_LR` et de sept fichiers 8E sélectionnés concordent. Les baselines et autres modèles ont été comparés dans le protocole 8D ; 10A n'a pas réentraîné. Le notebook archivé contient des sorties mais la numérotation d'exécution de plusieurs cellules est nulle : les manifestes et exports restent les preuves opérationnelles les plus fortes.

Le modèle est évalué **rolling one-step-ahead** avec observations passées réelles, pas en prévision autonome. R² = 0,9626 n'est pas une accuracy de 96,26 %. Les fortes demandes sont sous-estimées ; les erreurs varient selon borough et zone, certains R² segmentaires sont négatifs. Les distributions Train/Test et la saisonnalité limitent l'extrapolation. Un RMSE Test inférieur au Train ne prouve pas, seul, l'absence d'overfitting. L'octobre ML historique constitue une expérience séparée.

**GraphX.** Les exports octobre 6B/6C/6D contiennent 263 sommets, 37 135 arêtes orientées, 36 888 hors boucles, 247 boucles et 4 337 309 trajets. L'audit a recalculé les degrés entrants/sortants et les strengths des 263 sommets à partir des arêtes, boucles comprises dans les volumes ; résultats concordants. Six composantes faibles et cinq isolés figurent dans l'analyse. Le PageRank est **topologique non pondéré** ; la zone 132 est en tête du classement enregistré. La page et les endpoints Network affichent des relations OD agrégées entre zones TLC, jamais des routes routières ou GPS. Aucun GraphX relancé.

**Structured Streaming.** Les empreintes de tous les fichiers de l'export 7D concordent avec le manifeste. Les 24 identifiants 0–23 sont distincts et ordonnés ; chaque frame conserve son cumul et ses pickups. Total : 145 831 événements = 145 634 admissibles + 197 spéciaux ; 24 commits et 24 offsets. Les 3 332 cellules comparées au batch indépendant ont zéro différence. L'arrêt était contrôlé après batch 11 et la reprise depuis le même checkpoint commence au batch 12 ; aucune perte ni duplication n'a été constatée **dans cette expérience**. Les durées Spark enregistrées par trigger vont de 3 291 à 12 412 ms ; le tableau les distingue de la vitesse d'animation navigateur. Ces preuves ne couvrent ni panne brutale ni cluster distribué ni flux taxi live.

## B. Anomalies et décisions

| Priorité | Module | Anomalie et preuve | Correction / décision | Statut |
|---|---|---|---|---|
| P1 | Demand Analytics API | À chaud, cinq requêtes `month=all` : médiane 5 126,88 ms, P95 5 144,40 ms avant (`http_before.json`) | Cache borné à 16 réponses pour exports immuables ; redémarrage FastAPI pour invalidation | Corrigé à chaud ; froid reste lent |
| P1 | Streaming replay | En Edge, une réponse réseau en vol pouvait avancer le snapshot après Pause | Jeton de requête invalidé à Pause ; contrôle navigateur rejoué | Corrigé |
| P2 | Streaming Zone Inspector | Avant le premier batch, une zone absente apparaissait à zéro ; source 7D ne représente pas encore d'heure complète | État initial `—`/indisponible ; zéro seulement dans un batch horaire complet vérifié ; test dédié | Corrigé |
| P2 | Streaming graphiques/validation | La légende des deux séries et la portée du bilan final étaient ambiguës | Légende explicite Events/Eligible et libellé journée entière | Corrigé |
| P2 | Frontend Vite | Bundle d'entrée initial 825,44 kB ; pages/cartes chargées ensemble | Pages en chargement différé ; entrée 223,20 kB. Les chunks MapLibre/deck.gl restent volumineux et signalés | Amélioré, avertissement conservé |
| P2 | Reproductibilité | README ancien annonçait 9C en attente ; scripts de démarrage absents ; `.gitignore` minimal | README, guide, scripts PowerShell relatifs et `.gitignore` complétés | Corrigé ; `.venv` à vérifier hors sandbox |
| P2 | FastAPI / PyArrow | `ArrowInvalid` sur un Parquet corrompu n'avait pas de réponse 503 dédiée | Handler 503 générique sans contenu sensible, trois tests d'erreur simulée (fichier absent, valeur invalide, Parquet illisible) | Corrigé ; exports d'origine intacts |
| P2 | Acquisition / archivage | Manifeste individuel brut d'octobre absent de `data/raw/manifests/` ; SHA et provenance repris dans 8B | Documenté ; préserver l'archive complète et les manifestes | WARNING documentaire |
| P2 | Performance cold start | Demand Analytics froid 5 676,52 ms avant et 6 308,73 ms après, sans amélioration démontrée | Ne pas attribuer de gain froid au cache ; annoncer le délai et démarrer l'API avant démonstration | WARNING résiduel |
| P2 | Preuves historiques 9D | Le harnais Edge 9D réutilisé pendant 10A a réécrit ses captures dans `artifacts/step9D/real_api/`, sans sauvegarde préalable | Nouvelles captures datées/isolées dans `artifacts/step10A/` ; les anciennes versions 9D réécrites ne sont pas récupérables ici | Limite de traçabilité des captures, pas des données |
| P3 | Environnement Colab/local | Notebook exécuté sous Python 3.13/Java 21/Spark 4.2.1, dashboard local Python 3.11/Java 17 ; cellules sans compteur d'exécution | Dépendances et protocole documentés, empreintes/export vérifiés | WARNING de reproduction binaire |
| P3 | Dépôt | `.git` non présent dans la copie de travail, impossible de contrôler les fichiers suivis ou un diff Git | `.gitignore` audité ; aucune suppression ni push | NOT TESTED pour état Git |

Aucun P0 détecté. Aucune modification de l'architecture scientifique ou du protocole n'a été faite. Les chemins du dashboard sont résolus depuis la racine ; les chemins absolus `/content/` sont limités au notebook Colab historique. Les scripts anciens d'octobre et leurs rapports sont des archives de phase et ne doivent pas être confondus avec l'expérience multi-mois 8C–8E.

## C. Performances avant / après

| Mesure, même endpoint | Avant | Après | Portée |
|---|---:|---:|---|
| Demand Analytics, première requête | 5 676,52 ms | 6 308,73 ms | Pas de gain froid constaté |
| Demand Analytics, médiane à chaud, n=5 | 5 126,88 ms | **14,77 ms** | Cache des réponses immuables |
| Demand Analytics, P95 à chaud, n=5 | 5 144,40 ms | **15,70 ms** | P95 nearest-rank |
| Corps HTTP Demand Analytics | 63 099 octets | 63 099 octets | Réponse inchangée |
| Bundle d'entrée Vite | 825,44 kB | 223,20 kB | Pages lazy ; chunk cartographique 1 108,24 kB subsiste |

Autres mesures avant, sans optimisation attribuée : Overview froid 3 424,77 ms, chaud médiane 4,73 ms ; Network edges froid 799,87 ms, chaud 47,84 ms ; Forecast test froid 1 312,54 ms, chaud 13,56 ms ; Streaming summary froid 106,68 ms, chaud 1,97 ms ; Streaming zones froid 38,16 ms, chaud 3,79 ms. Après, leurs médianes respectives sont 3,74, 41,44, 16,10, 2,19 et 3,35 ms ; les variations ne sont pas revendiquées comme gains causaux. Pour un processus neuf, Working Set avant/après la série : 110,4/327,4 Mo avant modification, 111,5/284,8 Mo après ; mémoire privée 587,4/1 041,3 Mo puis 587,7/994,3 Mo. Ces instantanés incluent les caches et l'allocateur Python, sans mesure isolée fiable du coût du cache. Les temps « page prête » Edge dépendent aussi des tuiles et caches : ils ne constituent pas un benchmark comparatif contrôlé.

## D. Tests, navigateur et régression

| Contrôle | Résultat 10A | Preuve |
|---|---|---|
| Backend FastAPI | 28 réussis, 0 échec | `backend_tests.log` |
| Frontend Node | 15 réussis, 0 échec | `frontend_tests.log` |
| Scientifiques ciblés | 4 réussis, dont un test Parquet synthétique sous Spark `local[1]` ; 0 échec déclaré ; message `Access denied` post-exécution du Python temporaire | `scientific_tests.log` |
| Lint et TypeScript/Vite build | PASS ; avertissement de chunks >500 kB | `frontend_lint.log`, `frontend_build.log` |
| Artefacts PyArrow/SHA-256 | PASS | `artifact_audit.json`, `artifact_check.log` |
| Edge/API réelle | 5 pages 3D puis 2D, zéro erreur console/page dans le parcours automatisé ; captures desktop et mobile | `final/browser_audit.json`, images `final/` |
| Tooltips Edge/API réelle | 10 survols réussis, un par page/mode ; contraste sombre et positions dans la carte | `final/tooltip_audit.json`, captures |
| Streaming interactif Edge/API réelle | Play/Pause/Reset, avant/arrière, vitesse, portée current/cumulative, frontière 11/12, sélection de zone, final 145 831 et 24/24 vérifiés après correction | captures `final/streaming_*.png` et harnais 9D exécuté pendant 10A |
| HTTP invalides | 422/404 attendus | `http_error_checks.json` |
| `.venv` stable en PowerShell normal | Non exécuté dans ce sandbox | [guide](project_execution_guide.md) |

Le total des tests unitaires/ciblés exécutés ici est **47 réussis, 0 échoué**. Les parcours navigateur et l'audit d'artefacts sont des contrôles supplémentaires, non ajoutés artificiellement à ce total. Les scripts de pipeline Spark historiques, une reproduction Colab complète, le rechargement de modèle sur toutes les lignes et un essai sur cluster sont **non exécutés**. Le seul Spark lancé dans les tests est `local[1]` sur trois lignes synthétiques pour le contrat temporel. Les captures 3D ont été produites avec SwiftShader ; l'inspection visuelle humaine sur Edge normal reste la validation finale de l'effet 3D matériel. Le fallback 2D et l'état d'erreur navigateur sont couverts par le contrôle ciblé `final/interaction_audit.json`. Le plein écran est entré, puis quitté par l'API navigateur ; `Escape` n'a pas provoqué la sortie sous Edge headless.

## E. Intégrité et reproductibilité

Les SHA-256 concordants, les métadonnées Parquet, l'unicité des clés, les métriques recomputées et les contrôles de conservation documentés permettent de conclure que **les artefacts scientifiques inspectés** correspondent aux versions validées. L'audit 10A n'a écrit que code, documentation, journaux et captures. Aucun modèle ni dataset n'a été remplacé. Les caches FastAPI sont en mémoire et vidés au redémarrage. La distribution du projet doit inclure les gros exports non suivis par Git, avec leurs manifestes ; `requirements-lock-tested.txt` et `frontend/package-lock.json` permettent l'installation des dépendances sur une copie adaptée.

## F. Verdict

**GO SOUS CONDITIONS.** Les résultats scientifiques, l'API, les cinq pages et les tests ciblés sont cohérents et défendables pour la soutenance. Avant de présenter : (1) exécuter les commandes `.venv` du [guide](project_execution_guide.md) dans le PowerShell Windows normal et conserver leur sortie ; (2) ouvrir les cinq pages dans Edge normal avec API réelle pour confirmer rendu GPU/Fullscreen, navigation et lisibilité ; (3) transporter les exports scientifiques immuables avec leurs manifestes. Le délai initial de Demand Analytics et les limites de la validation locale doivent être annoncés sans les masquer. L'étape 10B n'a pas été commencée.
