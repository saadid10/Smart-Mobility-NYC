# Checklist de qualité finale — étape 10A

Statuts fondés sur les contrôles du 20 décembre 2026. `PASS` signifie observé dans ce périmètre ; `WARNING` exige une réserve ou une vérification de soutenance ; `NOT TESTED` n'est pas assimilé à un succès. Preuves : [rapport](step10A_final_validation_report.md) et `artifacts/step10A/`.

| Domaine | Contrôle | Statut | Preuve / limite |
|---|---|---|---|
| Architecture | Branches ML, GraphX et streaming indépendantes après préparation | PASS | Code, manifestes et [Mermaid](final_project_architecture.md) |
| Sources | Quatre mois TLC et SHA-256 bruts | PASS | `artifact_audit.json`, 8B |
| Sources | Manifeste individuel d'acquisition octobre | WARNING | Absent ; SHA et provenance conservés dans 8B |
| Données | Conservation 15 452 332 → 15 452 230 ; 102 exclus ; 15 427 659 admissibles | PASS | PyArrow et manifestes |
| Données | 263 zones, 776 376 clés uniques, zéros distincts des données absentes | PASS | Scan de grille et test frontend |
| Données | Année complète non revendiquée ; heure civile New York indiquée | PASS | API, pages, README |
| ML | Features causales et réinitialisation mensuelle des historiques | PASS | Script 8C et protocole |
| ML | Train/Validation/Test chronologiques ; sélection sur validation, sans refit | PASS | Notebook 8D, protocole figé, SHA |
| ML | Test brut et corrigé recalculés depuis les prédictions, négatives conservées | PASS | `artifact_audit.json`, 75 744 lignes |
| ML | Reproduction complète Colab / entraînement | NOT TESTED | Hors périmètre, aucune session MLlib lancée |
| GraphX | 263 sommets, 37 135 arêtes, degrés/strengths, volumes, boucles | PASS | Scan des exports 6B/6C |
| GraphX | Page/API OD d'octobre ; arcs non présentés comme itinéraires | PASS | Code, parcours Edge |
| Streaming | 24 batches/commits/offsets, conservation et 3 332 cellules égales | PASS | SHA et frames 7D |
| Streaming | Arrêt contrôlé 11 puis reprise 12, sans double comptage observé | PASS | 7D, frontend et Edge |
| Streaming | Reprise après panne brutale ou scalabilité distribuée | NOT TESTED | Ne pas revendiquer |
| Backend | Validation des paramètres / erreurs 422, 404 et 503 simulées | PASS | `http_error_checks.json`, 28 tests |
| Backend | Cache borné et invalidation par redémarrage | PASS | Code et benchmark ; artefacts figés |
| Backend | Première requête Demand Analytics rapide | WARNING | 6 308,73 ms après ; pas de gain froid |
| Backend | Spark absent des requêtes HTTP | PASS | Code et `/api/health` |
| Frontend | Cinq pages avec API réelle, 3D/2D, zéro erreur console/page | PASS | `final/browser_audit.json`, captures Edge headless |
| Frontend | Tooltips sombres en 2D/3D et dans les limites des cinq cartes | PASS | Dix survols et styles calculés : `final/tooltip_audit.json` |
| Frontend | Rejeu Play/Pause/Reset, arrière/avant, vitesse, current/cumulative | PASS | Parcours Edge 9D réexécuté et corrections 10A |
| Frontend | Zone Inspector initial indisponible, zéro vérifié ensuite | PASS | Test 15 et captures |
| Frontend | Fallback 2D et erreur API contrôlée | PASS | `final/interaction_audit.json` |
| Frontend | Fullscreen entrée, sortie programmée | PASS | Edge headless ciblé |
| Frontend | Sortie Fullscreen par touche Escape | WARNING | Non obtenue dans Edge headless ; à vérifier dans Edge normal |
| Frontend | Rendu GPU Edge normal et accessibilité clavier exhaustive | NOT TESTED | Headless SwiftShader seulement ; revue humaine requise |
| Frontend | Build TypeScript/Vite et lint | PASS | Journaux finaux |
| Frontend | Chunks cartographiques sous 500 kB | WARNING | Avertissement Vite conservé pour MapLibre/deck.gl |
| Tests | 28 backend + 15 frontend + 4 scientifiques ciblés | PASS | 47 passés ; l'un ouvre Spark `local[1]` sur trois lignes synthétiques ; message post-exécution Python temporaire documenté |
| Reproductibilité | Verrous Python/npm, scripts relatifs, guide Windows | PASS | Fichiers livrés ; parseur PowerShell sans erreur |
| Reproductibilité | Exécution `.venv` dans PowerShell normal | NOT TESTED | Sandbox refuse l'exécutable ; commandes fournies |
| Dépôt | Exclusions `.venv`, données, caches, artefacts, secrets | PASS | `.gitignore` |
| Dépôt | État Git, fichiers réellement suivis, push | NOT TESTED | `.git` absent ; aucun push |
| Livrables | README, quatre documents spécialisés, rapport et captures 10A | PASS | Fichiers présents |

**Verdict : GO SOUS CONDITIONS.** Exécuter les validations `.venv` et revoir le dashboard dans Edge normal avant la soutenance. Aucun calcul Spark ou entraînement n'est requis pour cette revue.
