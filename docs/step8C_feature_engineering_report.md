# Étape 8C — Grille et features causales des quatre saisons 2026

Périodes distinctes : janvier, avril, juillet et octobre. Aucune cellule pour les mois absents ; `pickup_count` est la cible. Aucune transformation statistique apprise ni aucun entraînement.

| Mois | Grille | Pickups conservés | Zéros réels | Warm-up hors ML | Observations ML | Temps (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-01 | 195,672 | 3,718,951 | 73,331 | 44,184 | 151,488 | 49.59 |
| 2026-04 | 189,360 | 3,825,196 | 74,042 | 44,184 | 145,176 | 16.52 |
| 2026-07 | 195,672 | 3,523,862 | 96,529 | 44,184 | 151,488 | 15.36 |
| 2026-10 | 195,672 | 4,359,650 | 88,746 | 44,184 | 151,488 | 17.25 |
| **Total** | **776 376** | **15 427 659** | — | **176 736** | **599 640** | — |

## Valeurs manquantes des historiques dans la grille complète

| Mois | lag 1h | lag 2h | lag 24h | lag 168h | moyenne 3h | moyenne 24h | cumul antérieur |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-01 | 263 | 526 | 6,312 | 44,184 | 263 | 263 | 263 |
| 2026-04 | 263 | 526 | 6,312 | 44,184 | 263 | 263 | 263 |
| 2026-07 | 263 | 526 | 6,312 | 44,184 | 263 | 263 | 263 |
| 2026-10 | 263 | 526 | 6,312 | 44,184 | 263 | 263 | 263 |

Après retrait du warm-up, toutes les features candidates de base sont vérifiées sans NULL. `pickup_count=0` reste une observation de demande nulle ; un lag indisponible est NULL.

## Stockage et intégrité

| Mois | Grille (octets) | Features ML (octets) | Différences avec l'ancienne grille d'octobre |
| --- | ---: | ---: | ---: |
| 2026-01 | 256,581 | 2,386,828 | — |
| 2026-04 | 245,821 | 2,279,918 | — |
| 2026-07 | 236,130 | 2,233,125 | — |
| 2026-10 | 248,227 | 2,322,067 | 0 |

Les comptes exacts et empreintes de chaque part Parquet figurent dans `data/processed/step8c_manifest_v1.json`.

## Contrôles anti-fuite

Chaque fenêtre est partitionnée par `(PULocationID, year, month)`. Les lags lisent uniquement des heures antérieures de la même période ; les moyennes utilisent des bornes de fenêtre terminant à `t-1`. Le warm-up de 168 heures est gardé dans la grille et retiré seulement du dataset ML. La grille contient des zéros réels ; un lag absent reste NULL. Octobre n'est pas un test inédit. Aucun revenu, montant, distance ou pickup contemporain ne fait partie des colonnes candidates.

## Variables candidates et disponibilité

Le dictionnaire détaillé est dans `docs/step8C_feature_dictionary.md`. Les encodages cycliques sont des fonctions déterministes du calendrier. Mois et saison sont des candidats exploratoires : un seul mois par saison ne représente pas une saison complète. La sélection et les encodeurs appris devront être ajustés uniquement sur le train en 8D.

## Compatibilité octobre

La nouvelle grille d'octobre a été comparée à la grille historique pour ses 195 672 clés et ses 4 359 650 pickups ; le manifeste contient le nombre de différences cellule par cellule.

## Exécution

`.\.venv\Scripts\python.exe -B scripts\step8c_build_features_multimonth.py`
