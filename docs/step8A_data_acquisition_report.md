# Étape 8A — Acquisition Yellow Taxi, quatre saisons 2026

Janvier, avril, juillet et octobre forment un échantillon saisonnier discontinu, sans couverture exhaustive de 2026.

Portail officiel : https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

| Mois | Lignes brutes | Colonnes | Octets | Période réelle des pickups | Hors mois | SHA-256 |
| --- | ---: | ---: | ---: | --- | ---: | --- |
| 2026-01 | 3,724,889 | 20 | 64,165,080 | 2025-12-31T23:57:29 → 2026-02-01T00:45:01 | 7 | `8b3933fe6f0d7b6d8826613c0dd724edc680ff7c49e2bd4c7635c05102728637` |
| 2026-04 | 3,831,240 | 20 | 64,818,115 | 2001-01-01T09:23:58 → 2026-05-01T00:01:28 | 12 | `e03b82d5722a6b21d4fbce011afd8837495202c0b5db77ff0d8d15dd80834ba8` |
| 2026-07 | 3,530,109 | 21 | 61,685,033 | 2008-12-30T23:06:00 → 2026-08-05T20:54:00 | 46 | `3260bb629c2f334055f8a566cbb02c15476b15120c45d7ad0aae46fc4bb06612` |
| 2026-10 | 4,366,094 | 21 | 75,037,842 | 2009-01-01T14:42:52 → 2026-11-06T22:34:43 | 35 | `c6f2b92a084aaea876f54fe191c0b0059fac657ffa9fc7435289ae96e1318368` |
| **Total** | **15,452,332** | — | **265,706,070** (253.40 MiB) | — | — | — |

## Provenance et intégrité

- 2026-01 : https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-01.parquet ; manifeste `data/raw/manifests/tlc_2026-01.json` ; statut validated_at_acquisition ; 4 row groups ; 0 pickups NULL ; colonnes indispensables présentes.
- 2026-04 : https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-04.parquet ; manifeste `data/raw/manifests/tlc_2026-04.json` ; statut validated_at_acquisition ; 4 row groups ; 0 pickups NULL ; colonnes indispensables présentes.
- 2026-07 : https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-07.parquet ; manifeste `data/raw/manifests/tlc_2026-07.json` ; statut validated_at_acquisition ; 4 row groups ; 0 pickups NULL ; colonnes indispensables présentes.
- 2026-10 : URL historique non attestée ; SHA-256 rétrospectif AUDIT-01 ; statut audit_01_retrospective_sha256 ; 5 row groups ; 0 pickups NULL ; colonnes indispensables présentes.

## Différences de schéma

Schémas Arrow et physiques complets dans `docs/step8A_four_seasons_inventory.json`.

| Colonne | Janvier | Avril | Juillet | Octobre |
| --- | --- | --- | --- | --- |
| request_source | ABSENT | ABSENT | large_string | large_string |

## Commandes exécutées

`Get-FileHash data/raw/yellow_taxi/yellow_tripdata_2026-10.parquet -Algorithm SHA256`
`.\.venv\Scripts\python.exe -B scripts\step8a_acquire.py --preflight`
`.\.venv\Scripts\python.exe -B scripts\step8a_acquire.py --run`

## Recommandations 8B

Traiter les mois séparément et réinitialiser les fenêtres. Examiner les pickups hors mois avant nettoyage. Geler un test inédit avant entraînement. Octobre est une référence historique déjà évaluée. Aucun entraînement ou nettoyage en 8A.
