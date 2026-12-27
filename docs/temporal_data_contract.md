# T01 — Contrat temporel des nouveaux runs

Ce contrat s'applique aux nouveaux runs multi-mois. Les Parquet historiques d'octobre restent intacts. Leurs `pickup_hour` ne doivent pas être interprétés comme instants UTC : AUDIT-01 a observé un écart d'une heure avec `pickup_date` et `hour`.

## Colonnes et sens

- Conserver `tpep_pickup_datetime` TLC original, son type Parquet et son absence éventuelle d'offset. Pour les sources TLC sans offset, le lire comme heure civile `America/New_York`, avec `TimestampNTZType` Spark et `timestamp[us]` PyArrow sans fuseau. Ne jamais lui attribuer automatiquement UTC.
- Construire `pickup_local_date: date`, `pickup_local_hour: integer` dans 0–23 et `civil_hour_id: string` au format `YYYY-MM-DDTHH` à partir des champs civils. La clé de grille est `(PULocationID, civil_hour_id)` ; date et heure restent disponibles séparément. Un identifiant civil représente une heure affichée, pas un instant unique.
- Pour les horodatages techniques (`acquired_at_utc`, début/fin de run, commit), utiliser un instant UTC ISO 8601 avec `Z` ou `+00:00`. Ces champs sont distincts des heures civiles de pickup.
- Fixer `spark.sql.session.timeZone=UTC` au démarrage de chaque session et déclarer explicitement `spark.sql.timestampType=TIMESTAMP_NTZ` pour les nouvelles transformations civiles. Vérifier le schéma à chaque frontière Parquet. Ne dépendre ni du fuseau Windows ni du navigateur.
- MLlib reçoit des champs numériques de calendrier et des lags dérivés de la clé civile ; conserver la clé et la convention dans le manifeste du modèle. Structured Streaming conserve l'heure civile source et utilise UTC pour traitement, checkpoint et commit. FastAPI transporte les heures civiles en chaînes sans suffixe `Z`, accompagnées de `timezone: America/New_York` et de `temporal_semantics: civil_hour`. React affiche ces chaînes sans `Date`/conversion automatique du navigateur. Une heure UTC technique utilise au contraire un offset explicite.

## DST et grille

Le 8 mars 2026 à New York, 02:00–02:59 est inexistant. La cellule civile `2026-03-08T02` doit porter `calendar_status=nonexistent`, `pickup_count=null` et être exclue des métriques ; elle n'est pas une demande nulle. Une heure ordinaire observée sans course porte `calendar_status=valid`, `pickup_count=0`.

Le 1er novembre 2026, 01:00–01:59 se répète. Sans offset, fold ou autre indice dans la source, les deux occurrences ne sont pas distinguables. Agréger les courses sous `2026-11-01T01` avec `calendar_status=repeated_collapsed` et documenter qu'il s'agit de deux heures physiques possibles. Ne pas inventer d'instant UTC ou de répartition par occurrence. Une source future avec offset peut porter une clé d'occurrence supplémentaire, mais son évaluation doit rester séparée de la grille civile fusionnée.

Les lags 24h/168h sont **des lags civils**, obtenus par jointure sur la même heure locale du jour précédent ou de la semaine précédente, et non par soustraction de 24/168 heures UTC ou par `lag(24)` sur une grille qui omet les heures inexistantes. Si la clé cible ou source est `nonexistent`, le lag est absent. Un lag qui passe par une heure `repeated_collapsed` reste interprétable comme total civil fusionné, avec indicateur DST ; il n'est pas comparable à une heure physique unique. Évaluer séparément ou exclure ces cellules dans les comparaisons sensibles à la durée.

## Portée des vérifications

`scripts/test_temporal_contract.py` teste les cas synthétiques et la lecture PyArrow/Spark d'un petit Parquet. Ce test valide la faisabilité des types et des clés ; aucun script historique de nettoyage, grille, ML ou API n'a été migré. Avant 8B, appliquer le contrat dans un nouveau pipeline puis tester les clés et les conservations multi-mois.
