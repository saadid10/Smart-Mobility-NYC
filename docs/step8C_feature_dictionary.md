# Dictionnaire des variables — étape 8C

La cible est `pickup_count` : nombre de pickups géographiques de la zone pendant l'heure civile cible. `label` est sa copie numérique pour la future API MLlib. Ces deux champs sont **interdits comme entrées du modèle**. Le jeu de features ML n'inclut aucune métrique de trajet, de revenu, de montant ou de distance de l'heure cible.

| Variable | Sens | Disponible avant l'heure cible ? | Groupe |
| --- | --- | --- | --- |
| `PULocationID`, `PULocationID_str` | Identifiant de zone TLC, numérique ou chaîne | Oui, statique | Géographie |
| `Borough`, `service_zone` | Référentiel TLC | Oui, statique ; encodage à ajuster sur train en 8D | Géographie |
| `area_km2` | Superficie du polygone de zone | Oui, statique | Géographie |
| `pickup_hour`, `pickup_date`, `civil_hour_id` | Heure et date civiles New York, sans offset ; identifiant `YYYY-MM-DDTHH` | Oui, calendrier | Clés, pas des entrées brutes du modèle |
| `year`, `month`, `season` | Année, mois et saison du créneau | Oui, calendrier ; `month` et `season` candidats additionnels | Calendrier |
| `hour`, `day_of_week`, `is_weekend` | Heure 0–23, jour ISO 1–7, week-end | Oui, calendrier | Calendrier |
| `hour_num`, `dow_num`, `is_weekend_num` | Versions numériques des variables calendaires | Oui | Baseline comparable à l'étape 5 |
| `hour_sin`, `hour_cos` | Encodage cyclique de l'heure, période 24 | Oui, formule fixe | Baseline comparable |
| `dow_sin`, `dow_cos` | Encodage cyclique du jour ISO, période 7 | Oui, formule fixe | Baseline comparable |
| `lag_1h`, `lag_2h`, `lag_24h`, `lag_168h` | Demande observée à l'heure civile antérieure de 1, 2, 24 ou 168 heures dans le même mois | Oui dans le scénario rolling one-step-ahead si cette observation est déjà disponible ; NULL pendant warm-up | Historique causal |
| `rolling_mean_3h`, `rolling_mean_24h` | Moyenne des 3 ou 24 valeurs précédentes, jamais celle de l'heure cible | Oui sous la même hypothèse rolling ; NULL au premier créneau | Historique causal |
| `zone_cum_mean` | Moyenne de toutes les heures précédentes de la zone dans le mois | Oui sous la même hypothèse rolling ; NULL au premier créneau | Historique causal |
| `pickup_count`, `label` | Demande de l'heure cible | **Non**, cible seulement | Cible |

`month` et `season` sont produits pour une comparaison ultérieure avec la version de features de l'étape 5. Ils ne sont pas automatiquement inclus dans le modèle : un seul mois est observé pour chaque saison et ne caractérise pas une saison entière. Les quatre mois sont discontinus. Les fenêtres se réinitialisent par `(PULocationID, year, month)` et ne lisent jamais les mois manquants.

Les transformations ci-dessus sont déterministes et ne comportent ni `StringIndexer`, ni imputation, ni normalisation, ni apprentissage sur validation ou test. Ces ajustements relèvent de 8D après gel d'une période de test inédite ; octobre est une référence déjà évaluée.
