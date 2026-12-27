# Protocole ML — quatre saisons 2026

Ce protocole prépare les étapes après 8A. Aucun feature engineering ni entraînement n'est autorisé pendant 8A.

## Périmètre

Les seuls mois retenus sont janvier (hiver), avril (printemps), juillet (été) et octobre (automne) 2026. Ce sont quatre observations saisonnières distinctes, pas une série continue ni une couverture exhaustive de l'année. D'autres fichiers locaux éventuels restent hors périmètre.

Octobre a déjà servi aux résultats historiques AUDIT-01 et à l'évaluation du modèle existant. Ses scores sont une référence connue, jamais un nouveau test inédit.

## Temps et variables causales

Utiliser le contrat `docs/temporal_data_contract.md` pour les heures civiles de New York et les transitions DST. Construire les grilles, lags et moyennes glissantes séparément pour chaque mois. Ne jamais relier les dernières heures d'un mois aux premières heures du mois sélectionné suivant : février, mars, mai, juin, août et septembre manquent au périmètre.

Réinitialiser les fenêtres au début de chaque période. Un lag 168 h exige 168 heures d'historique **dans la même période** ; marquer ou exclure les cellules du warm-up sans historique suffisant. Les moyennes causales ne lisent que les heures antérieures à la cible. Documenter les exclusions, les heures civiles absentes ou répétées et les anomalies de dates hors mois.

## Séparation chronologique avant tout entraînement

Geler d'abord un test **encore non utilisé** dans une période acquise, avant lecture de ses étiquettes ou choix de variables et hyperparamètres. Vérifier et documenter son absence des décisions ML antérieures. Les bornes précises restent à décider après les contrôles 8A/8B ; aucun découpage hérité du précédent plan mai–octobre ne s'applique.

À l'intérieur de chaque période utilisée, respecter l'ordre train → validation → test, avec warm-up propre. Tout prétraitement ajusté, encodage, imputation et modèle est fit sur le train correspondant seulement. Les cibles de validation et de test ne servent jamais à sélectionner des features contemporaines ou à fitter. Pour le scénario *rolling one-step-ahead*, les demandes réellement observées avant `t` peuvent alimenter les lags à `t`, si ce cadre est explicitement conservé pour toutes les méthodes.

Comparer les baselines lag24h et lag168h, Random Forest et GBT sur les mêmes cellules éligibles et avec des métriques stratifiées. Définir les comparaisons saisonnières, leurs bornes et leur budget mémoire avant entraînement. Sous 8 Go de RAM, traiter chaque mois et chaque fit séquentiellement ; projeter les colonnes nécessaires et mesurer les pics mémoire. Les scores d'octobre (MAE globale 4,859 ; Manhattan 14,018 ; demande ≥250 MAE 45,992, biais −20,896) restent historiques et ne justifient pas d'optimiser le nouveau test.
