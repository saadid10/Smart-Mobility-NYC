# Étape 8D — Exécuter Spark MLlib dans Google Colab

## Fichiers préparés

- Archive : `smart_mobility_training_bundle.zip`, **7 396 243 octets**, SHA-256 `08fee1002cbfe1b09c91d668ecae77de9586d406d939646f75a0b726bc812aa1`. Elle contient 29 fichiers utiles et `bundle_manifest.json` avec leurs tailles et SHA-256. Les seuls Parquet inclus sont les features 8C. Aucun brut, checkpoint Streaming, backend, frontend, `node_modules` ou `.venv` n'y figure.
- Notebook : `notebooks/08D_MLlib_Multimonth_Training_Colab.ipynb`.
- Les versions locales sont dans `requirements-lock-tested.txt` et le manifeste de l'archive. PySpark local validé : **4.2.1**. La [documentation officielle PySpark 4.2.1](https://spark.apache.org/docs/4.2.1/api/python/getting_started/install.html) demande Java 17 ou plus ; le notebook vérifie Java avant Spark.

## Préparation et contrôles PowerShell

Depuis la racine du projet, dans le terminal normal :

```powershell
.\.venv\Scripts\python.exe -B -m unittest discover -s scripts -p test_step8d_protocol.py -v
Get-Item .\smart_mobility_training_bundle.zip | Select-Object Name,Length
(Get-FileHash .\smart_mobility_training_bundle.zip -Algorithm SHA256).Hash
```

L'archive est déjà créée. Pour la produire de nouveau sous un autre nom, sans écraser la version présente :

```powershell
.\.venv\Scripts\python.exe -B scripts\step8d_prepare_colab_bundle.py --output .\smart_mobility_training_bundle_v2.zip
```

Le script PowerShell `scripts/step8d_prepare_colab_bundle.ps1` est une solution de secours équivalente pour les environnements où Python Microsoft Store ne démarre pas. Il a servi à créer l'archive actuelle. La taille peut varier entre deux créations ZIP, même si le contenu vérifié est identique.

## Ouvrir Colab

1. Ouvrir [Google Colab](https://colab.research.google.com/), puis **File → Upload notebook** et sélectionner `notebooks/08D_MLlib_Multimonth_Training_Colab.ipynb`. Choisir un runtime **CPU**. [Aide officielle Colab](https://research.google.com/colaboratory/faq.html?hl=en).
2. Placer `smart_mobility_training_bundle.zip` dans **MyDrive**, à la racine, puis laisser `USE_DRIVE = True` dans la cellule d'import. Le notebook monte Drive et écrit les checkpoints dans `MyDrive/SmartMobility8D/run_v1/`. Pour un upload manuel, mettre `USE_DRIVE = False` ; télécharger alors le ZIP de résultats avant la fin de session.
3. Exécuter les cellules **dans l'ordre**. Vérifier que l'extraction confirme les empreintes et 599 640 observations. L'installation fixe PySpark 4.2.1. Si Colab demande un redémarrage après installation, redémarrer puis reprendre depuis la première cellule.
4. La cellule d'entraînement exécute les six fits un par un. Après chaque candidat, elle sauvegarde un `PipelineModel` complet, les prédictions de validation Parquet, les métriques et les paramètres dans un checkpoint ZIP. Si la session s'interrompt, relancer les cellules ; les checkpoints valides sont repris.
5. La sélection se fait sur la **même validation du 8–19 juillet**, selon RMSE, puis MAE, puis biais absolu. Les baselines lag24h et lag168h participent à la comparaison. Le test du 20–31 juillet reste fermé jusqu'à 8E. Le notebook doit finir par `8D_VALIDATION_COMPLETE`.

## Découpage et limites

Train court : 8–30 avril 2026, 145 176 observations. Train multi-mois : 8–31 janvier et 8–30 avril, 296 664 observations. Validation commune : 8–19 juillet, 75 744 observations. Test inédit réservé à 8E : 20–31 juillet. Le warm-up de juillet précède la validation. Octobre reste une référence historique déjà évaluée et n'entre pas dans ces splits.

Le découpage respecte l'ordre chronologique et le protocole *rolling one-step-ahead* de 8C. Le test doit rester hors de toute sélection. Avant 8E, confirmer explicitement que sa période n'a pas servi à d'autres décisions antérieures. La catégorie saison « été » et le mois 7 n'apparaissent dans aucun train ; le modèle principal n'utilise donc pas mois/saison comme prédicteurs. Les indexeurs de Borough et service zone sont ajustés **sur le train uniquement** avec gestion des catégories inconnues.

## Rapatriement vers Windows

Le ZIP final `smart_mobility_8d_results_v1.zip` est copié sur Drive ou proposé en téléchargement. Il inclut les checkpoints des six modèles, les métriques, les prédictions de validation, les versions, le manifeste expérimental et le rapport réel 8D. Extraire dans un **nouveau** dossier du projet, par exemple `data/processed/models/step8d_colab_v1/`, après inspection de l'archive. Ne pas remplacer `data/processed/models/demand_best_model/`. Le notebook effectue déjà un rechargement du `PipelineModel` sur une cellule de validation. Un contrôle de rechargement sous Windows avec PySpark 4.2.1 sera requis après rapatriement ; comparer versions et schéma avant toute utilisation.

## État

L'entraînement Colab a été exécuté et les artefacts ont été rapatriés. Voir le [rapport 8D définitif](step8D_ml_training_report.md). Le test final reste réservé à 8E.

Contrôles locaux légers, sans entraînement ni lecture du test :

```powershell
$names = @('april_LR','april_RF','april_GBT','jan_apr_LR','jan_apr_RF','jan_apr_GBT')
$paths = $names | ForEach-Object { "data/processed/step8d_colab_v1/pipelines/$_/validation_predictions.parquet" }
java -Xmx2g --class-path ".venv\Lib\site-packages\pyspark\jars\*" scripts/Step8dVerifyPredictions.java $paths
java -Xmx2g --class-path ".venv\Lib\site-packages\pyspark\jars\*" scripts/Step8dVerifyBaselines.java data/processed/demand_features_2026_seasons_v1.parquet
java -Xmx2g --class-path ".venv\Lib\site-packages\pyspark\jars\*" scripts/Step8dVerifyReload.java data/processed/step8d_colab_v1/pipelines/jan_apr_LR/PipelineModel data/processed/demand_features_2026_seasons_v1.parquet
```
