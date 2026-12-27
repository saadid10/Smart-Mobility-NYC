const fs = require('fs');
const path = require('path');
const cells = [];
const md = s => cells.push({cell_type:'markdown',metadata:{},source:s.split('\n').map((x,i,a)=>x+(i<a.length-1?'\n':''))});
const code = s => cells.push({cell_type:'code',execution_count:null,metadata:{},outputs:[],source:s.split('\n').map((x,i,a)=>x+(i<a.length-1?'\n':''))});

md(`# 8D — Entraînement Spark MLlib sur Google Colab

Exécuter les cellules dans l'ordre, sur un runtime **CPU**. Ce notebook n'évalue **jamais** le test final. Le protocole est *rolling one-step-ahead* : les lags de l'heure cible utilisent seulement la demande observée jusqu'à l'heure précédente. Les fenêtres ont été réinitialisées par mois en 8C.

**Découpage gelé avant entraînement** : train court = avril 2026 ; train multi-mois = janvier + avril 2026 ; validation commune = du 8 juillet 00h au 19 juillet 23h ; test inédit réservé à 8E = du 20 juillet 00h au 31 juillet 23h. Les 1–7 juillet ont servi au warm-up causal 8C. Octobre est une référence historique déjà utilisée, hors sélection et hors nouveau test. Avant 8E, confirmer que le 20–31 juillet n'a pas influencé des choix antérieurs. Une période plus ancienne peut servir au train, mais les deux trains s'arrêtent en avril ; la validation est identique.

**Sélection annoncée** : RMSE validation minimale sur les mêmes cellules, puis MAE, puis biais absolu en cas d'égalité. Les baselines sont candidates. Aucun score de test n'est lu ici.`);
code(`import os, sys, platform, subprocess, shutil
def available_ram_bytes():
    with open('/proc/meminfo') as f:
        return int(next(line.split()[1] for line in f if line.startswith('MemAvailable:'))) * 1024
print('Python', sys.version)
print('CPU', os.cpu_count(), 'RAM disponible GiB', round(available_ram_bytes()/1024**3, 2))
print(subprocess.run(['java','-version'], capture_output=True, text=True).stderr)
assert available_ram_bytes() >= 4*1024**3, 'RAM libre insuffisante pour Spark local'`);
md(`## Installation reproductible

Le projet local utilise PySpark 4.2.1. Apache Spark indique Java 17 ou plus pour cette version. Redémarrer le runtime si Colab le demande après l'installation, puis reprendre depuis la première cellule.`);
code(`%pip -q install pyspark==4.2.1`);
code(`import pyspark
print('PySpark', pyspark.__version__)
assert pyspark.__version__ == '4.2.1'
java_out = subprocess.run(['java','-version'], capture_output=True, text=True).stderr
import re
major = int(re.search(r'version "(\\d+)', java_out).group(1))
assert major >= 17, 'Java 17+ requis'`);
md(`## Import de l'archive

Placer smart_mobility_training_bundle.zip dans MyDrive, ou choisir l'upload manuel. Pour reprendre après une interruption, garder les résultats sur Drive.`);
code(`USE_DRIVE = True  # False : upload manuel, résultats locaux à télécharger avant fermeture
from pathlib import Path
if USE_DRIVE:
    from google.colab import drive
    drive.mount('/content/drive')
    BUNDLE = Path('/content/drive/MyDrive/smart_mobility_training_bundle.zip')
    RESULTS = Path('/content/drive/MyDrive/SmartMobility8D/run_v1')
else:
    from google.colab import files
    uploaded = files.upload()
    assert 'smart_mobility_training_bundle.zip' in uploaded
    BUNDLE = Path('/content/smart_mobility_training_bundle.zip')
    RESULTS = Path('/content/SmartMobility8D/run_v1')
assert BUNDLE.is_file(), BUNDLE
RESULTS.mkdir(parents=True, exist_ok=True)
print('Archive', BUNDLE, BUNDLE.stat().st_size, 'octets')`);
md(`## Extraction sûre, empreintes et volumes

L'archive contient seulement les features 8C et la documentation de provenance. Toutes les empreintes sont vérifiées avant lecture Spark.`);
code(`import zipfile, json, hashlib
WORK = Path('/content/smart_mobility_8d')
WORK.mkdir(exist_ok=True)
with zipfile.ZipFile(BUNDLE) as z:
    names = z.namelist()
    assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in names)
    assert z.testzip() is None
    z.extractall(WORK)
bundle_manifest = json.loads((WORK/'bundle_manifest.json').read_text(encoding='utf-8'))
assert set(names) == {e['path'] for e in bundle_manifest['files']} | {'bundle_manifest.json'}
def sha256(path):
    h = hashlib.sha256()
    with open(path,'rb') as f:
        for block in iter(lambda:f.read(1024*1024), b''): h.update(block)
    return h.hexdigest()
for entry in bundle_manifest['files']:
    p = WORK/entry['path']
    assert p.stat().st_size == entry['bytes'] and sha256(p) == entry['sha256'], p
manifest_8c = json.loads((WORK/'data/processed/step8c_manifest_v1.json').read_text(encoding='utf-8'))
assert sum(v['ml_output']['rows'] for v in manifest_8c['months'].values()) == 599640
DATA = WORK/'data/processed/demand_features_2026_seasons_v1.parquet'
print('Empreintes OK ; 599640 lignes dans le manifeste 8C')`);
md(`## Session Spark Linux

Le driver est borné selon la RAM disponible. Une seule session et un modèle à la fois ; les résultats sont écrits localement puis copiés sur Drive.`);
code(`from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import TimestampNTZType
free_gib = available_ram_bytes()/1024**3
driver_gib = max(2, min(6, int(free_gib*0.45)))
cores = min(2, os.cpu_count() or 2)
spark = (SparkSession.builder.appName('SmartMobility8D_Colab')
         .master(f'local[{cores}]').config('spark.driver.memory',f'{driver_gib}g')
         .config('spark.sql.shuffle.partitions','4')
         .config('spark.sql.session.timeZone','UTC')
         .config('spark.sql.timestampType','TIMESTAMP_NTZ')
         .config('spark.ui.enabled','false').getOrCreate())
spark.sparkContext.setLogLevel('WARN')
print('Spark',spark.version,'driver',driver_gib,'GiB')
assert spark.version == '4.2.1'`);
md(`## Chargement, schéma et découpage

Le filtre exclut octobre et le test de juillet. Le notebook ne compte pas et n'évalue pas le test. Toutes les lignes de validation sont communes aux modèles et aux baselines.`);
code(`from datetime import datetime
import importlib.util
spec = importlib.util.spec_from_file_location('protocol', WORK/'scripts/step8d_protocol.py')
protocol = importlib.util.module_from_spec(spec); spec.loader.exec_module(protocol)
df = spark.read.parquet(str(DATA))
assert isinstance(df.schema['pickup_hour'].dataType, TimestampNTZType)
assert not (protocol.FORBIDDEN_FEATURE_COLUMNS & set(protocol.BASE_NUMERIC+protocol.CATEGORICAL))
train_multi = df.where((F.col('year')==2026) & F.col('month').isin(1,4))
train_short = df.where((F.col('year')==2026) & (F.col('month')==4))
val = df.where((F.col('year')==2026) & (F.col('month')==7) &
               (F.col('pickup_hour')>=F.lit(protocol.VALIDATION_START)) &
               (F.col('pickup_hour')<F.lit(protocol.TEST_START)))
N = {'april':train_short.count(),'jan_apr':train_multi.count(),'validation':val.count()}
assert N == {'april':145176,'jan_apr':296664,'validation':75744}, N
assert train_multi.where(F.col('pickup_hour')>=F.lit(protocol.VALIDATION_START)).count()==0
assert val.where(F.col('pickup_hour')>=F.lit(protocol.TEST_START)).count()==0
assert val.select('PULocationID','civil_hour_id').distinct().count()==N['validation']
print('Comptes train/validation',N,'; test scellé pour 8E')`);
md(`## Métriques et baselines

MAE, RMSE, R² et biais moyen sont calculés sur les mêmes 75 744 cellules de juillet. Le biais est prédiction moins réel.`);
code(`import math, time
from pyspark.ml.evaluation import RegressionEvaluator
def metrics(pred):
    p = pred.select(F.col('label').cast('double').alias('y'), F.col('prediction').cast('double').alias('p'))
    r = p.agg(F.count('*').alias('n'),F.avg(F.abs(F.col('p')-F.col('y'))).alias('mae'),
              F.sqrt(F.avg(F.pow(F.col('p')-F.col('y'),2))).alias('rmse'),
              F.avg(F.col('p')-F.col('y')).alias('bias')).first()
    r2 = RegressionEvaluator(labelCol='y',predictionCol='p',metricName='r2').evaluate(p)
    return {'n':int(r['n']),'mae':float(r['mae']),'rmse':float(r['rmse']),
            'r2':float(r2),'bias':float(r['bias'])}
baseline = {}
for name,col in [('lag24','lag_24h'),('lag168','lag_168h')]:
    baseline[name] = metrics(val.withColumn('prediction',F.col(col)))
    assert baseline[name]['n']==N['validation']
print(baseline)
(RESULTS/'baselines_validation.json').write_text(json.dumps(baseline,indent=2),encoding='utf-8')`);
md(`## Modèles MLlib et reprise

Six ajustements séquentiels : LR, RF et GBT sur avril seul, puis sur janvier+avril. La configuration RF 30 arbres/profondeur 8 et GBT 30 itérations/profondeur 5 reprend les points de départ historiques. Aucun GridSearch. Chaque PipelineModel complet, ses prédictions de validation et ses métriques sont enregistrés immédiatement dans un ZIP de checkpoint. Les StringIndexer et OneHotEncoder sont **fit uniquement sur le train correspondant**, avec gestion des catégories inconnues. Mois et saison restent hors du modèle principal : juillet contient des catégories absentes des deux trains et un mois par saison ne démontre pas une saisonnalité générale.`);
code(`from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor, GBTRegressor
import zipfile

def estimator(kind):
    if kind=='LR': return LinearRegression(featuresCol='features',labelCol='label',regParam=0.1,elasticNetParam=0.0,maxIter=50)
    if kind=='RF': return RandomForestRegressor(featuresCol='features',labelCol='label',numTrees=30,maxDepth=8,subsamplingRate=0.8,seed=42)
    return GBTRegressor(featuresCol='features',labelCol='label',maxIter=30,maxDepth=5,stepSize=0.10,subsamplingRate=0.8,seed=42)

def pipeline(kind):
    numeric = list(protocol.BASE_NUMERIC)
    protocol.assert_allowed_features(numeric+list(protocol.CATEGORICAL))
    return Pipeline(stages=[
        StringIndexer(inputCol='Borough',outputCol='borough_idx',handleInvalid='keep'),
        StringIndexer(inputCol='service_zone',outputCol='service_idx',handleInvalid='keep'),
        OneHotEncoder(inputCols=['borough_idx','service_idx'],outputCols=['borough_ohe','service_ohe'],handleInvalid='keep'),
        VectorAssembler(inputCols=['borough_ohe','service_ohe']+numeric,outputCol='features',handleInvalid='error'),
        estimator(kind)])

CKPT = RESULTS/'checkpoints'; CKPT.mkdir(exist_ok=True)
run_metrics = {}
for scope,train in [('april',train_short),('jan_apr',train_multi)]:
    for kind in ('LR','RF','GBT'):
        name=f'{scope}_{kind}'
        checkpoint=CKPT/f'{name}.zip'; metric_file=CKPT/f'{name}.json'
        if checkpoint.exists() and not metric_file.exists():
            with zipfile.ZipFile(checkpoint) as z:
                assert z.testzip() is None
                recovered=json.loads(z.read('record.json'))
            metric_file.write_text(json.dumps(recovered,indent=2),encoding='utf-8')
        if checkpoint.exists() and metric_file.exists():
            with zipfile.ZipFile(checkpoint) as z: assert z.testzip() is None
            run_metrics[name]=json.loads(metric_file.read_text(encoding='utf-8'))
            print('REPRISE',name); continue
        local=Path('/content/step8d_work')/name
        if local.exists(): shutil.rmtree(local)
        local.mkdir(parents=True)
        started=time.monotonic()
        model=pipeline(kind).fit(train)  # préprocesseurs et estimateur: train seulement
        model.write().save(str(local/'PipelineModel'))
        predicted=model.transform(val).select('PULocationID','civil_hour_id','pickup_hour','label','prediction')
        score=metrics(predicted); assert score['n']==N['validation']
        predicted.write.mode('errorifexists').parquet(str(local/'validation_predictions.parquet'))
        importance=None
        if hasattr(model.stages[-1],'featureImportances'):
            importance=model.stages[-1].featureImportances.toArray().tolist()
        record={'name':name,'scope':scope,'model':kind,'train_rows':N[scope],
                'validation':score,'fit_seconds':round(time.monotonic()-started,2),
                'parameters':{k.name:str(v) for k,v in model.stages[-1].extractParamMap().items()},
                'feature_importance':importance}
        (local/'record.json').write_text(json.dumps(record,indent=2),encoding='utf-8')
        temporary=checkpoint.with_suffix('.zip.part')
        if temporary.exists(): temporary.unlink()
        with zipfile.ZipFile(temporary,'w',zipfile.ZIP_DEFLATED,compresslevel=6) as z:
            for file in local.rglob('*'):
                if file.is_file(): z.write(file,file.relative_to(local))
        temporary.replace(checkpoint)
        metric_file.write_text(json.dumps(record,indent=2),encoding='utf-8')
        run_metrics[name]=record
        del model, predicted
        spark.catalog.clearCache(); shutil.rmtree(local)
        print('VALIDÉ',name,score,'secondes',record['fit_seconds'])`);
md(`## Sélection sur validation uniquement

Le classement inclut les deux baselines. RMSE est prioritaire, puis MAE, puis biais absolu. Cette cellule ne lit jamais le test.`);
code(`candidates=[{'name':k,'validation':v,'fit_seconds':0} for k,v in baseline.items()]
candidates += [v for v in run_metrics.values()]
assert len(candidates)==8
for item in candidates: assert item['validation']['n']==N['validation']
winner=min(candidates,key=lambda r:(r['validation']['rmse'],r['validation']['mae'],abs(r['validation']['bias'])))
print('Sélection validation:',winner['name'],winner['validation'])
selection={'criterion':'RMSE puis MAE puis biais absolu, validation seulement',
           'winner':winner['name'],'validation_rows':N['validation'],
           'test_reserved':'2026-07-20T00:00 à 2026-07-31T23:00, évaluation 8E uniquement'}
(RESULTS/'selection_validation.json').write_text(json.dumps(selection,indent=2),encoding='utf-8')`);
md(`## Rechargement et manifeste expérimental

Test de compatibilité du PipelineModel sur une cellule de validation uniquement. Les modèles sont enregistrés dans des dossiers nouveaux et versionnés lors du retour Windows.`);
code(`from pyspark.ml import PipelineModel
trained=next(name for name in run_metrics)
with zipfile.ZipFile(CKPT/f'{trained}.zip') as z: z.extractall('/content/step8d_reload')
reloaded=PipelineModel.load('/content/step8d_reload/PipelineModel')
probe=reloaded.transform(val.limit(1)).select('prediction').first()[0]
assert math.isfinite(probe)
print('Rechargement OK',trained,probe)
experiment={'stage':'8D_validation_only','source_bundle_sha256':sha256(BUNDLE),
            'source_8c_manifest_sha256':sha256(WORK/'data/processed/step8c_manifest_v1.json'),
            'python':platform.python_version(),'java':java_out.strip(),'spark':spark.version,
            'splits':{'train_short':'2026-04-08 à 2026-04-30','train_multi':'2026-01-08 à 2026-01-31 + 2026-04-08 à 2026-04-30',
                      'validation':'2026-07-08 à 2026-07-19','test_reserved_8e':'2026-07-20 à 2026-07-31'},
            'rows':N,'baselines':baseline,'models':run_metrics,'selection':selection,
            'no_test_evaluation':True}
(RESULTS/'experiment_manifest.json').write_text(json.dumps(experiment,indent=2),encoding='utf-8')
print('Manifeste écrit dans',RESULTS)`);
md(`## Rapport 8D réel et export

Ce rapport utilise uniquement les mesures de validation. Télécharger le ZIP ou le laisser sur Drive. Copier ensuite les modèles dans un **nouveau** dossier du projet Windows, par exemple data/processed/models/step8d_colab_v1/, sans écraser le modèle historique.`);
code(`lines=['# Étape 8D — Validation Colab (résultats réels)','',
       'Test du 20–31 juillet réservé à 8E ; aucune évaluation finale ici.','',
       '| Candidat | Train | MAE | RMSE | R² | Biais | Temps fit (s) |',
       '| --- | --- | ---: | ---: | ---: | ---: | ---: |']
for r in sorted(candidates,key=lambda x:x['validation']['rmse']):
    s=r['validation']; lines.append(f"| {r['name']} | {r.get('scope','baseline')} | {s['mae']:.4f} | {s['rmse']:.4f} | {s['r2']:.4f} | {s['bias']:.4f} | {r['fit_seconds']:.1f} |")
lines += ['',f"Sélection sur validation : **{winner['name']}** selon RMSE, puis MAE, puis biais absolu.",'',
          'Les checkpoints ZIP contiennent le PipelineModel complet, les prédictions de validation Parquet, les paramètres et les importances disponibles.','']
(RESULTS/'step8D_colab_validation_report.md').write_text('\\n'.join(lines),encoding='utf-8')
EXPORT=Path('/content/smart_mobility_8d_results_v1.zip')
if EXPORT.exists(): EXPORT.unlink()
with zipfile.ZipFile(EXPORT,'w',zipfile.ZIP_DEFLATED,compresslevel=6,allowZip64=True) as z:
    for file in RESULTS.rglob('*'):
        if file.is_file(): z.write(file,file.relative_to(RESULTS))
print('EXPORT',EXPORT,EXPORT.stat().st_size,'octets; SHA-256',sha256(EXPORT))
if USE_DRIVE:
    shutil.copy2(EXPORT, RESULTS.parent/EXPORT.name)
    print('Copie Drive:',RESULTS.parent/EXPORT.name)
else:
    from google.colab import files
    files.download(str(EXPORT))
print('8D_VALIDATION_COMPLETE — arrêter ici ; test final réservé à 8E')`);
const notebook={cells,metadata:{kernelspec:{display_name:'Python 3',language:'python',name:'python3'},language_info:{name:'python'},colab:{name:'08D_MLlib_Multimonth_Training_Colab.ipynb'}},nbformat:4,nbformat_minor:5};
fs.mkdirSync('notebooks',{recursive:true});
fs.writeFileSync(path.join('notebooks','08D_MLlib_Multimonth_Training_Colab.ipynb'),JSON.stringify(notebook,null,1)+'\n');
