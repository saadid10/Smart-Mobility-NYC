const fs=require('fs'),path=require('path'),crypto=require('crypto');
const ROOT=path.resolve(__dirname,'..'), OUT=path.join(ROOT,'data/processed/step8e_v1');
const REPORT=path.join(ROOT,'docs/step8E_final_evaluation_report.md');
const MODELS=['april_LR','april_RF','april_GBT','jan_apr_LR','jan_apr_RF','jan_apr_GBT'];
const SEL='jan_apr_LR';
const readJson=p=>JSON.parse(fs.readFileSync(p,'utf8').replace(/^\uFEFF/,''));
const sha=p=>crypto.createHash('sha256').update(fs.readFileSync(p)).digest('hex');
const rows=fs.readFileSync(path.join(OUT,'evaluation_results.tsv'),'utf8').trim().split(/\r?\n/);
const header=rows.shift().split('\t');
const entries=rows.map(line=>Object.fromEntries(line.split('\t').map((v,i)=>[header[i],i<2?v:Number(v)])));
if(entries.length!==22)throw Error('Expected 18 model and 4 baseline rows');
const lookup=(name,split)=>{const r=entries.find(x=>x.name===name&&x.split===split);if(!r)throw Error(`Missing ${name} ${split}`);return r};
const old=readJson(path.join(ROOT,'data/processed/step8d_colab_v1/experiment_manifest.json'));
const frozen=readJson(path.join(OUT,'protocol_frozen.json'));
if(frozen.selected_model!==SEL||!frozen.no_refit||!frozen.no_model_reselection_on_test)throw Error('Protocol not frozen');
if(sha(path.join(ROOT,'data/processed/step8c_manifest_v1.json'))!==frozen.source_8c_manifest_sha256)throw Error('8C changed');
for(const name of MODELS){
  const val=lookup(name,'validation'), previous=old.models[name].validation;
  for(const k of ['mae','rmse','r2','bias'])if(Math.abs(val[k]-previous[k])>1e-6)throw Error(`8D validation mismatch ${name} ${k}`);
  for(const split of ['train','validation','test']){
    const r=lookup(name,split), expected=split==='train'?(name.startsWith('april_')?145176:296664):75744;
    if(r.n!==expected||r.clipped_n!==expected)throw Error(`Count mismatch ${name} ${split}`);
    if(!fs.existsSync(path.join(OUT,'predictions',name,split)))throw Error(`Missing Parquet ${name} ${split}`);
  }
}
for(const name of ['lag24','lag168'])for(const split of ['validation','test']){
  const r=lookup(name,split);if(r.n!==75744)throw Error('Baseline count mismatch');
  if(split==='validation')for(const k of ['mae','rmse','r2','bias'])if(Math.abs(r[k]-old.baselines[name][k])>1e-6)throw Error('Baseline 8D mismatch');
}
const segment=n=>{const dir=path.join(OUT,'segments',n);const file=fs.readdirSync(dir).find(x=>/^part-.*\.csv$/.test(x));if(!file)throw Error(`Missing segment ${n}`);const lines=fs.readFileSync(path.join(dir,file),'utf8').trim().split(/\r?\n/);const keys=lines.shift().split(',');return lines.map(line=>Object.fromEntries(line.split(',').map((v,i)=>[keys[i],i===0?v:Number(v)])))};
const segments={};for(const name of ['Borough','zone_id','time_hour','iso_day','day_type','peak_type','demand_band','zero_demand','timeline','residual_histogram','scatter_sample'])segments[name]=segment(name);
for(const name of ['Borough','zone_id','time_hour','iso_day','day_type','peak_type','demand_band','zero_demand']){
  if(segments[name].reduce((a,r)=>a+r.n,0)!==75744)throw Error(`Segment conservation ${name}`);
}
const metrics={version:1,selected_model:SEL,rows:entries,gaps:{}};
for(const name of MODELS){const tr=lookup(name,'train'),v=lookup(name,'validation'),te=lookup(name,'test');metrics.gaps[name]={
  rmse_test_minus_train:te.rmse-tr.rmse,rmse_test_minus_train_pct:100*(te.rmse-tr.rmse)/tr.rmse,
  rmse_test_minus_validation:te.rmse-v.rmse,rmse_test_minus_validation_pct:100*(te.rmse-v.rmse)/v.rmse,
  mae_test_minus_train:te.mae-tr.mae,mae_test_minus_train_pct:100*(te.mae-tr.mae)/tr.mae,
  mae_test_minus_validation:te.mae-v.mae,r2_test_minus_train:te.r2-tr.r2,r2_test_minus_validation:te.r2-v.r2};}
fs.writeFileSync(path.join(OUT,'metrics.json'),JSON.stringify(metrics,null,2)+'\n');
const test=lookup(SEL,'test'), val=lookup(SEL,'validation'),train=lookup(SEL,'train');
const api={version:1,model:SEL,forecast_protocol:'rolling_one_step_ahead',timezone:'America/New_York',
  selected_pipeline:'data/processed/step8d_colab_v1/pipelines/jan_apr_LR/PipelineModel',
  prediction_field:'prediction_clipped',raw_field:'prediction',target:'label',
  test_predictions:'data/processed/step8e_v1/predictions/jan_apr_LR/test',
  metrics:{raw:{mae:test.mae,rmse:test.rmse,r2:test.r2,bias:test.bias},clipped:{mae:test.clipped_mae,rmse:test.clipped_rmse,r2:test.clipped_r2,bias:test.clipped_bias}}};
fs.writeFileSync(path.join(OUT,'api_summary.json'),JSON.stringify(api,null,2)+'\n');
const esc=s=>String(s).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;');
const chartDir=path.join(OUT,'charts');fs.mkdirSync(chartDir,{recursive:true});
function svg(name,title,body,w=900,h=520){const data=`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${w} ${h}" role="img" aria-label="${esc(title)}"><rect width="${w}" height="${h}" fill="#fff"/><text x="28" y="32" font-family="Arial" font-size="21" font-weight="bold">${esc(title)}</text>${body}</svg>`;fs.writeFileSync(path.join(chartDir,name+'.svg'),data)}
const colors=['#2855a6','#ef8354','#43a047','#8e44ad','#cc9a06','#3b7c8a','#6b6b6b','#b25d69'];
function bars(name,title,items,max){const w=900,h=520,left=75,right=25,top=65,bottom=95,plotW=w-left-right,plotH=h-top-bottom,M=max||Math.max(...items.map(x=>x.value))*1.1;
 let body=`<line x1="${left}" y1="${top+plotH}" x2="${w-right}" y2="${top+plotH}" stroke="#333"/><line x1="${left}" y1="${top}" x2="${left}" y2="${top+plotH}" stroke="#333"/>`;
 items.forEach((it,i)=>{const bw=plotW/items.length*.65,x=left+(i+.175)*plotW/items.length,y=top+plotH-it.value/M*plotH;body+=`<rect x="${x}" y="${y}" width="${bw}" height="${top+plotH-y}" fill="${it.color||colors[i%colors.length]}"/><text x="${x+bw/2}" y="${y-7}" text-anchor="middle" font-family="Arial" font-size="12">${it.value.toFixed(2)}</text><text transform="translate(${x+bw/2},${top+plotH+13}) rotate(45)" font-family="Arial" font-size="12">${esc(it.label)}</text>`});svg(name,title,body,w,h)}
bars('modeles_test_rmse','RMSE test par méthode (brut)',[...MODELS,'lag24','lag168'].map((n,i)=>({label:n,value:lookup(n,'test').rmse,color:n===SEL?'#d94f3d':colors[i]})));
bars('train_validation_test','RMSE du modèle sélectionné',[{label:'Train',value:train.rmse},{label:'Validation',value:val.rmse},{label:'Test',value:test.rmse}],15);
bars('erreur_par_heure','MAE test par heure',segments.time_hour.sort((a,b)=>Number(a.time_hour)-Number(b.time_hour)).map(r=>({label:r.time_hour,value:r.mae})),Math.max(...segments.time_hour.map(r=>r.mae))*1.15);
bars('erreur_par_borough','MAE test par Borough',segments.Borough.map(r=>({label:r.Borough,value:r.mae})));
bars('pics_demande','MAE par niveau de demande',segments.demand_band.map(r=>({label:`${r.demand_band} (n=${r.n})`,value:r.mae})));
bars('heures_pointe','MAE heures de pointe',segments.peak_type.map(r=>({label:`${r.peak_type} (n=${r.n})`,value:r.mae})));
function lineChart(name,title,series){const w=900,h=520,left=70,top=60,pw=790,ph=390;const n=Math.max(...series.map(x=>x.values.length));const all=series.flatMap(x=>x.values);const lo=Math.min(0,...all),hi=Math.max(...all)*1.05;let body=`<line x1="${left}" y1="${top+ph}" x2="${left+pw}" y2="${top+ph}" stroke="#333"/><line x1="${left}" y1="${top}" x2="${left}" y2="${top+ph}" stroke="#333"/>`;series.forEach((s,j)=>{const pts=s.values.map((v,i)=>`${left+i/(n-1)*pw},${top+ph-(v-lo)/(hi-lo)*ph}`).join(' ');body+=`<polyline points="${pts}" fill="none" stroke="${colors[j]}" stroke-width="2"/><text x="${left+j*190}" y="${h-20}" fill="${colors[j]}" font-family="Arial" font-size="13">${esc(s.label)}</text>`});svg(name,title,body,w,h)}
const timeline=segments.timeline.sort((a,b)=>a.pickup_hour.localeCompare(b.pickup_hour));
lineChart('evolution_temporelle','Total horaire réel et prédit, test juillet',[
  {label:'Réel',values:timeline.map(x=>x.actual)},{label:'Prédit brut',values:timeline.map(x=>x.predicted_raw)},
  {label:'Prédit corrigé',values:timeline.map(x=>x.predicted_clipped)}]);
const hist=segments.residual_histogram.filter(x=>Number(x.residual_bin)>=-100&&Number(x.residual_bin)<=100).sort((a,b)=>Number(a.residual_bin)-Number(b.residual_bin));
bars('distribution_residus','Résidus test par classes de 5 (−100 à 100)',hist.map(x=>({label:x.residual_bin,value:x.n})),Math.max(...hist.map(x=>x.n))*1.15);
const scatter=segments.scatter_sample,w=900,h=520,left=70,top=60,pw=790,ph=390,max=600;
let dots=`<line x1="${left}" y1="${top+ph}" x2="${left+pw}" y2="${top+ph}" stroke="#333"/><line x1="${left}" y1="${top}" x2="${left}" y2="${top+ph}" stroke="#333"/><line x1="${left}" y1="${top+ph}" x2="${left+pw}" y2="${top}" stroke="#999" stroke-dasharray="4 4"/>`;
for(const r of scatter){const x=left+Math.min(max,Number(r.label))/max*pw,y=top+ph-Math.max(0,Math.min(max,Number(r.prediction_clipped)))/max*ph;dots+=`<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="1.8" fill="#2855a6" opacity=".35"/>`}
svg('reel_versus_prediction','Demande réelle vs prédite corrigée (échantillon déterministe)',dots,w,h);
function walk(dir){return fs.readdirSync(dir,{withFileTypes:true}).flatMap(x=>{const p=path.join(dir,x.name);return x.isDirectory()?walk(p):[p]})}
const files=walk(OUT).filter(p=>!p.endsWith('evaluation_manifest.json')).map(p=>({path:path.relative(ROOT,p).replaceAll('\\','/'),bytes:fs.statSync(p).size,sha256:sha(p)}));
const evalManifest={version:1,protocol_frozen_sha256:sha(path.join(OUT,'protocol_frozen.json')),
  selected_model:SEL,source_8d_zip_sha256:frozen.source_8d_zip_sha256,source_8c_manifest_sha256:frozen.source_8c_manifest_sha256,
  observed_models:MODELS,validation_rows:75744,test_rows:75744,no_refit:true,no_test_reselection:true,
  output_files:files};fs.writeFileSync(path.join(OUT,'evaluation_manifest.json'),JSON.stringify(evalManifest,null,2)+'\n');
const f=n=>Number(n).toFixed(4).replace('.',','),pct=n=>(100*n).toFixed(2).replace('.',',')+' %';
const band=segments.demand_band.find(x=>x.demand_band==='250_plus');
const zero=segments.zero_demand.find(x=>x.zero_demand==='zero');
const manhattan=segments.Borough.find(x=>x.Borough==='Manhattan');
const segmentTable=(key,rows)=>['| Segment | n | MAE | RMSE | Biais | Sous-estimations |','| --- | ---: | ---: | ---: | ---: | ---: |',
  ...rows.map(r=>`| ${r[key]} | ${r.n} | ${f(r.mae)} | ${f(r.rmse)} | ${f(r.bias)} | ${r.under_count} |`)];
const gap=metrics.gaps[SEL];
const modelLines=MODELS.map(n=>{const tr=lookup(n,'train'),v=lookup(n,'validation'),t=lookup(n,'test');return `| ${n} | ${f(tr.rmse)} | ${f(v.rmse)} | ${f(t.rmse)} | ${f(t.mae)} | ${f(t.r2)} | ${f(t.bias)} | ${t.negative_count} |`}).join('\n');
const detailedLines=MODELS.flatMap(n=>['train','validation','test'].map(split=>{const r=lookup(n,split);return `| ${n} | ${split} | ${r.n} | ${f(r.mae)} | ${f(r.rmse)} | ${f(r.r2)} | ${f(r.bias)} | ${r.negative_count} (${pct(r.negative_count/r.n)}) |`;})).join('\n');
const clippedLines=MODELS.map(n=>{const tr=lookup(n,'train'),v=lookup(n,'validation'),t=lookup(n,'test');return `| ${n} | ${f(tr.clipped_rmse)} | ${f(v.clipped_rmse)} | ${f(t.clipped_mae)} | ${f(t.clipped_rmse)} | ${f(t.clipped_r2)} | ${f(t.clipped_bias)} | ${t.negative_count} (${pct(t.negative_count/t.n)}) |`}).join('\n');
const timingLines=MODELS.map(n=>{const tr=lookup(n,'train'),v=lookup(n,'validation'),t=lookup(n,'test');return `| ${n} | ${f(tr.seconds_inference_write)} | ${f(v.seconds_inference_write)} | ${f(t.seconds_inference_write)} |`}).join('\n');
const lines=[
'# Étape 8E — Évaluation finale des modèles figés','',
'**Statut : évaluation terminée sans réentraînement.** Le protocole et la politique de clipping ont été figés avant la lecture du test. Le modèle sélectionné reste `jan_apr_LR`, choisi en 8D sur validation.','',
'## Protocole et intégrité','',
`Le manifeste figé est \`data/processed/step8e_v1/protocol_frozen.json\` (SHA-256 \`${evalManifest.protocol_frozen_sha256}\`). Il enregistre les six empreintes, les variables, les périodes et les deux politiques de prédiction. Le manifeste d’évaluation \`data/processed/step8e_v1/evaluation_manifest.json\` référence les sorties et leurs SHA-256. Les six PipelineModel existants ont été chargés séquentiellement ; aucun \`fit()\` n’a été appelé. Spark 4.2.1, Java 17, \`local[2]\`, driver 2 Go, session UTC et timestamps civils NTZ.`, '',
'Train court : 8–30 avril (145 176 cellules) ; train multi-mois : 8–31 janvier + 8–30 avril (296 664) ; validation : 8–19 juillet (75 744) ; test : 20–31 juillet (75 744). Les deux derniers splits utilisent les mêmes clés pour tous les modèles. Les métriques brutes de validation concordent avec 8D à 1e−6. Les Parquet finaux conservent `prediction` et `prediction_clipped=max(0,prediction)` ; la seconde est réservée à l’usage opérationnel. Les historiques 8C ne franchissent aucun mois manquant et utilisent les seules heures antérieures selon le scénario rolling one-step-ahead. Ce n’est pas une prévision autonome de plusieurs jours.','',
'Le `VectorAssembler` sauvegardé du modèle retenu utilise les deux encodages `borough_ohe`/`service_ohe` et les 15 variables numériques figées (superficie, moyenne cumulative causale, calendrier et lags/moyennes historiques) ; sa liste `inputCols` concorde avec le manifeste. Les six pipelines à cinq étapes ont transformé les features 8C sans erreur de schéma. Chaque sortie a 75 744 clés zone/heure distinctes sur validation et test.','',
'## Résultats bruts Train / Validation / Test','',
'| Modèle | RMSE Train | RMSE Validation | RMSE Test | MAE Test | R² Test | Biais Test | Prédictions négatives Test |',
'| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |',modelLines,'',
'Les métriques brutes complètes sont :','',
'| Modèle | Split | n | MAE | RMSE | R² | Biais | Négatives brutes |','| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |',detailedLines,'',
'## Métriques avec prédictions corrigées à zéro','',
'| Modèle | RMSE Train corrigé | RMSE Validation corrigé | MAE Test corrigée | RMSE Test corrigé | R² Test corrigé | Biais Test corrigé | Négatives brutes Test |',
'| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |',clippedLines,'',
'| Baseline | MAE Test | RMSE Test | R² Test | Biais Test |', '| --- | ---: | ---: | ---: | ---: |',
...['lag24','lag168'].map(n=>{const r=lookup(n,'test');return `| ${n} | ${f(r.mae)} | ${f(r.rmse)} | ${f(r.r2)} | ${f(r.bias)} |`}), '',
'Le test est présenté pour caractériser la généralisation du choix figé. `april_LR` obtient un RMSE test légèrement inférieur à celui de `jan_apr_LR` (10,0131 contre 10,0957) ; **le choix n’est pas révisé**, car il a été gelé sur validation. Le modèle figé réduit le RMSE test de 1,8559 (15,53 %) face à lag168 et de 9,4974 (48,47 %) face à lag24. Les résultats historiques d’octobre concernent une autre période et ne sont pas comparés comme un même test.','',
'## Modèle retenu : prédictions brutes et corrigées','',
`Sur le test, **${test.n}** observations : brut MAE **${f(test.mae)}**, RMSE **${f(test.rmse)}**, R² **${f(test.r2)}**, biais **${f(test.bias)}** ; corrigé MAE **${f(test.clipped_mae)}**, RMSE **${f(test.clipped_rmse)}**, R² **${f(test.clipped_r2)}**, biais **${f(test.clipped_bias)}**. **${test.negative_count}** prédictions brutes sont négatives (${pct(test.negative_count/test.n)}). Le clipping améliore ici le RMSE de ${f(test.rmse-test.clipped_rmse)} et la MAE de ${f(test.mae-test.clipped_mae)}. Les deux séries restent exportées.`, '',
'## Généralisation et diagnostic','',
`Pour \`jan_apr_LR\`, RMSE Train ${f(train.rmse)}, Validation ${f(val.rmse)}, Test ${f(test.rmse)}. L’écart Test − Train est ${f(gap.rmse_test_minus_train)} (${f(gap.rmse_test_minus_train_pct)} %) ; Test − Validation ${f(gap.rmse_test_minus_validation)} (${f(gap.rmse_test_minus_validation_pct)} %). En MAE, Test − Train ${f(gap.mae_test_minus_train)} (${f(gap.mae_test_minus_train_pct)} %) ; Test − Validation ${f(gap.mae_test_minus_validation)}. Le R² Test − Train vaut ${f(gap.r2_test_minus_train)}. Les écarts de tous les modèles sont dans \`metrics.json\`.`, '',
'Le test de juillet est meilleur que le train sur ce périmètre pour le modèle choisi ; cela ne prouve pas une absence universelle d’overfitting. Des différences de distribution entre janvier/avril et juillet, la proportion de zéros, la variance de la demande et les pointes peuvent modifier RMSE et R². Des scores Train faibles et Test faibles peuvent aussi traduire un underfitting ; un écart positif élevé Test − Train serait compatible avec overfitting ou changement temporel. Le diagnostic exige les résidus et les segments, pas R² seul.','',
'## Résidus du modèle sélectionné sur le test','',
`Les tableaux complets dans \`data/processed/step8e_v1/segments/\` incluent systématiquement \`n\`, MAE, RMSE, biais, sous-estimations et prédictions négatives par Borough, zone TLC, heure, jour ISO, semaine/week-end, heures de pointe, zéro et niveau de demande. **Manhattan** : n=${manhattan.n}, MAE ${f(manhattan.mae)}, biais ${f(manhattan.bias)}. **Demande nulle** : n=${zero.n}, MAE ${f(zero.mae)}. **Demande ≥250** : n=${band.n}, MAE ${f(band.mae)}, biais ${f(band.bias)} ; ${band.under_count} sous-estimations. Le biais global positif (${f(test.bias)}) masque donc une sous-estimation des fortes demandes.`, '',
'### Borough','',...segmentTable('Borough',segments.Borough),'',
'### Jours ouvrables, week-ends et heures de pointe','',...segmentTable('day_type',segments.day_type),'',
...segmentTable('peak_type',segments.peak_type),'',
'### Niveaux de demande','',...segmentTable('demand_band',segments.demand_band),'',
'### Jour de semaine ISO','',...segmentTable('iso_day',segments.iso_day.sort((a,b)=>Number(a.iso_day)-Number(b.iso_day))),'',
'### Zones TLC et heures avec les MAE les plus élevées','',
...segmentTable('zone_id',segments.zone_id.sort((a,b)=>b.mae-a.mae).slice(0,5)),'',
...segmentTable('time_hour',segments.time_hour.sort((a,b)=>b.mae-a.mae).slice(0,5)),'',
'Les heures de pointe sont fixées ici à 07–09 et 16–19 heures civiles. Les graphiques SVG dans \`data/processed/step8e_v1/charts/\` montrent Train/Validation/Test, modèles sur test, réel/prédit (échantillon déterministe), résidus, erreur par heure et Borough, évolution temporelle, pointes et niveaux de demande. Le graphique des résidus limite son axe aux classes −100 à 100 ; les tableaux conservent toutes les classes.','',
'### Figures','',
'![RMSE Train Validation Test](../data/processed/step8e_v1/charts/train_validation_test.svg)','',
'![RMSE des modèles sur le test](../data/processed/step8e_v1/charts/modeles_test_rmse.svg)','',
'![Réel versus prédit](../data/processed/step8e_v1/charts/reel_versus_prediction.svg)','',
'![Distribution des résidus](../data/processed/step8e_v1/charts/distribution_residus.svg)','',
'![Erreur par heure](../data/processed/step8e_v1/charts/erreur_par_heure.svg)','',
'![Erreur par Borough](../data/processed/step8e_v1/charts/erreur_par_borough.svg)','',
'![Évolution temporelle](../data/processed/step8e_v1/charts/evolution_temporelle.svg)','',
'![Pics de demande](../data/processed/step8e_v1/charts/pics_demande.svg)','',
'## Temps, stockage et limites','',
'| Modèle | Train : inférence + écriture (s) | Validation (s) | Test (s) |',
'| --- | ---: | ---: | ---: |',timingLines,'',
'Le champ `seconds_inference_write` du tableau de résultats mesure le calcul Spark déclenché par l’écriture Parquet, y compris matérialisation et I/O ; il ne représente pas un temps CPU d’inférence pur. Les métriques sont recalculées depuis les Parquet publiés. Les fichiers `predictions/<modèle>/<split>/` contiennent les deux colonnes de prédiction et les clés temporelles. `api_summary.json` indique le pipeline et le champ non négatif à consommer lors de l’étape 9 ; aucune API ni interface n’a été modifiée.','',
'Quatre mois non consécutifs ne couvrent pas l’année. Les moyennes et lags sont réinitialisés par mois ; octobre a été évalué historiquement sur une autre période. Les scores du test ne doivent pas être extrapolés sans réserve à toutes les saisons ou à une prévision autonome de plusieurs jours.','',
'## Commandes exécutées','',
'Le protocole a été figé par `powershell -NoProfile -ExecutionPolicy Bypass -File scripts/step8e_freeze_protocol.ps1` avant l’évaluation. Les commandes de calcul réellement exécutées, depuis la racine du projet, sont :','',
'```powershell',
'java -Xmx2g --class-path ".venv\\Lib\\site-packages\\pyspark\\jars\\*" scripts/Step8eEvaluate.java data/processed/demand_features_2026_seasons_v1.parquet data/processed/step8d_colab_v1/pipelines data/processed/step8e_v1',
'java -Xmx2g --class-path ".venv\\Lib\\site-packages\\pyspark\\jars\\*" scripts/Step8eSegments.java data/processed/step8e_v1/predictions/jan_apr_LR/test data/processed/step8e_v1/segments',
'node scripts/step8e_finalize.js','```','',
'Le script PySpark équivalent est `scripts/step8e_evaluate_models.py`. Pour ses tests ciblés depuis un terminal Python normal :','',
'```powershell',' .\\.venv\\Scripts\\python.exe -B -m unittest discover -s scripts -p test_step8e_evaluate_models.py -v'.trim(),'```','',
'Ces calculs sont déjà terminés dans ce dossier versionné ; les scripts de production refusent d’écraser les sorties existantes. Aucun modèle n’a été réentraîné.',''];
fs.writeFileSync(REPORT,lines.join('\n'));
const readme=path.join(ROOT,'README.md'),marker='## Étape 8E — évaluation finale saisonnière';let content=fs.readFileSync(readme,'utf8');if(!content.includes(marker)){
  content+=`\n${marker}\n\nLe modèle figé \`jan_apr_LR\` a été évalué sans réentraînement sur le test inédit du 20–31 juillet 2026 (75 744 cellules) : RMSE brut ${f(test.rmse)}, MAE ${f(test.mae)}, R² ${f(test.r2)}. La variante non négative est conservée séparément pour l’usage opérationnel. Voir le [rapport 8E](docs/step8E_final_evaluation_report.md). Le protocole reste rolling one-step-ahead.\n`;
  fs.writeFileSync(readme,content);
}
console.log(`8E_COMPLETE selected=${SEL} test_rmse=${test.rmse.toFixed(4)} negatives=${test.negative_count}`);
