#!/usr/bin/env python3
"""Record local metadata evidence without downloading or modifying sample data."""
import argparse, ast, hashlib, json, tarfile
from pathlib import Path

p=argparse.ArgumentParser(description=__doc__)
p.add_argument('--root',type=Path,required=True)
p.add_argument('--sample',type=Path,required=True,help='Prepared sample directory containing batches/')
p.add_argument('--out',type=Path,required=True)
a=p.parse_args();root=a.root.resolve();sample=a.sample.resolve()
def digest(file):
 h=hashlib.sha256()
 with file.open('rb') as f:
  for block in iter(lambda:f.read(1024*1024),b''):h.update(block)
 return h.hexdigest()
def evidence(relative):
 file=root/relative
 if not file.exists():return {'file':relative,'present':False},None
 return {'file':relative,'present':True,'sha256':digest(file),'bytes':file.stat().st_size},json.loads(file.read_text())
items=[]
def read(relative):
 meta,data=evidence(relative);items.append(meta);return data or {}
recipe=read('experiences/data/world/anglet-1km/recipe.json')
raw=read('experiences/data/world/anglet-1km/manifest.json')
lidar=read('experiences/public/world/anglet-1km/points-ign/source-manifest-4098c2dc10422c39.json')
photo=read('experiences/public/world/anglet-1km/points-imagery/manifest.json')
footprints=read('experiences/data/world/anglet-1km/context/footprints-source.json')
prepared=read('_run/.data/prep/work/weather/weather.json')
current_weather=read('experiences/public/data/indexus/arome/manifest.json')
legacy_path='_run/.data/launch/weather-ortho.ndjson';file=root/legacy_path;legacy=None
if file.exists():
 items.append({'file':legacy_path,'present':True,'sha256':digest(file),'bytes':file.stat().st_size})
 with file.open() as source:
  for line in source:
   record=json.loads(line);payload=record.get('Payload')
   if isinstance(payload,dict) and payload.get('schema')=='indexus-weather-tiles-v1':legacy=payload;break
if not legacy:raise SystemExit('Archived weather manifest not found')
source_scripts=[]
for name in ['index-arome.py','arome_atmosphere.py']:
 relative='experiences/scripts/research/arome/'+name;file=root/relative
 constants={}
 for node in ast.parse(file.read_text()).body:
  if isinstance(node,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='SOURCE' for t in node.targets):constants['SOURCE']=ast.literal_eval(node.value)
 source_scripts.append({'file':relative,'sha256':digest(file),**constants})
counts={}
for manifest in sorted((sample/'batches').glob('*/manifest.json')):
 m=json.loads(manifest.read_text());counts[m['collection']]={'records':m['records'],'manifestSha256':digest(manifest),'batchId':m.get('id')}
assert len(counts)==13 and sum(c['records'] for c in counts.values())==46839
archive=sample/'indexus-sample-3d-weather-v1.tar.xz'
with tarfile.open(archive,'r:xz') as tar:
 archived={}
 for member in tar:
  parts=Path(member.name).parts
  if len(parts)==3 and parts[-1]=='manifest.json':
   raw_manifest=tar.extractfile(member).read();m=json.loads(raw_manifest)
   archived[m['collection']]=hashlib.sha256(raw_manifest).hexdigest()
 assert archived=={name:c['manifestSha256'] for name,c in counts.items()},'Archive manifests differ from prepared batch directory'

assert legacy['meta']['firstTimestamp']==prepared['firstTimestamp']==1738022400
assert legacy['meta']['hours']==prepared['hours']==72
assert raw['sourceSha256']==lidar['source']['subsetSha256']
result={'format':'indexus-sample-provenance-review-v1','status':'Evidence draft; release attribution and complete transformation lineage not yet approved','sample':{'archive':'indexus-sample-3d-weather-v1.tar.xz','sha256':digest(sample/'indexus-sample-3d-weather-v1.tar.xz'),'collections':counts,'archiveManifestsMatch':True},'evidenceFiles':items,'lidar':{'sourceURLs':recipe.get('sources',[]),'subsetSha256':raw['sourceSha256'],'attribution':lidar['source'].get('attribution'),'licenceRecorded':lidar['source'].get('licence'),'note':'A product path date is not proof of each acquisition or update date.'},'buildings':{k:footprints.get(k) for k in ['url','sha256','retrievedAt','attribution','features']},'orthophoto':{k:photo.get(k) for k in ['source','sourceURL','attribution','sha256','retrievedAt','acquisitionDate']},'weather':{'archivedVersion':legacy['version'],'firstTimestamp':prepared['firstTimestamp'],'hours':prepared['hours'],'atmosphereSource':legacy.get('atmosphere',{}).get('source'),'acquisitionScriptEvidence':source_scripts,'currentPublicManifestExcluded':{'version':current_weather.get('version'),'firstTimestamp':current_weather.get('meta',{}).get('firstTimestamp'),'reason':'Different June archive; not evidence of the January sample origin.'}},'remaining':['Confirm immutable acquisition/update dates for each exact upstream product.','Complete the links from retained upstream evidence through prepared exports to all cropped batches.','Credit Open-Meteo as distributor as well as Météo-France; keep data licence separate from API/service terms.','Verify town-label/land-mask source provenance independently.','Reconcile data notice with archive metadata before a public release; do not relabel all data Apache-2.0.']}
a.out.parent.mkdir(parents=True,exist_ok=True);a.out.write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'collections':len(counts),'records':46839,'archiveSha256':result['sample']['sha256'],'weatherVersion':legacy['version'],'weatherSource':result['weather']['atmosphereSource'],'lidarSubsetHashMatched':True}))
