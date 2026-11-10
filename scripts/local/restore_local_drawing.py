"""Restore the saved local drawing into the new node once, then verify it."""
import json,urllib.request,time
from pathlib import Path
BASE=Path(__file__).resolve().parents[2]/'.local/unified-experiences'
def request(url,data=None,token=None):
 headers={'Content-Type':'application/json'}
 if token:headers['Authorization']='Bearer '+token
 with urllib.request.urlopen(urllib.request.Request(url,data=None if data is None else json.dumps(data).encode(),headers=headers),timeout=120) as r:
  body=r.read();return json.loads(body) if body else {}
if not(BASE/'drawing-restored.json').exists():
 for _ in range(600):
  try:
   request('http://127.0.0.1:19030/health');break
  except Exception:time.sleep(.5)
 token=request('http://127.0.0.1:22030/v1/issue/token',{'client_id':'restore-drawing','scopes':['read','write']})['token']
 rows=[json.loads(line) for line in (BASE/'drawing-live.ndjson').read_text().splitlines()]
 existing=request('http://127.0.0.1:21030/records?collection=DrawAdaptive0001&location=%40&limit=10000',token=token)['records']
 expected={(r['Location'],r['ID']):(r['Metrics'],r.get('Payload')) for r in rows}
 present={(r['location'],r['id']):(r['metrics'],r.get('payload')) for r in existing}
 if any(key not in expected or expected[key]!=value for key,value in present.items()):raise RuntimeError('Drawing differs from saved source; refusing to overwrite it')
 for r in rows:
  if (r['Location'],r['ID']) in present:continue
  item=dict(collection=r['Collection'],location=r['Location'],id=r['ID'],metrics=r['Metrics'])
  if r.get('Payload') is not None:item['payload']=r['Payload']
  request('http://127.0.0.1:21030/item',{'item':item,'root':'@','current':item['location']},token)
 actual=request('http://127.0.0.1:21030/records?collection=DrawAdaptive0001&location=%40&limit=10000',token=token)['records']
 expected={(r['Location'],r['ID']):(r['Metrics'],r.get('Payload')) for r in rows};received={(r['location'],r['id']):(r['metrics'],r.get('payload')) for r in actual}
 if expected!=received:raise RuntimeError('Drawing readback differs')
 (BASE/'drawing-restored.json').write_text(json.dumps(dict(records=len(actual),verified=True)))
 print('Drawing verified:',len(actual))
