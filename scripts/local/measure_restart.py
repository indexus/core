"""Sample the opt-in local diagnostics during a node restart; no user payloads."""
from pathlib import Path
import json,time,urllib.request,subprocess,os
BASE=Path(__file__).resolve().parents[2]/'.local'
OUT=Path(os.environ.get('INDEXUS_AUDIT_DIR','/tmp/indexus-restart-audit'));OUT.mkdir(parents=True,exist_ok=True)
started=time.time();profiles=set();pid=None
with (OUT/'samples.ndjson').open('w') as f:
 for step in range(int(os.environ.get('INDEXUS_AUDIT_SAMPLES','210'))):
  now=time.time();row={'seconds':round(now-started,2)}
  try:
   services=json.loads((BASE/'unified-experiences/services.json').read_text());pid=services['node']['pid'];row['pid']=pid
   row['ps']=subprocess.check_output(['ps','-p',str(pid),'-o','rss=,%cpu='],text=True).strip()
   with urllib.request.urlopen('http://127.0.0.1:19031/debug/memory',timeout=2) as r:row['go']=json.load(r)
   for label,threshold in [('early',10),('warm',120),('late',300)]:
    if row['seconds']>=threshold and label not in profiles:
     with urllib.request.urlopen('http://127.0.0.1:19031/debug/pprof/heap',timeout=10) as r:(OUT/(label+'.heap')).write_bytes(r.read())
     profiles.add(label)
  except Exception as e:row['pending']=type(e).__name__
  f.write(json.dumps(row)+'\n');f.flush()
  time.sleep(2)
