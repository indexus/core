"""Start the four existing apps against one durable local Indexus node.
Run from core: python3 scripts/local/start_experiences.py
The initial import is resumable before sealing, and never deletes source data.
"""
from pathlib import Path
import json,os,socket,subprocess,time,urllib.request
CORE=Path(__file__).resolve().parents[2];BASE=CORE/'.local/unified-experiences';DASH=CORE.parent/'dashboard';EXPERIENCES=CORE.parent/'experiences'
BASE.mkdir(exist_ok=True);ENV={**os.environ,'GOMEMLIMIT':'1536MiB'}
def running(pid):
 try:
  os.kill(pid,0)
  # Detached children can remain zombies until their parent reaps them.
  # kill(pid, 0) alone would incorrectly reuse a dead node on restart.
  state=subprocess.check_output(['ps','-p',str(pid),'-o','stat='],text=True).strip()
  return bool(state) and not state.startswith('Z')
 except (ProcessLookupError,subprocess.CalledProcessError):return False
def ready(url):
 try:
  with urllib.request.urlopen(url,timeout=3) as r:return r.status==200
 except Exception:return False
def start(key,args,cwd,env,port):
 prior={}
 if (BASE/'services.json').exists():prior=json.loads((BASE/'services.json').read_text())
 if key in prior and running(prior[key]['pid']):return
 with socket.socket() as s:
  if s.connect_ex(('127.0.0.1',port))==0:raise RuntimeError(f'port {port} already occupied; no unrelated process stopped')
 with (BASE/(key+'.log')).open('ab') as log:p=subprocess.Popen(args,cwd=cwd,env=env,stdout=log,stderr=log,stdin=subprocess.DEVNULL,start_new_session=True)
 prior[key]=dict(pid=p.pid,command=[str(a) for a in args],port=port);(BASE/'services.json').write_text(json.dumps(prior,indent=2));print('started',key,p.pid,flush=True)
def request(url):
 with urllib.request.urlopen(url,timeout=5) as r:return json.load(r)
if not (BASE/'seed-ready.json').exists():
 pids=json.loads((BASE/'import-processes.json').read_text());print('Waiting for DVF import',pids['seed_pid'],flush=True)
 while running(pids['seed_pid']):time.sleep(2)
 if 'seed complete: 546278 records' not in (BASE/'import.log').read_text():raise RuntimeError('DVF import incomplete; inspect import.log')
 # Small logical catalogs coexist with the actual data blocks.
 with (BASE/'drawing.ndjson').open('a') as f:
  manifest=json.loads((EXPERIENCES/'public/data/indexus/arome/winter.json').read_text());f.write(json.dumps(dict(Collection='AromeWinter00001',Location='A',ID='manifest',Metrics=[1],Payload=manifest))+'\n')
 with (BASE/'small-import.log').open('ab') as log:subprocess.run([BASE/'localdata','-dir',BASE,'-records',BASE/'drawing.ndjson'],stdout=log,stderr=log,env=ENV,check=True)
 print('Importing actual weather and 3D blocks',flush=True)
 with (BASE/'assets-import.log').open('ab') as log:subprocess.run([BASE/'localdata','-dir',BASE,'-assets',BASE/'assets.json','-seal'],stdout=log,stderr=log,env=ENV,check=True)
 (BASE/'seed-ready.json').write_text(json.dumps(dict(dvf=546278,assets=len(json.loads((BASE/'assets.json').read_text())),completed=time.time())))
registry={'active':'indexus-unified-local','networks':[dict(id='indexus-unified-local',label='Local · Weather / Real Estate / 3D / Drawing',kind='local',project='indexus-unified-local',boot_ip='127.0.0.1',issuer_url='http://127.0.0.1:22030',mon_port=19030,p2p_port=21030,state='awake',run_dir=str(BASE),collections=['DvFMV2020idx0001','DrawAdaptive0001','AromeWinter00001','LocalAssetData01'])]}
if not(BASE/'networks.json').exists():(BASE/'networks.json').write_text(json.dumps(registry,indent=2))
start('issuer',[BASE/'issuer','-addr','127.0.0.1:22030','-network','indexus-unified-local','-key',BASE/'issuer.ed25519','-bootstrap','127.0.0.1','-p2pPort','21030'],CORE,ENV,22030)
for _ in range(100):
 if ready('http://127.0.0.1:22030/health'):break
 time.sleep(.1)
nodeConfig=dict(storage=dict(path=str(BASE/'backup'),identity_directory=str(BASE)),identity=dict(name='AAAAAAAAAAAAAAAD',network='indexus-unified-local',cluster='indexus-unified-local',issuer='http://127.0.0.1:22030'),network=dict(listen='127.0.0.1:21030',monitoring='127.0.0.1:19030',advertise=['127.0.0.1']),limits=dict(data_bytes=32<<30,memory_refuse_pct=60))
(BASE/'node.json').write_text(json.dumps(nodeConfig,indent=2))
if not (BASE/'backup.causal.db').exists():
 subprocess.run([BASE/'node','init','-config',BASE/'node.json'],cwd=CORE,env=ENV,check=True)
start('node',[BASE/'node','serve','-config',BASE/'node.json'],CORE,ENV,21030)
for _ in range(600):
 if ready('http://127.0.0.1:19030/health'):break
 time.sleep(.2)
else:raise RuntimeError('node did not become ready; inspect node.log')
subprocess.run(['python3',CORE/'scripts/local/restore_local_drawing.py'],cwd=CORE,env=ENV,check=True)
apiEnv={**ENV,'PORT':'3847','NETWORK_ID':'indexus-unified-local','BOOT_IP':'127.0.0.1','ISSUER_URL':'http://127.0.0.1:22030','MON_PORT':'19030','P2P_PORT':'21030','POLL_MS':'10000','INDEXUS_NETWORKS_FILE':str(BASE/'networks.json')}
start('api',['node',DASH/'server.js'],DASH,apiEnv,3847)
start('dashboard',['node',DASH/'node_modules/vite/bin/vite.js','--host','127.0.0.1','--port','5173','--strictPort'],DASH,ENV,5173)
start('experiences',['node',EXPERIENCES/'node_modules/vite/bin/vite.js','--host','127.0.0.1','--port','5174','--strictPort'],EXPERIENCES,ENV,5174)
for _ in range(150):
 if ready('http://127.0.0.1:5174/realestate.html') and ready('http://127.0.0.1:5174/'):break
 time.sleep(.2)
# A listening server can still be rebuilding its derived summaries. Do not
# report a successful restart while DVF totals are only partly published.
issue=urllib.request.Request('http://127.0.0.1:22030/v1/issue/token',data=json.dumps(dict(client_id='local-startup',scopes=['read'])).encode(),headers={'Content-Type':'application/json'})
with urllib.request.urlopen(issue,timeout=5) as response:token=json.load(response)['token']
expected=json.loads((BASE/'seed-ready.json').read_text())['dvf']
print('Waiting for complete DVF aggregates…',flush=True)
for attempt in range(180):
 try:
  check=urllib.request.Request('http://127.0.0.1:21030/set?collection=DvFMV2020idx0001&location=%40',headers={'Authorization':'Bearer '+token})
  with urllib.request.urlopen(check,timeout=10) as response:total=sum(row['count'] for row in json.load(response)['set'].values())
  if total==expected:break
 except Exception:pass
 time.sleep(2)
else:raise RuntimeError('DVF aggregates are not complete yet; inspect node.log')
print('DVF verified:',total,flush=True)
print(json.dumps(dict(weather='http://127.0.0.1:5174/',realestate='http://127.0.0.1:5174/realestate.html',drawing='http://127.0.0.1:5174/draw.html',points='http://127.0.0.1:5174/explore.html',node='127.0.0.1:21030'),indent=2),flush=True)
