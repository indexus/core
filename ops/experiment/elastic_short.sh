# timeout=600
# Short elasticity profile (≈5 min) for iteration: split at 5 000 items,
# 200 writes/s, x10 on one prefix for 60 s, 120 s of load, 60 s of calm,
# audit of 20 000 keys bounded to 75 s. Writes enter through every live node. Node events
# are copied every 20 s, so a cut run still explains itself.
set -u
B=/tmp/indexus-bin; D=/tmp/indexus-elastic; O=ops/experiment/results/short-elastic-$(date +%Y%m%d-%H%M%S)
pgrep -fl "indexus-elastic|indexus-bin" && { echo "stale processes: stop"; exit 1; }
rm -rf $B $D; mkdir -p $B $O
for c in node issuer provisioner experiment; do go build -o $B/$c ./cmd/$c || exit 1; done
git rev-parse --short HEAD > $O/commit.txt; git status --short | grep -v '^??' >> $O/commit.txt
BIN=$B AGENTS=2 SLOTS=3 START=3 ITEMS=5000 RETIRED_EXIT=30 DIR=$D ops/experiment/elastic_local.sh up || { DIR=$D ops/experiment/elastic_local.sh down; exit 1; }
events() { cat $D/*.log $D/agent*/*/*.log 2>/dev/null | grep -E "handoff (start|end)|split|fold|retire|scale|spawn|join|zone transfer progress|level=(WARN|ERROR)" > $O/events.log; }
trap 'events; DIR=$D ops/experiment/elastic_local.sh down; rm -rf $D $B' EXIT
( while sleep 20; do events; done ) & copier=$!
sleep 10
MON=$(paste -sd, $D/monitors)
$B/experiment observe -monitors "$MON" -every 2s -duration 200s -out $O >$O/observe.log 2>&1 &
echo "load start $(date +%T)"
$B/experiment load -targets http://127.0.0.1:21000 -discover-every 5s -issuer http://127.0.0.1:22000 -scenario spike -rate 200 \
  -spike-start 30s -spike-length 60s -spike-factor 10 -duration 120s -workers 512 -out $O >$O/load.log 2>&1
python3 - $O/load.jsonl <<'PY'
import json,sys
rows=[json.loads(l) for l in open(sys.argv[1]) if l.startswith('{"t"')]
print("offered", sum(r["offered"] for r in rows), "acked", sum(r["acked"] for r in rows), "shed", sum(r["shed"] for r in rows))
for r in rows[::15]: print(f't={r["t"]:4.0f} offered={r["offered"]:5d} acked={r["acked"]:5d} shed={r["shed"]:4d} entries={r.get("entries",0)}')
PY
sleep 60
events
python3 - $O/events.log <<'PY'
import re,sys
opens={};ends=[]
for l in open(sys.argv[1]):
    m=re.search(r'msg="?handoff (start|end)"? .*op=(\S+) warm=(\w+) attempt=(\d+)',l)
    if m and m.group(1)=='end':
        s=re.search(r'seconds=([\d.]+)',l).group(1); e=re.search(r'error=(.*)$',l).group(1)[:70]
        ends.append((m.group(2)[:20],m.group(3),m.group(4),float(s),e))
print("handoff attempts:",len(ends),"failed:",sum(1 for x in ends if x[4]!='<nil>'))
for x in ends:
    if x[4]!='<nil>' or x[3]>20: print(*x)
last={}
for l in open(sys.argv[1]):
    if 'zone transfer progress' in l:
        op=re.search(r'operation=(\S+)',l).group(1)[:20]; last[op]=re.search(r'zones=\d+ batches=\d+ elapsed=\S+',l).group(0)
for k,v in last.items(): print("transfer",k,v)
PY
M=$(paste -sd, $D/monitors); T=$(for a in 0 1; do curl -sf http://127.0.0.1:$((22100+a))/slots; echo; done | python3 -c '
import sys,json
for l in sys.stdin:
    l=l.strip()
    if l:
        for r in json.loads(l):
            if r.get("alive"): print(r["p2p"])' | paste -sd, -)
$B/experiment audit -targets "http://127.0.0.1:21000,$T" -monitors "$M" -issuer http://127.0.0.1:22000 -sample 20000 -out $O >$O/audit.log 2>&1 &
a=$!; ( sleep 75; kill $a 2>/dev/null ) & w=$!   # macOS has no timeout(1)
wait $a; echo "audit exit $? (143: cut at 75 s)"; kill $w 2>/dev/null
tail -3 $O/audit.log
kill $copier 2>/dev/null
rm -f $O/acked.jsonl
echo "OUT=$O"
