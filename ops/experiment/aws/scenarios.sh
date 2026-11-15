#!/bin/bash
# Campaign plan, run by the load machine (or locally against local agents).
# Env: AGENTS (comma list of agent URLs), SLOTS (per agent), ISSUER,
# PROVISIONER (empty: no elastic phase). Optional: SIZES, PCT (shorten every
# phase, e.g. 15), SAMPLE (audit read-back sample), ITEMS, EXPERIMENT (binary).
#
# The cluster is rebuilt through the agents between phases, never by
# recreating machines: reset, genesis, joins one at a time (JOIN-1).
set -u
OUT=$1
X=${EXPERIMENT:-/opt/indexus/experiment}
PCT=${PCT:-100}
SIZES=${SIZES:-"8 16 32"}
read -r -a AG <<<"${AGENTS//,/ }"

secs() { echo $(( $1 * PCT / 100 + 1 )); }

# The live slots of every agent: a slot left dead by a reset is not a target.
endpoints() {
  TARGETS=""; MONITORS=""
  for a in "${AG[@]}"; do
    for row in $(curl -sf "$a/slots" | python3 -c 'import sys,json;[print(r["p2p"]+"|"+r["monitor"]) for r in json.load(sys.stdin) if r.get("alive")]'); do
      TARGETS="$TARGETS,${row%%|*}"; MONITORS="$MONITORS,${row##*|}"
    done
  done
  TARGETS=${TARGETS#,}; MONITORS=${MONITORS#,}
}

# cluster N SPAWN_QUERY: genesis on the first agent, N-1 joins spread over the
# agents, each one client ready before the next.
cluster() {
  local n=$1 extra=${2:-}
  for a in "${AG[@]}"; do curl -sf -X POST "$a/reset" >/dev/null; done
  curl -sf -X POST "${AG[0]}/spawn?genesis=1&$extra" >/dev/null
  BOOT=$(curl -sf "${AG[0]}/slots" | python3 -c 'import sys,json;print(json.load(sys.stdin)[0]["p2p"])')
  for i in $(seq 1 $((n - 1))); do
    curl -sf -X POST "${AG[$((i % ${#AG[@]}))]}/spawn?wait=ready&bootstrap=$BOOT&$extra" >/dev/null || echo "spawn $i failed" >&2
  done
  endpoints
  sleep 20
}

# phase NAME SECONDS TAIL_SECONDS load-args...: observe, load, settle, audit.
phase() {
  local name=$1 seconds tail; seconds=$(secs "$2"); tail=$(secs "$3"); shift 3
  local dir="$OUT/$name"
  mkdir -p "$dir"
  $X observe -monitors "$MONITORS" -every 2s -duration "$((seconds + tail + 30))s" -out "$dir" >/dev/null 2>&1 &
  local observer=$!
  $X load -targets "$TARGETS" -issuer "$ISSUER" -duration "${seconds}s" -out "$dir" "$@" >"$dir/load.log" 2>&1
  sleep $((tail + 30))
  $X audit -targets "$TARGETS" -monitors "$MONITORS" -issuer "$ISSUER" -sample "${SAMPLE:-20000}" -out "$dir" >"$dir/audit.log" 2>&1
  wait $observer
}

# 0. PUSH (ladder): per size, raise the offered rate step by step until less
#    than 95% is acknowledged or the sentinel stops the step; the best green
#    rate is the size's ceiling. A size is climbed only after the previous one
#    had a green step. MODE=push runs only this.
push_step() { # N RATE DIR -> 0 green, 1 red
  local n=$1 rate=$2 dir=$3
  mkdir -p "$dir"
  $X sentinel -agents "$AGENTS" -out "$dir" -grace 15s -duration 30m >"$dir/sentinel.log" 2>&1 &
  local sp=$!
  $X load -targets "$TARGETS" -issuer "$ISSUER" -duration "$(secs ${STEP_SECONDS:-60})s" -rate "$rate" -workers 4096 -out "$dir" >"$dir/load.log" 2>&1 &
  local lp=$! status=0
  while kill -0 $lp 2>/dev/null && kill -0 $sp 2>/dev/null; do sleep 1; done
  if ! kill -0 $sp 2>/dev/null; then wait $sp; status=$?; kill $lp 2>/dev/null; fi
  wait $lp 2>/dev/null; kill $sp 2>/dev/null; wait $sp 2>/dev/null
  [[ $status == 0 ]] && $X audit -targets "$TARGETS" -monitors "$MONITORS" -issuer "$ISSUER" -sample 5000 -out "$dir" >"$dir/audit.log" 2>&1
  python3 - "$dir" "$n" "$rate" "$status" >>"$OUT/push.jsonl" <<'EOF'
import json, os, sys
d, n, rate, sentinel = sys.argv[1], int(sys.argv[2]), float(sys.argv[3]), int(sys.argv[4])
rows = [json.loads(l) for l in open(os.path.join(d, "load.jsonl"))] if os.path.exists(os.path.join(d, "load.jsonl")) else []
steady = rows[len(rows)//4:] or rows or [{"offered": 0, "acked": 0, "shed": 0}]
off = sum(r["offered"] for r in steady); ack = sum(r["acked"] for r in steady); shed = sum(r.get("shed", 0) for r in steady)
audit = json.load(open(os.path.join(d, "audit.json"))).get("pass") if os.path.exists(os.path.join(d, "audit.json")) else None
reason = open(os.path.join(d, "incident", "reason.txt")).read().strip() if os.path.exists(os.path.join(d, "incident", "reason.txt")) else ""
ratio = ack / off if off else 0
# Who is the limit: the loader's cores, and the busiest node's cores, over the steady part.
loader_cpu = sum(r.get("cpu_cores", 0) for r in steady) / len(steady)
cores = max((r.get("machine_cores", 0) for r in steady), default=0)
node_cpu = 0.0
sp = os.path.join(d, "sentinel.jsonl")
if os.path.exists(sp):
    by = {}
    for l in open(sp):
        x = json.loads(l)
        if x.get("up"): by.setdefault(x["url"], []).append(x)
    for xs in by.values():
        xs = xs[len(xs)//4:]
        if len(xs) > 1:
            dt = 2.0 * (len(xs) - 1)  # the sentinel polls every 2 s
            node_cpu = max(node_cpu, (xs[-1].get("cpu_seconds", 0) - xs[0].get("cpu_seconds", 0)) / dt)
print(json.dumps(dict(n=n, rate=rate, offered_per_s=off/len(steady), acked_per_s=ack/len(steady), per_vnode=ack/len(steady)/n,
    shed_per_s=shed/len(steady), ack_ratio=round(ratio, 4), loader_cores=round(loader_cpu, 2), loader_machine_cores=cores,
    busiest_node_cores=round(node_cpu, 2), audit=audit, sentinel=sentinel, stop=reason,
    green=sentinel == 0 and audit is True and ratio >= .95)))
EOF
  tail -n1 "$OUT/push.jsonl" | grep -q '"green": true'
}
push() {
  local prev_green=1
  for N in $SIZES; do
    (( prev_green )) || { echo "size $N skipped: the previous size had no green step" >>"$OUT/push.log"; break; }
    cluster "$N" "compaction=false&provisioner="
    prev_green=0
    rate=$(( ${PUSH_START:-200} * N ))
    while :; do
      if push_step "$N" "$rate" "$OUT/push-n$N-r$rate"; then prev_green=1; else break; fi
      rate=$(( rate * 3 / 2 ))
    done
  done
}
if [[ "${MODE:-all}" == push ]]; then push; exit 0; fi

# 1. Scaling at fixed size: same load per node at every size (Q1-Q5, Q9).
for N in $SIZES; do
  cluster "$N" "compaction=false&provisioner="
  phase "n$N-weak" 150 0 -scenario normal -rate $((150 * N)) -workers 1024 -readers 64 -read-rate $((30 * N))
  phase "n$N-strong" 180 0 -scenario normal -rate $((100 * N)) -ramp $((100 * N)) -ramp-every "$(secs 30)s" -workers 2048
done

# 2. One atomic zone on the largest size (Q8).
phase "hot" 120 0 -scenario hot -rate 500 -ramp 500 -ramp-every "$(secs 20)s" -workers 1024

# 3. Churn: crash and restart 10% of the vnodes one minute in (Q7).
N=${SIZES##* }
cluster "$N" "compaction=false&provisioner="
(
  sleep "$(secs 60)"
  for k in $(seq 1 $(( (N + 9) / 10 ))); do
    a=${AG[$((RANDOM % ${#AG[@]}))]}
    s=$(( RANDOM % SLOTS ))
    [[ "$a" == "${AG[0]}" && $s == 0 ]] && s=1 # keep the genesis up
    echo "restart $a slot $s" >>"$OUT/churn-restarts.txt"
    curl -sf -X POST "$a/restart?slot=$s" >/dev/null
  done
) &
phase "churn" 240 0 -scenario normal -rate $((100 * N)) -workers 1024 -readers 32 -read-rate $((20 * N))
wait

# 4. Dynamics: start small, spike one prefix, then calm; scale up through the
#    provisioner, fold back when cool (COLD-2), retired slots freed.
if [[ -n "${PROVISIONER:-}" ]]; then
  cluster 4 "compaction=true&provisioner=$PROVISIONER&items=${ITEMS:-20000}"
  phase "dynamics" 300 420 -scenario spike -rate 400 -spike-start "$(secs 60)s" -spike-length "$(secs 120)s" -spike-factor 8 -workers 2048 -readers 32 -read-rate 200
fi
