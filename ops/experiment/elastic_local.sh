#!/usr/bin/env bash
# Elastic cluster on loopback: genesis + agents with a fixed slot pool. Nodes
# scale up through the provisioner when a vnode owns ITEMS rows, and fold back
# when cool (COLD-2); a retired vnode's process exits and frees its slot.
#
#   BIN=dir AGENTS=2 SLOTS=8 START=4 ITEMS=20000 DIR=/tmp/el ops/experiment/elastic_local.sh up
#   DIR=/tmp/el ops/experiment/elastic_local.sh down
set -euo pipefail
cmd="${1:-up}"
HERE="$(cd "$(dirname "$0")" && pwd)"
DIR="${DIR:-/tmp/indexus-elastic}"
BIN="${BIN:-$(pwd)/bin}"
AGENTS="${AGENTS:-2}"
SLOTS="${SLOTS:-8}"
START="${START:-4}"
ITEMS="${ITEMS:-20000}"
RETIRED_EXIT="${RETIRED_EXIT:-60}"
REPLICATION="${REPLICATION:-}" # "" off, sync or ack; each local process counts as a machine
ISSUER="http://127.0.0.1:22000"
PROVISIONER="http://127.0.0.1:22010"
BOOT="http://127.0.0.1:21000"

down() {
  for pid in "$DIR"/*.pid; do [[ -f "$pid" ]] && kill "$(cat "$pid")" 2>/dev/null || true; done
  sleep 2
  pkill -f "$DIR/" 2>/dev/null || true # nodes started by the agents
  rm -f "$DIR"/*.pid
}

wait_url() { for _ in $(seq 1 120); do curl -sf --max-time 1 "$1" >/dev/null && return 0; sleep 0.25; done; echo "timeout $1" >&2; return 1; }

up() {
  down
  rm -rf "$DIR" && mkdir -p "$DIR/n0"
  if curl -s --max-time 1 -o /dev/null http://127.0.0.1:22000/; then echo "port 22000 busy: stop the other cluster" >&2; exit 1; fi
  "$BIN/issuer" -addr 127.0.0.1:22000 -network experiment -key "$DIR/issuer.ed25519" -bootstrap 127.0.0.1 >"$DIR/issuer.log" 2>&1 &
  echo $! >"$DIR/issuer.pid"
  wait_url "$ISSUER/health"
  agents=""
  for a in $(seq 0 $((AGENTS - 1))); do agents="$agents,http://127.0.0.1:$((22100 + a))"; done
  agents=${agents#,}
  AGENTS="$agents" "$BIN/provisioner" -addr 127.0.0.1:22010 -issuer "$ISSUER" -network experiment -bootstrap 127.0.0.1 \
    -localDir "$HERE/elastic" -spawnMax $((AGENTS * SLOTS)) >"$DIR/provisioner.log" 2>&1 &
  echo $! >"$DIR/provisioner.pid"
  python3 - "$DIR/n0" "$ITEMS" "$REPLICATION" <<'PY'
import json, sys
d, items, replication = sys.argv[1], int(sys.argv[2]), sys.argv[3]
c = dict(storage=dict(path=d + "/backup", identity_directory=d),
         identity=dict(network="experiment", cluster="experiment", issuer="http://127.0.0.1:22000"),
         network=dict(listen="127.0.0.1:21000", monitoring="127.0.0.1:19000", advertise=["127.0.0.1"]),
         limits=dict(data_bytes=1 << 30), compaction=True, provisioner="http://127.0.0.1:22010",
         scaling=dict(items_per_vnode=items, resource_signals=False))
if replication:
    c["replication"] = replication
    c["replication_machine"] = "endpoint"
open(d + "/node.json", "w").write(json.dumps(c, indent=2))
PY
  "$BIN/node" init -config "$DIR/n0/node.json" >"$DIR/n0.log" 2>&1
  "$BIN/node" serve -config "$DIR/n0/node.json" >>"$DIR/n0.log" 2>&1 &
  echo $! >"$DIR/n0.pid"
  wait_url "http://127.0.0.1:19000/health"
  echo "$BOOT" >"$DIR/targets"; echo "http://127.0.0.1:19000" >"$DIR/monitors"
  for a in $(seq 0 $((AGENTS - 1))); do
    "$BIN/experiment" agent -listen "127.0.0.1:$((22100 + a))" -slots "$SLOTS" -node "$BIN/node" -dir "$DIR/agent$a" \
      -issuer "$ISSUER" -bootstrap "$BOOT" -provisioner "$PROVISIONER" -items-per-vnode "$ITEMS" \
      -retired-exit "$RETIRED_EXIT" -replication "$REPLICATION" -replication-machine endpoint -p2p-base $((21100 + 100 * a)) -mon-base $((19100 + 100 * a)) >"$DIR/agent$a.log" 2>&1 &
    echo $! >"$DIR/agent$a.pid"
    wait_url "http://127.0.0.1:$((22100 + a))/count"
    for s in $(seq 0 $((SLOTS - 1))); do
      echo "http://127.0.0.1:$((21100 + 100 * a + s))" >>"$DIR/targets"
      echo "http://127.0.0.1:$((19100 + 100 * a + s))" >>"$DIR/monitors"
    done
  done
  for i in $(seq 1 $((START - 1))); do
    curl -sf -X POST "http://127.0.0.1:$((22100 + i % AGENTS))/spawn" >/dev/null
  done
  echo "elastic cluster: $START nodes, $((AGENTS * SLOTS)) free slots across $AGENTS agents, split at $ITEMS items"
}

case "$cmd" in
  up) up ;;
  down) down ;;
  *) echo "usage: $0 up|down" >&2; exit 2 ;;
esac
