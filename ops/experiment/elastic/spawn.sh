#!/usr/bin/env bash
# Provisioner hook (cmd/provisioner -localDir ops/experiment/elastic): start one
# node in the agent with the most free slots. Agents are listed in AGENTS, or
# in $INDEXUS_ELASTIC_DIR/agents when machines start on demand (machine.sh).
# On demand, a new machine boots when fewer than SPARE slots stay free, up to
# MACHINES_MAX: a vnode lands on a booted machine instead of waiting for one.
set -euo pipefail
E=${INDEXUS_ELASTIC_DIR:-}
[[ -n "$E" && -f "$E/agents" ]] && AGENTS=$(paste -sd, "$E/agents")
# On AWS the load machine publishes the agent list once every host is up.
AGENTS=${AGENTS:-$( [[ -n "${AGENTS_S3:-}" ]] && aws s3 cp "$AGENTS_S3" - 2>/dev/null || true)}
best=""; most=0; free=0; live=0
for agent in ${AGENTS//,/ }; do
  read -r _ f < <(curl -sf --max-time 2 "$agent/count") || continue # a released machine
  free=$((free + f)); live=$((live + 1))
  if (( f > most )); then best=$agent; most=$f; fi
done
if [[ -n "$E" && -f "$E/machine.env" ]]; then
  source "$E/machine.env"
  # A new machine takes the next number: released machines keep theirs.
  next=$(ls "$E"/agent*.pid 2>/dev/null | wc -l | tr -d ' ')
  # One machine boots at a time; the lock is the booting marker.
  if (( free - 1 < SPARE && live < MACHINES_MAX )) && mkdir "$E/booting" 2>/dev/null; then
    ( "$(dirname "$0")/machine.sh" "$next" ; rmdir "$E/booting" ) >/dev/null 2>&1 &
  fi
fi
[[ -n "$best" ]] || { echo "no free slot on any agent" >&2; exit 1; }
curl -sf --max-time 60 -X POST "$best/spawn?prefer_near=${INDEXUS_PREFER_NEAR:-}"
