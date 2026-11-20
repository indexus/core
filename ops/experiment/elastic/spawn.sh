#!/usr/bin/env bash
# Provisioner hook (cmd/provisioner -localDir ops/experiment/elastic): start one
# node in the agent with the most free slots (agents.sh lists the machines).
#
# Machines on demand: when fewer than SPARE slots stay free and fewer than
# MACHINES_MAX machines are up, one more machine boots, so that a vnode lands
# on a booted machine instead of waiting for one. One boots at a time.
#   local: elastic/machine.sh (settings in $INDEXUS_ELASTIC_DIR/machine.env)
#   AWS:   one instance from LAUNCH_TEMPLATE; it registers itself (agents.sh)
set -euo pipefail
HERE="$(dirname "$0")"
source "$HERE/agents.sh"
[[ -n "$E" && -f "$E/machine.env" ]] && source "$E/machine.env"
best=""; most=0; free=0; live=0
for agent in ${AGENTS//,/ }; do
  read -r _ f < <(curl -sf --max-time 2 "$agent/count") || continue # a released machine
  free=$((free + f)); live=$((live + 1))
  if (( f > most )); then best=$agent; most=$f; fi
done
lock=${E:-/var/lib/indexus}/booting
# A boot that never registered (a failed launch) frees the lock after 5 min.
[[ -d $lock ]] && (( $(date +%s) - $(cat "$lock/at" 2>/dev/null || echo 0) > 300 )) && rm -rf "$lock"
if (( free - 1 < ${SPARE:-0} && live < ${MACHINES_MAX:-0} )) && mkdir "$lock" 2>/dev/null; then
  date +%s >"$lock/at"
  if [[ -n "${LAUNCH_TEMPLATE:-}" ]]; then
    ( aws ec2 run-instances --launch-template "LaunchTemplateName=$LAUNCH_TEMPLATE" --count 1 --query 'Instances[0].InstanceId' --output text \
        && for _ in $(seq 1 60); do sleep 5; source "$HERE/agents.sh"; n=0; for a in ${AGENTS//,/ }; do n=$((n + 1)); done; (( n > live )) && break; done
      rm -rf "$lock" ) >>"${lock%/*}/machines.log" 2>&1 &
  elif [[ -n "$E" ]]; then
    # A new machine takes the next number: released machines keep theirs.
    next=$(ls "$E"/agent*.pid 2>/dev/null | wc -l | tr -d ' ')
    ( "$HERE/machine.sh" "$next"; rm -rf "$lock" ) >/dev/null 2>&1 &
  else
    rm -rf "$lock"
  fi
fi
log=${lock%/*}/machines.log
echo "$(date +%T) spawn: $live machines, $free free slots, best $best ($most)" >>"$log" 2>/dev/null || true
[[ -n "$best" ]] || { echo "no free slot on any agent" >&2; exit 1; }
curl -sf --max-time 60 -X POST "$best/spawn?prefer_near=${INDEXUS_PREFER_NEAR:-}"
