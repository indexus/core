#!/usr/bin/env bash
# Provisioner hook (cmd/provisioner -localDir ops/experiment/elastic): start one
# node in the agent with the most free slots (spread-first, empty hosts first).
#
# Adaptive warm pool: keep max(1, ceil(busy_machines * SPARE_RATIO / 100)) empty
# machines ready or booting (at least SPARE free slots), launching any deficit
# in parallel up to MACHINES_MAX so growth keeps pace with doubling load.
#   local: elastic/machine.sh (settings in $INDEXUS_ELASTIC_DIR/machine.env)
#   AWS:   instances from LAUNCH_TEMPLATE; each registers itself (agents.sh)
set -euo pipefail
HERE="$(dirname "$0")"
source "$HERE/agents.sh"
[[ -n "$E" && -f "$E/machine.env" ]] && source "$E/machine.env"
best=""; most=0; free=0; live=0; busy=0; empty=0
for agent in ${AGENTS//,/ }; do
  read -r r f < <(curl -sf --max-time 2 "$agent/count") || continue # a released machine
  free=$((free + f)); live=$((live + 1))
  if (( r > 0 )); then busy=$((busy + 1)); else empty=$((empty + 1)); fi
  if (( f > most )); then best=$agent; most=$f; fi
done
# Track in-flight boots individually so multiple machines can boot in parallel.
# Guard the deficit calculation with a short atomic lock so concurrent spawns
# cannot double-launch past MACHINES_MAX or leave stale stamps.
boot_dir="${E:-/var/lib/indexus}/booting.d"
mkdir -p "$boot_dir"
calc_lock="$boot_dir/.calc.lock"
lock_acquired=0
for _ in $(seq 1 50); do
  if mkdir "$calc_lock" 2>/dev/null; then lock_acquired=1; break; fi
  # Clear stale calc lock (> 10 s).
  if (( $(date +%s) - $(stat -c %Y "$calc_lock" 2>/dev/null || stat -f %m "$calc_lock" 2>/dev/null || echo 0) > 10 )); then
    rmdir "$calc_lock" 2>/dev/null || true
  fi
  sleep 0.1
done
now=$(date +%s)
booting=0
for stamp in "$boot_dir"/*.boot; do
  [[ -f "$stamp" ]] || continue
  at=$(cat "$stamp" 2>/dev/null || echo 0)
  if (( now - at > 180 )); then
    rm -f "$stamp"
  else
    booting=$((booting + 1))
  fi
done
# Account for the vnode we are about to place: if best is currently empty, it
# becomes busy once this spawn lands.
post_busy=$busy
post_empty=$empty
if [[ -n "$best" ]] && (( empty > 0 && most > 0 )); then
  # Spread-first picks an empty machine when one exists.
  post_busy=$((busy + 1))
  post_empty=$((empty - 1))
fi
(( post_busy < 1 )) && post_busy=1
spare_ratio="${SPARE_RATIO:-50}"
want_spare=$(( (post_busy * spare_ratio + 99) / 100 ))
(( want_spare < 1 )) && want_spare=1
# Also honour explicit SPARE (in slots) when larger.
slots_per_host="${SLOTS:-1}"
(( slots_per_host < 1 )) && slots_per_host=1
if (( ${SPARE:-0} > 0 )); then
  want_from_slots=$(( (${SPARE} + slots_per_host - 1) / slots_per_host ))
  (( want_from_slots > want_spare )) && want_spare=$want_from_slots
fi
deficit=$(( want_spare - (post_empty + booting) ))
room=$(( ${MACHINES_MAX:-0} - (live + booting) ))
(( room < 0 )) && room=0
(( deficit > room )) && deficit=$room
log="${E:-/var/lib/indexus}/machines.log"
stamps=()
if (( deficit > 0 )); then
  for i in $(seq 1 "$deficit"); do
    s="$boot_dir/${now}-$$-${i}.boot"
    echo "$now" >"$s"
    stamps+=("$s")
  done
fi
(( lock_acquired == 1 )) && rmdir "$calc_lock" 2>/dev/null || true
if (( deficit > 0 )); then
  if [[ -n "${LAUNCH_TEMPLATE:-}" ]]; then
    target_live=$(( live + booting + deficit ))
    (( target_live > ${MACHINES_MAX:-0} )) && target_live=${MACHINES_MAX:-0}
    ( aws ec2 run-instances --launch-template "LaunchTemplateName=$LAUNCH_TEMPLATE" --count "$deficit" --query 'Instances[].InstanceId' --output text \
        && for _ in $(seq 1 36); do
             sleep 5
             source "$HERE/agents.sh"
             n=0; for a in ${AGENTS//,/ }; do n=$((n + 1)); done
             (( n >= target_live )) && break
           done
      rm -f "${stamps[@]}" ) >>"$log" 2>&1 &
  elif [[ -n "$E" ]]; then
    for s in "${stamps[@]}"; do
      next=$(ls "$E"/agent*.pid 2>/dev/null | wc -l | tr -d ' ')
      ( "$HERE/machine.sh" "$next"; rm -f "$s" ) >/dev/null 2>&1 &
    done
  else
    rm -f "${stamps[@]}"
  fi
fi
echo "$(date +%T) spawn: live=$live busy=$busy empty=$empty booting=$booting deficit=$deficit free=$free best=$best($most)" >>"$log" 2>/dev/null || true
[[ -n "$best" ]] || { echo "no free slot on any agent" >&2; exit 1; }
curl -sf --max-time 60 -X POST "$best/spawn?prefer_near=${INDEXUS_PREFER_NEAR:-}"
