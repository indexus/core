#!/usr/bin/env bash
# Provisioner hook (cmd/provisioner -localDir ops/experiment/elastic): start one
# node in the agent the provisioner chose from the machines' resource facts
# (INDEXUS_PLACE_*, see facts.sh and docs/design/placement-and-resources.md).
# Without a decision (old agents, no facts): the agent with the most free
# slots (spread-first, empty hosts first).
#
# Ready reserve: with resource facts the provisioner counts it
# (autoscale.ReadyReserve: the percentage floor plus one machine per distinct
# request waiting, less the machines ready or warming) and hands the result
# over as INDEXUS_READY_RESERVE_DEFICIT. This hook only subtracts the boots it
# already accepted and applies the machine cap. Without facts: the slot rule,
# max(1, ceil(busy_machines * SPARE_RATIO / 100)) empty machines ready or
# booting (at least SPARE free slots). Deficits launch in parallel.
#   local: elastic/machine.sh (settings in $INDEXUS_ELASTIC_DIR/machine.env)
#   AWS:   instances from LAUNCH_TEMPLATE; each registers itself (agents.sh)
set -euo pipefail
HERE="$(dirname "$0")"
source "$HERE/agents.sh"
[[ -n "$E" && -f "$E/machine.env" ]] && source "$E/machine.env"
machines_max="${MACHINES_MAX:-0}"
limit_reason=operator
if [[ -n "${CAPACITY_S3:-}" ]]; then
  policy=$(aws s3 cp "$CAPACITY_S3" - --only-show-errors) || { echo "capacity policy unavailable" >&2; exit 1; }
  values=$(printf '%s' "$policy" | python3 -c '
import json,sys
p=json.load(sys.stdin)
assert type(p["max_machines"]) is int and p["max_machines"] > 0
assert type(p["slots"]) is int and p["slots"] == int(sys.argv[1]), "slot policy requires machine restart"
assert set(p["reason"].split("+")) <= {"budget", "quota", "operator"}
print(p["max_machines"], p["reason"])
' "${SLOTS:-1}") || { echo "invalid capacity policy" >&2; exit 1; }
  read -r machines_max limit_reason <<<"$values"
fi
best=""; most=0; free=0; running=0; live=0; busy=0; empty=0
for agent in ${AGENTS//,/ }; do
  read -r r f < <(curl -sf --max-time 2 "$agent/count") || continue # a released machine
  running=$((running + r)); free=$((free + f)); live=$((live + 1))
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
  sleep 0.1
done
(( lock_acquired == 1 )) || { echo "capacity calculation busy" >&2; exit 1; }
trap 'rmdir "$calc_lock" 2>/dev/null || true' EXIT
# Include machines accepted by EC2 that have not registered their agent yet.
accounted=0
if [[ -n "${LAUNCH_TEMPLATE:-}" ]]; then
  : "${EXPERIMENT_RUN:?AWS fleet accounting requires EXPERIMENT_RUN}"
  accounted=$(aws ec2 describe-instances --filters "Name=tag:Run,Values=$EXPERIMENT_RUN" "Name=tag:Name,Values=$EXPERIMENT_RUN-h*" \
    'Name=instance-state-name,Values=pending,running,stopping,stopped,shutting-down' \
    --query 'length(Reservations[].Instances[])' --output text) || exit 1
  [[ "$accounted" =~ ^[0-9]+$ ]] || exit 1
fi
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
# Account for the vnode we are about to place in one free slot.
slots_per_host="${SLOTS:-1}"
(( slots_per_host < 1 )) && slots_per_host=1
post_running=$((running + 1))
post_free=$((free - 1))
(( post_free < 0 )) && post_free=0
spare_ratio="${SPARE_RATIO:-50}"
want_free=$(( (post_running * spare_ratio + 99) / 100 ))
(( want_free < slots_per_host )) && want_free=$slots_per_host
if (( ${SPARE:-0} > want_free )); then
  want_free=${SPARE}
fi
booting_slots=$((booting * slots_per_host))
deficit_slots=$(( want_free - (post_free + booting_slots) ))
deficit=0
if (( deficit_slots > 0 )); then
  deficit=$(( (deficit_slots + slots_per_host - 1) / slots_per_host ))
fi
reserve_known=0
if [[ -n "${INDEXUS_READY_RESERVE_DEFICIT:-}" ]]; then
  [[ "$INDEXUS_READY_RESERVE_DEFICIT" =~ ^[0-9]+$ ]] || { echo "invalid ready reserve deficit" >&2; exit 1; }
  # Resource-derived offers replace slot counts when all facts are available.
  # The provisioner already counted the requests waiting for a machine, this
  # one included; each accepted boot will supply one receiver, counted once.
  reserve_known=1
  deficit=$(( INDEXUS_READY_RESERVE_DEFICIT - booting ))
  (( deficit < 0 )) && deficit=0
fi
(( live > accounted )) && accounted=$live
# Reservations are deliberately conservative until accepted boots register.
room=$(( machines_max - (accounted + booting) ))
(( room < 0 )) && room=0
# Keep the resource-selected target even if other machines appeared since
# the decision. An unavailable target fails the request; it never falls back
# to an unchecked free slot.
if [[ "${INDEXUS_PLACE_KIND:-}" == refuse ]]; then
  echo "placement refused: ${INDEXUS_PLACE_REASON:-resource admission}" >&2
  exit 1
fi
chosen=$best; applied=slots; wait_new=0
if [[ -n "${INDEXUS_PLACE_KIND:-}" ]]; then
  chosen=${INDEXUS_PLACE_AGENT:-}; applied=$INDEXUS_PLACE_KIND
  if [[ -z "$chosen" ]]; then
    # No machine has headroom for a receiver: the donor asks again once one
    # is up. The reserve counted this request; without it one must boot,
    # whatever the spare ratio says.
    wait_new=1
    (( reserve_known == 0 && deficit == 0 && booting == 0 )) && deficit=1
  fi
fi
(( deficit > room )) && deficit=$room
if (( wait_new == 1 && deficit == 0 && booting == 0 && room == 0 )); then
  # Machine cap reached: nothing will boot, take the fallback of the decision.
  wait_new=0; chosen=${INDEXUS_PLACE_CAP_AGENT:-}; applied=cap
  INDEXUS_PLACE_REASON=${INDEXUS_PLACE_CAP_REASON:-}
fi
log="${E:-/var/lib/indexus}/machines.log"
stamps=()
if (( deficit > 0 )); then
  for i in $(seq 1 "$deficit"); do
    s="$boot_dir/${now}-$$-${i}.boot"
    echo "$now" >"$s"
    stamps+=("$s")
  done
fi
rmdir "$calc_lock"
trap - EXIT
if (( deficit > 0 )); then
  if [[ -n "${LAUNCH_TEMPLATE:-}" ]]; then
    target_live=$(( live + booting + deficit ))
    (( target_live > machines_max )) && target_live=$machines_max
    token=$(printf '%s\n' "$LAUNCH_TEMPLATE" "${stamps[@]}" | python3 -c 'import hashlib,sys; print(hashlib.sha256(sys.stdin.buffer.read()).hexdigest())')
    ( aws ec2 run-instances --client-token "$token" --launch-template "LaunchTemplateName=$LAUNCH_TEMPLATE" --count "$deficit" --query 'Instances[].InstanceId' --output text \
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
echo "$(date +%T) spawn: capacity=$machines_max reason=$limit_reason accounted=$accounted live=$live busy=$busy empty=$empty booting=$booting deficit=$deficit free=$free best=$best($most) reserve=${INDEXUS_RESERVE_DETAIL:-slots} place=$applied chosen=$chosen why=${INDEXUS_PLACE_REASON:-}" >>"$log" 2>/dev/null || true
if (( wait_new == 1 )); then
  echo "waiting for a new machine: ${INDEXUS_PLACE_REASON:-} capacity=$machines_max booting=$booting launched=$deficit" >&2
  exit 1
fi
[[ -n "$chosen" ]] || { echo "no free slot: capacity=$machines_max reason=$limit_reason accounted=$accounted booting=$booting launched=$deficit" >&2; exit 1; }
echo "placed kind=$applied agent=$chosen" >&2
curl -sf --max-time 60 -X POST "$chosen/spawn?prefer_near=${INDEXUS_PREFER_NEAR:-}"
