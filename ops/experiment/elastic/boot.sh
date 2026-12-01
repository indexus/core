#!/usr/bin/env bash
# Peer hook (agent -boot-cmd, PEER-SCALE): start one machine, within the cap
# of the run. Any machine may call it; it decides nothing but the cap.
#   local: elastic/machine.sh (settings in $INDEXUS_ELASTIC_DIR/machine.env)
#   AWS:   one instance from LAUNCH_TEMPLATE; it registers itself (agents.sh)
# Exit 75: the cap is reached, nothing started.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
E=${INDEXUS_ELASTIC_DIR:-}
[[ -n "$E" && -f "$E/machine.env" ]] && source "$E/machine.env"
machines_max="${MACHINES_MAX:-0}"
if [[ -n "${CAPACITY_S3:-}" ]]; then
  policy=$(aws s3 cp "$CAPACITY_S3" - --only-show-errors) || { echo "capacity policy unavailable" >&2; exit 1; }
  machines_max=$(printf '%s' "$policy" | python3 -c 'import json,sys; p=json.load(sys.stdin); assert type(p["max_machines"]) is int and p["max_machines"] > 0; print(p["max_machines"])') || { echo "invalid capacity policy" >&2; exit 1; }
fi
if [[ -n "${LAUNCH_TEMPLATE:-}" ]]; then
  : "${EXPERIMENT_RUN:?AWS fleet accounting requires EXPERIMENT_RUN}"
  count=$(aws ec2 describe-instances --filters "Name=tag:Run,Values=$EXPERIMENT_RUN" "Name=tag:Name,Values=$EXPERIMENT_RUN-h*" \
    'Name=instance-state-name,Values=pending,running,stopping,stopped,shutting-down' \
    --query 'length(Reservations[].Instances[])' --output text)
  room=$((machines_max - count))
  (( room > 0 )) || { echo "machine cap reached: $count of $machines_max"; exit 75; }
  # A machine takes a free place of the run, drawn at random, and names it in
  # its client token. Two machines that draw the same place start one
  # instance between them, so the fleet never passes its cap, and machines
  # that boot at the same moment mostly draw different places. A place whose
  # instance is older than this call was taken: draw again.
  now=$(date +%s)
  for _ in 1 2 3 4 5; do
    place=$((count + 1 + RANDOM % room))
    started=$(aws ec2 run-instances --client-token "$EXPERIMENT_RUN-peer-$place" \
      --launch-template "LaunchTemplateName=$LAUNCH_TEMPLATE" --count 1 \
      --query 'Instances[0].[InstanceId,LaunchTime]' --output text) || { echo "run-instances refused place $place"; exit 1; }
    read -r id launched <<<"$started"
    if (( $(date -d "$launched" +%s) >= now - 5 )); then
      echo "$id place=$place of $machines_max"
      exit 0
    fi
  done
  echo "no free place drawn in five tries: $count of $machines_max"
  exit 75
fi
[[ -n "$E" ]] || { echo "no launch template and no local directory" >&2; exit 1; }
# Local: one lock for the count, one stamp per machine still booting.
mkdir -p "$E/booting.d"
until mkdir "$E/booting.d/.lock" 2>/dev/null; do sleep 0.1; done
trap 'rmdir "$E/booting.d/.lock" 2>/dev/null || true' EXIT
# A machine counts once, booting (its stamp) or up (its pid), or both.
count=$( { find "$E" -maxdepth 1 -name 'agent*.pid' -exec basename {} .pid \; | sed 's/^agent//'
  find "$E/booting.d" -name '*.peer' -exec basename {} .peer \; ; } | sort -u | wc -l)
(( count < machines_max )) || { echo "machine cap reached: $count of $machines_max"; exit 75; }
next=0
while [[ -e "$E/agent$next.pid" || -e "$E/booting.d/$next.peer" ]]; do next=$((next + 1)); done
stamp="$E/booting.d/$next.peer"
date +%s >"$stamp"
( INDEXUS_ELASTIC_DIR="$E" "$HERE/machine.sh" "$next"; rm -f "$stamp" ) >/dev/null 2>&1 </dev/null &
disown
echo "local machine $next of $machines_max"
