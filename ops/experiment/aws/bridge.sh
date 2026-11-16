#!/usr/bin/env bash
# A narrow bridge between Claude's sandbox and this machine's AWS access.
#
# Run it yourself, in your own terminal, from the repository root:
#
#   ops/experiment/aws/bridge.sh
#
# It watches ops/experiment/bridge/request.env, a file Claude can write through
# the connected folder. It runs ONLY ops/experiment/aws/run.sh (the disposable
# experiment stack, destroyed at the end, never ops/deploy), with parameters
# checked against fixed patterns and bounds below. It never runs anything else,
# never reads or exports your credentials, and stops on Ctrl-C (the running
# campaign then destroys its stack, as run.sh does on INT).
#
# request.env, one KEY=VALUE per line, every key optional:
#   ACTION=push|all|destroy   SIZES="8 16 32 64"   HOSTS=8   SLOTS=8   LOADERS=4   NET=h3|tcp
#   HOST_TYPE=c6i.2xlarge|i4i.xlarge  LOADER_TYPE=c6i.2xlarge  TTL=120  REGION=eu-west-3
#   EBS_IOPS=3000..16000  EBS_THROUGHPUT=125..1000 (MB/s; the gp3 root disk)
# Progress and results: ops/experiment/bridge/status.env, bridge/logs/<run>.log
# and ops/experiment/results/<run>/ (push.jsonl, report.md).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
B="$ROOT/ops/experiment/bridge"
MAX_HOSTS="${BRIDGE_MAX_HOSTS:-16}"   # your ceiling, not Claude's
MAX_TTL="${BRIDGE_MAX_TTL:-180}"
mkdir -p "$B/logs"
status() { printf '%s\n' "$@" >"$B/status.env.tmp" && mv "$B/status.env.tmp" "$B/status.env"; }

valid() { # key value -> 0 if allowed
  local k=$1 v=$2
  case $k in
    ACTION) [[ $v =~ ^(push|all|destroy)$ ]] ;;
    SIZES) [[ $v =~ ^[0-9]{1,3}( [0-9]{1,3}){0,7}$ ]] ;;
    HOSTS) [[ $v =~ ^[0-9]{1,2}$ ]] && (( v >= 1 && v <= MAX_HOSTS )) ;;
    SLOTS) [[ $v =~ ^[0-9]{1,2}$ ]] && (( v >= 1 && v <= 16 )) ;;
    LOADERS) [[ $v =~ ^[0-9]{1,2}$ ]] && (( v >= 1 && v <= 8 )) ;;
    NET) [[ $v =~ ^(h3|tcp)$ ]] ;;
    TTL) [[ $v =~ ^[0-9]{2,3}$ ]] && (( v >= 30 && v <= MAX_TTL )) ;;
    HOST_TYPE|LOADER_TYPE) [[ $v =~ ^([cmr][5-8][a-z]{0,3}|i[4-8][a-z]{0,2})\.(large|[0-9]{0,2}xlarge)$ ]] ;;
    EBS_IOPS) [[ $v =~ ^[0-9]{4,5}$ ]] && (( v >= 3000 && v <= 16000 )) ;;
    EBS_THROUGHPUT) [[ $v =~ ^[0-9]{3,4}$ ]] && (( v >= 125 && v <= 1000 )) ;;
    REGION) [[ $v =~ ^[a-z]{2}-[a-z]+-[0-9]$ ]] ;;
    *) return 1 ;;
  esac
}

# Works with macOS's bash 3.2: no associative arrays.
for tool in aws go; do
  command -v "$tool" >/dev/null || { echo "bridge: '$tool' is missing on this machine" >&2; exit 1; }
done
aws sts get-caller-identity --query Arn --output text >/dev/null || { echo "bridge: the AWS CLI has no working credentials" >&2; exit 1; }
KEYS="ACTION SIZES HOSTS SLOTS LOADERS NET TTL HOST_TYPE LOADER_TYPE REGION EBS_IOPS EBS_THROUGHPUT"
echo "bridge: watching $B/request.env (max $MAX_HOSTS hosts, TTL <= $MAX_TTL min). Ctrl-C to stop."
status "STATE=idle" "SINCE=$(date -u +%FT%TZ)"
while :; do
  if [[ -f "$B/request.env" ]]; then
    req="$B/request.$(date +%s).env"; mv "$B/request.env" "$req"
    for k in $KEYS; do printf -v "R_$k" '%s' ""; done
    R_ACTION=push
    ok=1
    while IFS= read -r line || [[ -n $line ]]; do
      [[ -z $line || $line == \#* ]] && continue
      k=${line%%=*}; v=${line#*=}; v=${v#\"}; v=${v%\"}
      if valid "$k" "$v"; then printf -v "R_$k" '%s' "$v"; else echo "bridge: refused '$line'"; ok=0; fi
    done <"$req"
    if (( ! ok )); then status "STATE=refused" "REQUEST=$(basename "$req")" "SINCE=$(date -u +%FT%TZ)"; continue; fi
    run="exp-$(date +%Y%m%d-%H%M%S)"
    log="$B/logs/$run.log"
    status "STATE=running" "RUN=$run" "ACTION=$R_ACTION" "LOG=ops/experiment/bridge/logs/$run.log" "SINCE=$(date -u +%FT%TZ)"
    echo "bridge: $run $R_ACTION SIZES='$R_SIZES' HOSTS=$R_HOSTS -> $log"
    envs=(RUN="$run")
    for k in SIZES HOSTS SLOTS LOADERS NET TTL HOST_TYPE LOADER_TYPE REGION EBS_IOPS EBS_THROUGHPUT; do
      name="R_$k"; [[ -n ${!name} ]] && envs+=("$k=${!name}")
    done
    if [[ $R_ACTION == destroy ]]; then
      env "${envs[@]}" "$ROOT/ops/experiment/aws/run.sh" destroy >"$log" 2>&1
    else
      env "${envs[@]}" MODE="$R_ACTION" "$ROOT/ops/experiment/aws/run.sh" >"$log" 2>&1
    fi
    code=$?
    status "STATE=done" "RUN=$run" "EXIT=$code" "RESULTS=ops/experiment/results/$run" "LOG=ops/experiment/bridge/logs/$run.log" "SINCE=$(date -u +%FT%TZ)"
    echo "bridge: $run finished, exit $code"
  fi
  sleep 5
done
