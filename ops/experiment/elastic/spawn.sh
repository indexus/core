#!/usr/bin/env bash
# Provisioner hook (cmd/provisioner -localDir ops/experiment/elastic): start one
# node in the agent with the most free slots. AGENTS lists agent URLs.
set -euo pipefail
# On AWS the load machine publishes the agent list once every host is up.
AGENTS=${AGENTS:-$( [[ -n "${AGENTS_S3:-}" ]] && aws s3 cp "$AGENTS_S3" - 2>/dev/null || true)}
best=""; most=0
for agent in ${AGENTS//,/ }; do
  read -r _ free < <(curl -sf --max-time 2 "$agent/count") || continue
  if (( free > most )); then best=$agent; most=$free; fi
done
[[ -n "$best" ]] || { echo "no free slot on any agent" >&2; exit 1; }
curl -sf --max-time 60 -X POST "$best/spawn?prefer_near=${INDEXUS_PREFER_NEAR:-}"
