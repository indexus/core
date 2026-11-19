#!/usr/bin/env bash
# Provisioner hook: nodes running across every agent.
E=${INDEXUS_ELASTIC_DIR:-}
[[ -n "$E" && -f "$E/agents" ]] && AGENTS=$(paste -sd, "$E/agents")
AGENTS=${AGENTS:-$( [[ -n "${AGENTS_S3:-}" ]] && aws s3 cp "$AGENTS_S3" - 2>/dev/null || true)}
total=0
for agent in ${AGENTS//,/ }; do
  read -r n _ < <(curl -sf --max-time 2 "$agent/count") || continue
  total=$((total + n))
done
echo "$total"
