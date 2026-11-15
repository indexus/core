#!/usr/bin/env bash
# Provisioner hook: nodes running across every agent.
AGENTS=${AGENTS:-$( [[ -n "${AGENTS_S3:-}" ]] && aws s3 cp "$AGENTS_S3" - 2>/dev/null || true)}
total=0
for agent in ${AGENTS//,/ }; do
  read -r n _ < <(curl -sf --max-time 2 "$agent/count") || continue
  total=$((total + n))
done
echo "$total"
