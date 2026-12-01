#!/usr/bin/env bash
# Peer hook (agent -peers-cmd, PEER-SCALE): the machines up now, one agent
# address per line. A machine runs it while it knows nobody; after that it
# learns its peers from the peers it gossips with.
source "$(dirname "$0")/agents.sh"
for agent in ${AGENTS//,/ }; do echo "$agent"; done
