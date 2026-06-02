#!/usr/bin/env bash
# Start a single GridSync node. All config via env vars.
# Example:
#   GRIDSYNC_NODE_ID=node0 \
#   GRIDSYNC_PEERS="localhost:7011,localhost:7012" \
#   ./scripts/start_node.sh

set -euo pipefail

: "${GRIDSYNC_NODE_ID:?GRIDSYNC_NODE_ID must be set}"
: "${GRIDSYNC_CLIENT_PORT:=7000}"
: "${GRIDSYNC_PEER_PORT:=7010}"
: "${GRIDSYNC_CACHE_CAPACITY:=100000}"

exec python -m gridsync.main "$@"
