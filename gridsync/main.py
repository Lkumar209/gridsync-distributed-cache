"""
GridSync node entry point.

Reads configuration from environment variables and starts the cache node.
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
from typing import List

import uvloop

from gridsync.core.node import CacheNode, NodeConfig

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(name)s %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)


def _parse_peers(raw: str) -> List[NodeConfig]:
    """Parse "host:peer_port,host:peer_port,..." into NodeConfig list."""
    peers = []
    if not raw:
        return peers
    for i, addr in enumerate(raw.split(",")):
        addr = addr.strip()
        if not addr:
            continue
        host, peer_port_str = addr.rsplit(":", 1)
        peer_port = int(peer_port_str)
        client_port = peer_port - 10   # convention: peer_port = client_port + 10
        peers.append(NodeConfig(
            node_id=f"node{i}",
            host=host,
            client_port=client_port,
            peer_port=peer_port,
        ))
    return peers


async def run() -> None:
    config = NodeConfig(
        node_id=os.environ["GRIDSYNC_NODE_ID"],
        host=os.getenv("GRIDSYNC_HOST", "0.0.0.0"),
        client_port=int(os.getenv("GRIDSYNC_CLIENT_PORT", "7000")),
        peer_port=int(os.getenv("GRIDSYNC_PEER_PORT", "7010")),
        cache_capacity=int(os.getenv("GRIDSYNC_CACHE_CAPACITY", "100000")),
        dynamo_region=os.getenv("AWS_REGION", "us-east-1"),
        dynamo_endpoint=os.getenv("GRIDSYNC_DYNAMO_ENDPOINT"),
    )

    peers = _parse_peers(os.getenv("GRIDSYNC_PEERS", ""))
    node = CacheNode(config, peers)

    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()

    def _shutdown():
        log.info("Shutdown signal received")
        stop_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _shutdown)

    await node.start()
    log.info("Node %s ready", config.node_id)
    await stop_event.wait()
    log.info("Stopping node %s", config.node_id)
    await node.stop()


def main() -> None:
    uvloop.run(run())


if __name__ == "__main__":
    main()
