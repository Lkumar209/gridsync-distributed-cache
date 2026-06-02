"""
Cluster-aware client: routes requests to the correct shard owner using the
consistent hash ring and follows leader redirects from SET/DEL operations.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Dict, List, Optional

from gridsync.core.router import ConsistentHashRing, Node
from gridsync.network.client import CacheClient

log = logging.getLogger(__name__)

_MAX_REDIRECTS = 3


class ClusterClient:
    """
    Maintains a pool of CacheClient connections, one per cluster node.
    Routes GETs to the key's primary shard; follows SET/DEL redirects to leader.
    """

    def __init__(self, nodes: List[Dict]):
        """
        nodes: list of {"node_id": str, "host": str, "client_port": int}
        """
        self._ring = ConsistentHashRing()
        self._clients: Dict[str, CacheClient] = {}
        for n in nodes:
            node = Node(n["node_id"], n["host"], n["client_port"])
            self._ring.add_node(node)
            self._clients[n["node_id"]] = CacheClient(n["host"], n["client_port"])

    async def connect(self) -> None:
        await asyncio.gather(*[c.connect() for c in self._clients.values()], return_exceptions=True)

    async def close(self) -> None:
        await asyncio.gather(*[c.close() for c in self._clients.values()], return_exceptions=True)

    async def get(self, key: str) -> Optional[bytes]:
        node = self._ring.get_node(key)
        if node is None:
            return None
        return await self._clients[node.node_id].get(key)

    async def set(self, key: str, value: bytes, ttl: float = 0) -> bool:
        node = self._ring.get_node(key)
        if node is None:
            return False
        return await self._set_with_redirect(node.node_id, key, value, ttl)

    async def delete(self, key: str) -> bool:
        node = self._ring.get_node(key)
        if node is None:
            return False
        return await self._delete_with_redirect(node.node_id, key)

    # ------------------------------------------------------------------
    # Redirect-following helpers
    # ------------------------------------------------------------------

    async def _set_with_redirect(
        self, node_id: str, key: str, value: bytes, ttl: float, depth: int = 0
    ) -> bool:
        if depth >= _MAX_REDIRECTS:
            log.warning("max redirects reached for SET %s", key)
            return False
        client = self._clients.get(node_id)
        if client is None:
            return False
        try:
            resp = await client._rpc({"cmd": "SET", "key": key, "value": value, "ttl": ttl})
            if resp.get("status") == "ok":
                return True
            if resp.get("status") == "redirect":
                leader = resp.get("leader")
                if leader and leader in self._clients:
                    return await self._set_with_redirect(leader, key, value, ttl, depth + 1)
        except Exception as exc:
            log.warning("SET to %s failed: %s", node_id, exc)
        return False

    async def _delete_with_redirect(self, node_id: str, key: str, depth: int = 0) -> bool:
        if depth >= _MAX_REDIRECTS:
            return False
        client = self._clients.get(node_id)
        if client is None:
            return False
        try:
            resp = await client._rpc({"cmd": "DEL", "key": key})
            if resp.get("status") == "ok":
                return True
            if resp.get("status") == "redirect":
                leader = resp.get("leader")
                if leader and leader in self._clients:
                    return await self._delete_with_redirect(leader, key, depth + 1)
        except Exception as exc:
            log.warning("DEL to %s failed: %s", node_id, exc)
        return False
