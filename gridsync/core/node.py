"""
GridSync cache node — ties together SLRU cache, Raft consensus, and networking.

Each physical node runs:
  - A CoalescingCache for in-memory storage
  - A RaftNode for distributed consensus and replication
  - A CacheServer for client and peer traffic

Commands flow:
  Client SET → command_handler → if leader: propose() to Raft log
                                → Raft replicates → apply_fn writes to cache
  Client GET → direct local read from CoalescingCache (stale reads OK)
             → optionally forward to leader for strong consistency
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from gridsync.core.lru import CoalescingCache
from gridsync.core.router import ConsistentHashRing, Node
from gridsync.network.client import CacheClient
from gridsync.network.server import CacheServer
from gridsync.raft.node import RaftNode
from gridsync.storage.dynamo import DynamoStorage

log = logging.getLogger(__name__)


@dataclass
class NodeConfig:
    node_id: str
    host: str
    client_port: int
    peer_port: int
    cache_capacity: int = 100_000
    dynamo_region: str = "us-east-1"
    dynamo_endpoint: Optional[str] = None   # set for local DynamoDB testing


class CacheNode:
    def __init__(self, config: NodeConfig, peers: List[NodeConfig]):
        self._config = config
        self._peers_cfg = peers
        self._cache = CoalescingCache(config.cache_capacity)
        self._ring = ConsistentHashRing()
        self._peer_clients: Dict[str, CacheClient] = {}
        self._raft: Optional[RaftNode] = None
        self._server: Optional[CacheServer] = None
        self._storage: Optional[DynamoStorage] = None
        self._running = False

    async def start(self) -> None:
        # Storage
        self._storage = DynamoStorage(
            region=self._config.dynamo_region,
            endpoint_url=self._config.dynamo_endpoint,
        )
        await self._storage.__aenter__()
        await self._storage.ensure_tables()
        await self._storage.register_node(
            self._config.node_id,
            self._config.host,
            self._config.client_port,
            self._config.peer_port,
        )

        # Build consistent hash ring
        self._ring.add_node(Node(
            node_id=self._config.node_id,
            host=self._config.host,
            port=self._config.client_port,
        ))
        for p in self._peers_cfg:
            self._ring.add_node(Node(node_id=p.node_id, host=p.host, port=p.client_port))

        # Peer RPC clients
        for p in self._peers_cfg:
            self._peer_clients[p.node_id] = CacheClient(p.host, p.peer_port)

        # Raft
        peer_ids = [p.node_id for p in self._peers_cfg]
        self._raft = RaftNode(
            node_id=self._config.node_id,
            peers=peer_ids,
            send_fn=self._raft_send,
            apply_fn=self._raft_apply,
            persist_fn=self._raft_persist,
        )
        await self._raft.start()

        # TTL eviction background task
        asyncio.create_task(self._cache.evict_expired_loop(interval=30))

        # Network server
        self._server = CacheServer(
            host=self._config.host,
            client_port=self._config.client_port,
            peer_port=self._config.peer_port,
            command_handler=self._handle_client_command,
            raft_handler=self._handle_raft_message,
        )
        await self._server.start()
        self._running = True
        log.info("CacheNode %s started", self._config.node_id)

    async def stop(self) -> None:
        if self._raft:
            await self._raft.stop()
        if self._server:
            await self._server.stop()
        if self._storage:
            await self._storage.deregister_node(self._config.node_id)
            await self._storage.__aexit__(None, None, None)
        for c in self._peer_clients.values():
            await c.close()
        self._running = False

    # ------------------------------------------------------------------
    # Client command handler
    # ------------------------------------------------------------------

    async def _handle_client_command(self, msg: dict) -> dict:
        cmd = msg.get("cmd", "").upper()

        if cmd == "PING":
            return {"status": "pong"}

        if cmd == "GET":
            key = msg["key"]
            value = await self._cache.get(key)
            if value is not None:
                return {"status": "ok", "value": value}
            return {"status": "miss"}

        if cmd == "SET":
            if not self._raft or not self._raft.is_leader:
                leader = self._raft.leader_id if self._raft else None
                return {"status": "redirect", "leader": leader}
            key, value, ttl = msg["key"], msg["value"], msg.get("ttl", 0)
            await self._raft.propose({"op": "set", "key": key, "value": value, "ttl": ttl})
            return {"status": "ok"}

        if cmd == "DEL":
            if not self._raft or not self._raft.is_leader:
                leader = self._raft.leader_id if self._raft else None
                return {"status": "redirect", "leader": leader}
            await self._raft.propose({"op": "del", "key": msg["key"]})
            return {"status": "ok"}

        if cmd == "STATS":
            return {"status": "ok", "data": self._cache.stats}

        return {"status": "error", "message": f"unknown command: {cmd}"}

    # ------------------------------------------------------------------
    # Raft RPC plumbing
    # ------------------------------------------------------------------

    async def _handle_raft_message(self, msg: dict) -> Optional[dict]:
        if self._raft:
            return await self._raft.handle_message(msg)
        return None

    async def _raft_send(self, peer_id: str, message: dict) -> None:
        client = self._peer_clients.get(peer_id)
        if client is None:
            return
        try:
            await client._rpc(message)
        except Exception as exc:
            log.debug("raft_send to %s failed: %s", peer_id, exc)

    async def _raft_apply(self, command: Dict[str, Any]) -> None:
        op = command.get("op")
        key = command.get("key", "")
        if op == "set":
            value = command.get("value", b"")
            ttl = command.get("ttl", 0)
            if isinstance(value, str):
                value = value.encode()
            self._cache.put(key, value, ttl)
        elif op == "del":
            self._cache.delete(key)

    async def _raft_persist(self, raft_node: RaftNode) -> None:
        if self._storage is None:
            return
        s = raft_node.state
        log_entries = [
            {"term": e.term, "index": e.index, "command": e.command}
            for e in s.log
        ]
        await self._storage.save_raft_state(s.node_id, s.current_term, s.voted_for, log_entries)
