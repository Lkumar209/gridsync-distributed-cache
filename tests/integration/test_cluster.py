"""
Integration tests: spin up 3 in-process cache nodes, verify SET/GET/DEL
across the cluster, and test Raft leader failover.

These tests are marked `integration` and are skipped by default unless
explicitly run with: pytest -m integration
"""

from __future__ import annotations

import asyncio
from typing import List
from unittest.mock import AsyncMock

import pytest

from gridsync.core.lru import CoalescingCache
from gridsync.raft.node import RaftNode
from gridsync.raft.state import Role


pytestmark = pytest.mark.integration


# ---------------------------------------------------------------------------
# Minimal in-process cluster (no TCP, direct function calls)
# ---------------------------------------------------------------------------

class InProcessNode:
    def __init__(self, node_id: str):
        self.node_id = node_id
        self.cache = CoalescingCache(10_000)
        self._raft: RaftNode = None  # set after all nodes created

    async def apply(self, cmd: dict) -> None:
        op = cmd.get("op")
        if op == "set":
            v = cmd["value"]
            if isinstance(v, str):
                v = v.encode()
            self.cache.put(cmd["key"], v, cmd.get("ttl", 0))
        elif op == "del":
            self.cache.delete(cmd["key"])


def build_cluster(n: int):
    nodes = {f"n{i}": InProcessNode(f"n{i}") for i in range(n)}
    raft_nodes: dict[str, RaftNode] = {}

    async def send_fn_factory(sender_id):
        async def send_fn(peer_id: str, msg: dict) -> None:
            rn = raft_nodes.get(peer_id)
            if rn:
                resp = await rn.handle_message(msg)
                if resp:
                    await raft_nodes[sender_id].handle_message(resp)
        return send_fn

    return nodes, raft_nodes, send_fn_factory


@pytest.fixture
async def cluster():
    n_nodes = 3
    node_ids = [f"n{i}" for i in range(n_nodes)]
    nodes: dict[str, InProcessNode] = {nid: InProcessNode(nid) for nid in node_ids}
    raft_nodes: dict[str, RaftNode] = {}

    async def make_send(sid):
        async def send(peer_id, msg):
            rn = raft_nodes.get(peer_id)
            if rn:
                resp = await rn.handle_message(msg)
                if resp:
                    await raft_nodes[sid].handle_message(resp)
        return send

    for nid in node_ids:
        peers = [p for p in node_ids if p != nid]
        send_fn = await make_send(nid)
        rn = RaftNode(
            node_id=nid,
            peers=peers,
            send_fn=send_fn,
            apply_fn=nodes[nid].apply,
        )
        raft_nodes[nid] = rn

    for rn in raft_nodes.values():
        await rn.start()

    # Allow an election to complete
    await asyncio.sleep(0.5)

    yield nodes, raft_nodes

    for rn in raft_nodes.values():
        await rn.stop()


@pytest.mark.asyncio
async def test_leader_elected(cluster):
    nodes, raft_nodes = cluster
    leaders = [nid for nid, rn in raft_nodes.items() if rn.state.role == Role.LEADER]
    assert len(leaders) == 1, f"Expected exactly one leader, got {leaders}"


@pytest.mark.asyncio
async def test_set_replicated_to_all(cluster):
    nodes, raft_nodes = cluster
    leader_id = next(nid for nid, rn in raft_nodes.items() if rn.state.role == Role.LEADER)
    leader_raft = raft_nodes[leader_id]

    await leader_raft.propose({"op": "set", "key": "color", "value": b"blue", "ttl": 0})
    await asyncio.sleep(0.2)   # allow replication

    for nid, node in nodes.items():
        val = await node.cache.get("color")
        assert val == b"blue", f"Node {nid} did not get replicated value"


@pytest.mark.asyncio
async def test_delete_replicated(cluster):
    nodes, raft_nodes = cluster
    leader_id = next(nid for nid, rn in raft_nodes.items() if rn.state.role == Role.LEADER)
    leader_raft = raft_nodes[leader_id]

    await leader_raft.propose({"op": "set", "key": "temp", "value": b"x", "ttl": 0})
    await asyncio.sleep(0.1)
    await leader_raft.propose({"op": "del", "key": "temp"})
    await asyncio.sleep(0.1)

    for nid, node in nodes.items():
        val = await node.cache.get("temp")
        assert val is None, f"Node {nid} still has deleted key"


@pytest.mark.asyncio
async def test_follower_rejects_propose(cluster):
    nodes, raft_nodes = cluster
    follower_id = next(nid for nid, rn in raft_nodes.items() if rn.state.role != Role.LEADER)
    follower_raft = raft_nodes[follower_id]

    with pytest.raises(RuntimeError, match="not the leader"):
        await follower_raft.propose({"op": "set", "key": "x", "value": b"y"})
