"""Unit tests for Raft node — election and log replication."""

import asyncio
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock

import pytest

from gridsync.raft.node import RaftNode
from gridsync.raft.state import Role


# ---------------------------------------------------------------------------
# Test helpers: in-memory message bus
# ---------------------------------------------------------------------------

class MemoryBus:
    """Routes Raft messages synchronously between in-process nodes."""

    def __init__(self):
        self.nodes: Dict[str, RaftNode] = {}

    def register(self, node: RaftNode) -> None:
        self.nodes[node.state.node_id] = node

    async def send(self, peer_id: str, msg: dict) -> None:
        node = self.nodes.get(peer_id)
        if node:
            resp = await node.handle_message(msg)
            if resp:
                sender = self.nodes.get(msg.get("candidate_id") or msg.get("leader_id") or "")
                if sender:
                    await sender.handle_message(resp)


def make_cluster(n: int):
    bus = MemoryBus()
    applied: List[Dict] = []

    async def apply_fn(cmd):
        applied.append(cmd)

    node_ids = [f"node{i}" for i in range(n)]
    nodes = {}
    for nid in node_ids:
        peers = [p for p in node_ids if p != nid]
        node = RaftNode(
            node_id=nid,
            peers=peers,
            send_fn=bus.send,
            apply_fn=apply_fn,
        )
        bus.register(node)
        nodes[nid] = node

    return nodes, bus, applied


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestRaftElection:
    def test_single_node_becomes_leader(self):
        async def run():
            node = RaftNode(
                node_id="solo",
                peers=[],
                send_fn=AsyncMock(),
                apply_fn=AsyncMock(),
            )
            await node.start()
            # Trigger election manually
            await node._start_election()
            await asyncio.sleep(0)  # yield
            assert node.state.role == Role.LEADER
            await node.stop()
        asyncio.run(run())

    def test_vote_granted_when_log_up_to_date(self):
        async def run():
            nodes, bus, _ = make_cluster(3)
            n0 = nodes["node0"]
            n1 = nodes["node1"]

            # node1 votes for node0 when log is equal
            from gridsync.raft.messages import RequestVoteRequest
            req = RequestVoteRequest(
                term=1,
                candidate_id="node0",
                last_log_index=0,
                last_log_term=0,
            )
            resp = await n1.handle_message(req.to_dict())
            assert resp["vote_granted"] is True
        asyncio.run(run())

    def test_vote_denied_for_stale_term(self):
        async def run():
            nodes, bus, _ = make_cluster(3)
            n1 = nodes["node1"]
            n1.state.current_term = 5   # advance term

            from gridsync.raft.messages import RequestVoteRequest
            req = RequestVoteRequest(term=1, candidate_id="node0", last_log_index=0, last_log_term=0)
            resp = await n1.handle_message(req.to_dict())
            assert resp["vote_granted"] is False
        asyncio.run(run())


class TestRaftReplication:
    def test_append_entries_accepted_on_empty_log(self):
        async def run():
            nodes, _, applied = make_cluster(3)
            n1 = nodes["node1"]
            n1.state.current_term = 1

            from gridsync.raft.messages import AppendEntriesRequest
            req = AppendEntriesRequest(
                term=1,
                leader_id="node0",
                prev_log_index=0,
                prev_log_term=0,
                entries=[{"term": 1, "index": 1, "command": {"op": "set", "key": "k", "value": b"v"}}],
                leader_commit=1,
            )
            resp = await n1.handle_message(req.to_dict())
            assert resp["success"] is True
            assert len(n1.state.log) == 1
        asyncio.run(run())

    def test_append_entries_rejected_on_term_mismatch(self):
        async def run():
            nodes, _, _ = make_cluster(3)
            n1 = nodes["node1"]
            n1.state.current_term = 5   # ahead of leader's term

            from gridsync.raft.messages import AppendEntriesRequest
            req = AppendEntriesRequest(
                term=1, leader_id="node0",
                prev_log_index=0, prev_log_term=0,
                entries=[], leader_commit=0,
            )
            resp = await n1.handle_message(req.to_dict())
            assert resp["success"] is False
        asyncio.run(run())

    def test_leader_steps_down_on_higher_term(self):
        async def run():
            nodes, _, _ = make_cluster(3)
            n0 = nodes["node0"]
            n0.state.role = Role.LEADER
            n0.state.current_term = 1

            from gridsync.raft.messages import AppendEntriesRequest
            req = AppendEntriesRequest(
                term=10, leader_id="node1",
                prev_log_index=0, prev_log_term=0,
                entries=[], leader_commit=0,
            )
            await n0.handle_message(req.to_dict())
            assert n0.state.role == Role.FOLLOWER
            assert n0.state.current_term == 10
        asyncio.run(run())
