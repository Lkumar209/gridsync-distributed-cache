"""Unit tests for ConsistentHashRing."""

import pytest
from gridsync.core.router import ConsistentHashRing, Node


def make_ring(*ids):
    ring = ConsistentHashRing(vnodes=50)
    for nid in ids:
        ring.add_node(Node(node_id=nid, host="127.0.0.1", port=7000))
    return ring


class TestConsistentHashRing:
    def test_single_node_routes_all(self):
        ring = make_ring("n1")
        for i in range(100):
            assert ring.get_node(f"key:{i}").node_id == "n1"

    def test_stable_routing(self):
        ring = make_ring("n1", "n2", "n3")
        assignments = {f"k{i}": ring.get_node(f"k{i}").node_id for i in range(200)}
        # Adding a new node should only move ~25% of keys (1/4 of 4 nodes)
        ring.add_node(Node("n4", "127.0.0.1", 7000))
        moved = sum(1 for k, old in assignments.items() if ring.get_node(k).node_id != old)
        assert moved < 100   # well under 50% disruption

    def test_remove_node(self):
        ring = make_ring("n1", "n2")
        ring.remove_node("n2")
        for i in range(100):
            assert ring.get_node(f"k{i}").node_id == "n1"

    def test_empty_ring_returns_none(self):
        ring = ConsistentHashRing()
        assert ring.get_node("anything") is None

    def test_get_multiple_nodes(self):
        ring = make_ring("n1", "n2", "n3", "n4")
        nodes = ring.get_nodes("somekey", 3)
        assert len(nodes) == 3
        assert len({n.node_id for n in nodes}) == 3   # all distinct

    def test_get_nodes_capped_at_cluster_size(self):
        ring = make_ring("n1", "n2")
        nodes = ring.get_nodes("k", 5)
        assert len(nodes) == 2
