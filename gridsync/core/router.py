"""
Consistent-hash ring for distributing keys across cache nodes.

Uses virtual nodes (vnodes) to reduce variance in load distribution.
Each physical node gets `vnodes` positions on the ring, so removing one node
redistributes only 1/N of keys rather than causing a full reshuffle.
"""

from __future__ import annotations

import bisect
import hashlib
from dataclasses import dataclass
from typing import List, Optional


@dataclass
class Node:
    node_id: str
    host: str
    port: int
    weight: int = 1        # relative vnode count multiplier

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}"


class ConsistentHashRing:
    """
    Consistent hash ring using SHA-256 with configurable virtual nodes.
    Higher vnode count → better load balance, more memory.
    """

    DEFAULT_VNODES = 150

    def __init__(self, vnodes: int = DEFAULT_VNODES):
        self.vnodes = vnodes
        self._ring: dict[int, Node] = {}
        self._sorted_keys: List[int] = []
        self._nodes: dict[str, Node] = {}

    def add_node(self, node: Node) -> None:
        self._nodes[node.node_id] = node
        for i in range(self.vnodes * node.weight):
            h = self._hash(f"{node.node_id}:{i}")
            self._ring[h] = node
            bisect.insort(self._sorted_keys, h)

    def remove_node(self, node_id: str) -> None:
        node = self._nodes.pop(node_id, None)
        if node is None:
            return
        for i in range(self.vnodes * node.weight):
            h = self._hash(f"{node_id}:{i}")
            self._ring.pop(h, None)
            idx = bisect.bisect_left(self._sorted_keys, h)
            if idx < len(self._sorted_keys) and self._sorted_keys[idx] == h:
                self._sorted_keys.pop(idx)

    def get_node(self, key: str) -> Optional[Node]:
        if not self._ring:
            return None
        h = self._hash(key)
        idx = bisect.bisect_right(self._sorted_keys, h) % len(self._sorted_keys)
        ring_key = self._sorted_keys[idx]
        return self._ring[ring_key]

    def get_nodes(self, key: str, count: int) -> List[Node]:
        """Return `count` distinct nodes for replication placement."""
        if not self._ring or count <= 0:
            return []
        h = self._hash(key)
        idx = bisect.bisect_right(self._sorted_keys, h) % len(self._sorted_keys)
        seen: set[str] = set()
        result: List[Node] = []
        for _ in range(len(self._sorted_keys)):
            ring_key = self._sorted_keys[idx % len(self._sorted_keys)]
            node = self._ring[ring_key]
            if node.node_id not in seen:
                seen.add(node.node_id)
                result.append(node)
                if len(result) == count:
                    break
            idx += 1
        return result

    @property
    def node_count(self) -> int:
        return len(self._nodes)

    @property
    def nodes(self) -> List[Node]:
        return list(self._nodes.values())

    @staticmethod
    def _hash(key: str) -> int:
        return int(hashlib.sha256(key.encode()).hexdigest(), 16)
