"""
Pure-Python fallback for hash_evict — used when the Cython extension is not compiled.
API-identical to the .pyx module so callers import transparently.
"""

import hashlib
import struct


def fnv1a_hash(key: str) -> int:
    b = key.encode("utf-8")
    return fnv1a_hash_bytes(b)


def fnv1a_hash_bytes(key: bytes) -> int:
    h = 14695981039346656037
    prime = 1099511628211
    for byte in key:
        h ^= byte
        h = (h * prime) & 0xFFFFFFFFFFFFFFFF
    return h


def select_shard(key_hash: int, num_shards: int) -> int:
    return key_hash % num_shards


def eviction_score(freq: int, age_ticks: int) -> int:
    if freq == 0:
        return 0
    f = min(freq, 255)
    age_penalty = age_ticks >> 4
    raw = (f << 8) - age_penalty
    return max(0, min(raw, 0xFFFFFFFF))


def best_eviction_candidate(entries: list) -> int:
    best_idx, best_score = 0, 0xFFFFFFFF
    for i, (freq, age) in enumerate(entries):
        s = eviction_score(freq, age)
        if s < best_score:
            best_score, best_idx = s, i
    return best_idx
