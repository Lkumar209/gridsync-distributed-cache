"""Tests for Cython/Python hot-path hash & eviction utilities."""

import pytest
from cython_ext.hash_evict_py import (
    best_eviction_candidate,
    eviction_score,
    fnv1a_hash,
    fnv1a_hash_bytes,
    select_shard,
)


class TestFNV1aHash:
    def test_deterministic(self):
        assert fnv1a_hash("hello") == fnv1a_hash("hello")

    def test_different_keys_differ(self):
        assert fnv1a_hash("key:1") != fnv1a_hash("key:2")

    def test_bytes_and_str_agree(self):
        assert fnv1a_hash("gridsync") == fnv1a_hash_bytes(b"gridsync")

    def test_known_value(self):
        # FNV-1a 64-bit of "hello" — reference value
        assert fnv1a_hash("hello") == 11831194018420276491

    def test_empty_string(self):
        h = fnv1a_hash("")
        assert isinstance(h, int)


class TestSelectShard:
    def test_in_range(self):
        for _ in range(1000):
            import random
            h = random.getrandbits(64)
            s = select_shard(h, 8)
            assert 0 <= s < 8

    def test_distribution(self):
        counts = [0] * 8
        for i in range(8000):
            h = fnv1a_hash(f"key:{i}")
            counts[select_shard(h, 8)] += 1
        # Each shard should get roughly 1000 ± 300 keys
        for c in counts:
            assert 700 <= c <= 1300, f"Shard imbalance: {counts}"


class TestEvictionScore:
    def test_zero_freq_scores_zero(self):
        assert eviction_score(0, 100) == 0

    def test_higher_freq_scores_higher(self):
        assert eviction_score(10, 0) > eviction_score(1, 0)

    def test_older_item_scores_lower(self):
        # Same frequency, older (larger age) should score lower → evict sooner
        assert eviction_score(5, 1000) < eviction_score(5, 0)

    def test_best_candidate_picks_lowest(self):
        entries = [(10, 0), (1, 1000), (5, 100)]
        # (1, 1000) is low-freq and old → should be best eviction candidate
        idx = best_eviction_candidate(entries)
        assert idx == 1
