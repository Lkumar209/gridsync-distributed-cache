"""Unit tests for SegmentedLRU and CoalescingCache."""

import asyncio
import time

import pytest

from gridsync.core.lru import CoalescingCache, SegmentedLRU


class TestSegmentedLRU:
    def test_basic_put_get(self):
        slru = SegmentedLRU(100)
        slru.put("k1", b"v1")
        entry = slru.get("k1")
        assert entry is not None
        assert entry.value == b"v1"

    def test_miss_returns_none(self):
        slru = SegmentedLRU(100)
        assert slru.get("missing") is None

    def test_promotion_to_protected(self):
        slru = SegmentedLRU(10)
        slru.put("k1", b"v1")
        assert "k1" in slru._probation
        slru.get("k1")   # hit in probation → promote
        assert "k1" in slru._protected
        assert "k1" not in slru._probation

    def test_eviction_respects_capacity(self):
        slru = SegmentedLRU(5)
        for i in range(10):
            slru.put(f"k{i}", b"v")
        assert slru.size <= 5

    def test_delete(self):
        slru = SegmentedLRU(100)
        slru.put("k1", b"v1")
        assert slru.delete("k1") is True
        assert slru.get("k1") is None
        assert slru.delete("k1") is False

    def test_ttl_expiry(self):
        slru = SegmentedLRU(100)
        slru.put("k1", b"v1", ttl_seconds=0.01)
        assert slru.get("k1") is not None
        time.sleep(0.02)
        assert slru.get("k1") is None

    def test_hit_rate_tracking(self):
        slru = SegmentedLRU(100)
        slru.put("k1", b"v1")
        slru.get("k1")
        slru.get("missing")
        stats = slru.stats
        assert stats["hits"] == 1
        assert stats["misses"] == 1
        assert stats["hit_rate"] == pytest.approx(0.5)

    def test_protected_demotion_on_overflow(self):
        # Protected cap = 2 (80% of 3 → 2), probation = 1
        slru = SegmentedLRU(3, protected_ratio=0.67)
        for k in ("a", "b", "c"):
            slru.put(k, b"v")
        # promote all three — third should cause demotion
        for k in ("a", "b", "c"):
            slru.get(k)
        assert len(slru._protected) <= slru._protected_cap

    def test_clear(self):
        slru = SegmentedLRU(100)
        slru.put("k1", b"v1")
        slru.clear()
        assert slru.size == 0

    def test_evict_expired_batch(self):
        slru = SegmentedLRU(100)
        slru.put("short", b"v", ttl_seconds=0.01)
        slru.put("long", b"v", ttl_seconds=9999)
        time.sleep(0.02)
        removed = slru.evict_expired()
        assert removed == 1
        assert slru.get("long") is not None


class TestCoalescingCache:
    def test_basic_put_get(self):
        async def run():
            c = CoalescingCache(100)
            c.put("k", b"hello")
            v = await c.get("k")
            assert v == b"hello"
        asyncio.run(run())

    def test_coalescing_calls_loader_once(self):
        call_count = 0

        async def loader(key: str) -> bytes:
            nonlocal call_count
            call_count += 1
            await asyncio.sleep(0.01)
            return b"loaded"

        async def run():
            c = CoalescingCache(100)
            results = await asyncio.gather(
                c.get_or_load("k", loader),
                c.get_or_load("k", loader),
                c.get_or_load("k", loader),
            )
            assert all(r == b"loaded" for r in results)
            assert call_count == 1

        asyncio.run(run())

    def test_delete(self):
        async def run():
            c = CoalescingCache(100)
            c.put("k", b"v")
            assert c.delete("k") is True
            assert await c.get("k") is None
        asyncio.run(run())
