"""
Segmented LRU cache with hot-key skew mitigation.

Two segments: a protected (frequently accessed) segment and a probationary
segment. New entries enter probation; a hit in probation promotes to protected.
This prevents hot-key churn by isolating promoted entries from cold eviction.
"""

from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any, Optional


@dataclass
class CacheEntry:
    key: str
    value: bytes
    ttl: float           # absolute expiry epoch seconds; 0 = no expiry
    size: int = 0
    hits: int = 0
    created_at: float = field(default_factory=time.monotonic)

    def is_expired(self) -> bool:
        return self.ttl > 0 and time.monotonic() > self.ttl


class SegmentedLRU:
    """
    Two-segment LRU (SLRU) for hot-key skew mitigation.

    protected_ratio controls what fraction of capacity is reserved for the
    hot segment. Items hit in probation are promoted; evicted items from
    protected spill to probation before final eviction.
    """

    def __init__(self, capacity: int, protected_ratio: float = 0.8):
        if not 0 < protected_ratio < 1:
            raise ValueError("protected_ratio must be between 0 and 1")
        self.capacity = capacity
        self._protected_cap = max(1, int(capacity * protected_ratio))
        self._probation_cap = max(1, capacity - self._protected_cap)

        self._protected: OrderedDict[str, CacheEntry] = OrderedDict()
        self._probation: OrderedDict[str, CacheEntry] = OrderedDict()

        self._hits = 0
        self._misses = 0
        self._evictions = 0

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get(self, key: str) -> Optional[CacheEntry]:
        if key in self._protected:
            entry = self._protected[key]
            if entry.is_expired():
                del self._protected[key]
                self._misses += 1
                return None
            self._protected.move_to_end(key)
            entry.hits += 1
            self._hits += 1
            return entry

        if key in self._probation:
            entry = self._probation.pop(key)
            if entry.is_expired():
                self._misses += 1
                return None
            entry.hits += 1
            self._hits += 1
            self._promote(key, entry)
            return entry

        self._misses += 1
        return None

    def put(self, key: str, value: bytes, ttl_seconds: float = 0) -> None:
        expiry = (time.monotonic() + ttl_seconds) if ttl_seconds > 0 else 0
        entry = CacheEntry(key=key, value=value, ttl=expiry, size=len(value))

        if key in self._protected:
            self._protected[key] = entry
            self._protected.move_to_end(key)
            return

        if key in self._probation:
            self._probation.pop(key)

        self._probation[key] = entry
        self._probation.move_to_end(key)
        self._enforce_probation_limit()

    def delete(self, key: str) -> bool:
        if key in self._protected:
            del self._protected[key]
            return True
        if key in self._probation:
            del self._probation[key]
            return True
        return False
    
    def get_many(self, keys: list[str]) -> dict[str, CacheEntry]:
        return {k: entry for k in keys if (entry := self.get(k)) is not None}

    def put_many(self, items: dict[str, bytes], ttl_seconds: float = 0) -> None:
        for key, value in items.items():
            self.put(key, value, ttl_seconds)


    def clear(self) -> None:
        self._protected.clear()
        self._probation.clear()

    def evict_expired(self) -> int:
        removed = 0
        for d in (self._protected, self._probation):
            expired = [k for k, v in d.items() if v.is_expired()]
            for k in expired:
                del d[k]
                removed += 1
        self._evictions += removed
        return removed

    # ------------------------------------------------------------------
    # Stats
    # ------------------------------------------------------------------

    @property
    def size(self) -> int:
        return len(self._protected) + len(self._probation)
    @property
    def __len__(self) -> int:
        return self.size

    @property
    def stats(self) -> dict:
        total = self._hits + self._misses
        return {
            "capacity": self.capacity,
            "size": self.size,
            "byte_size": sum(e.size for e in self._protected.values()) + sum(e.size for e in self._probation.values()),
            "protected": len(self._protected),
            "probation": len(self._probation),
            "hits": self._hits,
            "misses": self._misses,
            "hit_rate": self._hits / total if total else 0.0,
            "evictions": self._evictions,
        }


    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _promote(self, key: str, entry: CacheEntry) -> None:
        if len(self._protected) >= self._protected_cap:
            # Demote LRU end of protected back to probation
            demoted_key, demoted_entry = self._protected.popitem(last=False)
            self._probation[demoted_key] = demoted_entry
            self._probation.move_to_end(demoted_key)
            self._enforce_probation_limit()
        self._protected[key] = entry
        self._protected.move_to_end(key)

    def _enforce_probation_limit(self) -> None:
        while len(self._probation) > self._probation_cap:
            self._probation.popitem(last=False)
            self._evictions += 1


class CoalescingCache:
    """
    Wraps SegmentedLRU with request coalescing: concurrent fetches for the
    same missing key share a single in-flight asyncio Future instead of
    each triggering a separate backend lookup.
    """

    def __init__(self, capacity: int, protected_ratio: float = 0.8):
        self._slru = SegmentedLRU(capacity, protected_ratio)
        self._in_flight: dict[str, asyncio.Future] = {}
        self._lock = asyncio.Lock()

    async def get(self, key: str) -> Optional[bytes]:
        entry = self._slru.get(key)
        if entry is not None:
            return entry.value
        return None

    async def get_or_load(
        self,
        key: str,
        loader,
        ttl_seconds: float = 0,
    ) -> bytes:
        """
        Return cached value or coalesce concurrent callers behind a single
        loader coroutine. `loader` is called with `key` and must return bytes.
        """
        entry = self._slru.get(key)
        if entry is not None:
            return entry.value

        async with self._lock:
            # Re-check after acquiring lock (may have been populated)
            entry = self._slru.get(key)
            if entry is not None:
                return entry.value

            if key in self._in_flight:
                fut = self._in_flight[key]
            else:
                fut = asyncio.get_event_loop().create_future()
                self._in_flight[key] = fut

        if not fut.done():
            try:
                value: bytes = await loader(key)
                self._slru.put(key, value, ttl_seconds)
                fut.set_result(value)
            except Exception as exc:
                fut.set_exception(exc)
                raise
            finally:
                self._in_flight.pop(key, None)

        return await asyncio.shield(fut)

    def put(self, key: str, value: bytes, ttl_seconds: float = 0) -> None:
        self._slru.put(key, value, ttl_seconds)

    def delete(self, key: str) -> bool:
        return self._slru.delete(key)

    def clear(self) -> None:
        self._slru.clear()

    @property
    def stats(self) -> dict:
        return self._slru.stats

    async def evict_expired_loop(self, interval: float = 30.0) -> None:
        """Background task: periodically sweep expired entries."""
        while True:
            await asyncio.sleep(interval)
            self._slru.evict_expired()
