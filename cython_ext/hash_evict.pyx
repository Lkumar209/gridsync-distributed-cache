# cython: language_level=3
# cython: boundscheck=False
# cython: wraparound=False
# cython: cdivision=True
"""
Cython hot-path: fast key hashing and O(1) LRU eviction candidate selection.

These are tight inner loops that get called on every cache operation; moving
them to Cython removes Python object overhead and GIL release is safe because
no Python objects are touched inside the critical sections.
"""

from libc.stdint cimport uint64_t, uint32_t
from libc.string cimport strlen


# ---------------------------------------------------------------------------
# FNV-1a 64-bit hash — branch-free, cache-line friendly for short keys
# ---------------------------------------------------------------------------

cdef uint64_t FNV_OFFSET = 14695981039346656037
cdef uint64_t FNV_PRIME  = 1099511628211


cdef uint64_t _fnv1a_64(const unsigned char* data, Py_ssize_t length) nogil:
    cdef uint64_t h = FNV_OFFSET
    cdef Py_ssize_t i
    for i in range(length):
        h ^= data[i]
        h *= FNV_PRIME
    return h


def fnv1a_hash(str key) -> int:
    """Return 64-bit FNV-1a hash of a UTF-8 encoded key string."""
    cdef bytes b = key.encode("utf-8")
    cdef const unsigned char* buf = b
    cdef uint64_t result
    with nogil:
        result = _fnv1a_64(buf, len(b))
    return result


def fnv1a_hash_bytes(bytes key) -> int:
    """Return 64-bit FNV-1a hash of a raw bytes key."""
    cdef const unsigned char* buf = key
    cdef uint64_t result
    with nogil:
        result = _fnv1a_64(buf, len(key))
    return result


# ---------------------------------------------------------------------------
# Shard selector — maps a hash to one of N shards without Python modulo overhead
# ---------------------------------------------------------------------------

def select_shard(uint64_t key_hash, uint32_t num_shards) -> int:
    """Map a 64-bit hash to a shard index in [0, num_shards)."""
    return <int>(key_hash % num_shards)


# ---------------------------------------------------------------------------
# Eviction scoring — combines recency and frequency (TinyLFU-style sketch)
# ---------------------------------------------------------------------------

cdef uint32_t _score(uint32_t freq, uint64_t age_ticks) nogil:
    """
    Lower score = better eviction candidate.
    Penalises low-frequency items and rewards recency.
    age_ticks: monotonic counter ticks since last access.
    """
    if freq == 0:
        return 0
    # saturate at 255 to fit uint32 arithmetic
    cdef uint32_t f = freq if freq < 256 else 255
    # age decays score: older items score lower
    cdef uint64_t age_penalty = age_ticks >> 4   # divide by 16
    cdef uint64_t raw = (<uint64_t>f << 8) - age_penalty
    return <uint32_t>(raw if raw < 0xFFFFFFFF else 0xFFFFFFFF)


def eviction_score(unsigned int freq, unsigned long long age_ticks) -> int:
    """Return eviction score; lower means evict sooner."""
    cdef uint32_t s
    with nogil:
        s = _score(<uint32_t>freq, <uint64_t>age_ticks)
    return s


def best_eviction_candidate(list entries) -> int:
    """
    Given a list of (freq, age_ticks) tuples, return the index of the best
    eviction candidate (lowest score).
    """
    cdef int best_idx = 0
    cdef uint32_t best_score = 0xFFFFFFFF
    cdef uint32_t s
    cdef unsigned int freq
    cdef unsigned long long age
    cdef int i

    for i, (freq, age) in enumerate(entries):
        s = _score(<uint32_t>freq, <uint64_t>age)
        if s < best_score:
            best_score = s
            best_idx = i

    return best_idx
