"""
Import shim: try the compiled Cython extension first, fall back to pure Python.
All callers should `from cython_ext.loader import hash_evict`.
"""

try:
    from cython_ext import hash_evict  # compiled .so
except ImportError:
    from cython_ext import hash_evict_py as hash_evict  # type: ignore

__all__ = ["hash_evict"]
