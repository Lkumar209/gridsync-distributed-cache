"""Build Cython extensions. Run: python setup.py build_ext --inplace"""

from setuptools import setup, Extension

try:
    from Cython.Build import cythonize
    extensions = cythonize(
        [Extension("cython_ext.hash_evict", ["cython_ext/hash_evict.pyx"])],
        compiler_directives={"language_level": "3"},
    )
except ImportError:
    # Cython not installed — skip native extension; pure-Python fallback is used
    extensions = []

setup(ext_modules=extensions)
