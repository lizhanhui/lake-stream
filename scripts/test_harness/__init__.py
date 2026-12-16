"""Reusable multi-host Python 3 cluster test harness for Lake Stream.

Orchestrates the verification suites documented in ``docs/testing/``
(``sla``, ``chaos``, ``density``, ``profiling``) across arbitrary Linux SSH
topologies using only the Python 3.11+ standard library.
"""

__all__ = ["__version__"]
__version__ = "0.1.0"
