"""Suite registry and base abstractions for Lake Stream cluster test suites."""

from .base import CaseResult, CaseSpec, CaseStatus, SuiteResult, SuiteRunner, parse_duration_to_ms
from .chaos import ChaosSuite
from .density import DensitySuite
from .profiling import ProfilingSuite
from .sla import SlaSuite
from .readiness import ReadinessSuite

SUITE_CLASSES: dict[str, type[SuiteRunner]] = {
    "readiness": ReadinessSuite,
    "sla": SlaSuite,
    "chaos": ChaosSuite,
    "density": DensitySuite,
    "profiling": ProfilingSuite,
}

__all__ = [
    "SUITE_CLASSES",
    "CaseResult",
    "CaseSpec",
    "CaseStatus",
    "ChaosSuite",
    "DensitySuite",
    "ProfilingSuite",
    "SlaSuite",
    "ReadinessSuite",
    "SuiteResult",
    "SuiteRunner",
    "parse_duration_to_ms",
]
