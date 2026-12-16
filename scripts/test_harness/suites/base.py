"""Common dataclasses, status enums, and helpers shared by all test suites."""

from __future__ import annotations

import abc
import re
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Iterable

from ..cluster import ClusterManager


class CaseStatus(str, Enum):
    PASS = "PASS"
    FAIL = "FAIL"
    SKIP = "SKIP"
    ERROR = "ERROR"


@dataclass(frozen=True)
class CaseSpec:
    """Metadata describing a single runnable test case."""

    case_id: str
    suite: str
    description: str
    tags: tuple[str, ...] = ()


@dataclass
class CaseResult:
    """Structured outcome for a single test case."""

    case_id: str
    suite: str
    backend: str
    status: CaseStatus
    duration_s: float
    metrics: dict[str, float] = field(default_factory=dict)
    invariants: dict[str, Any] = field(default_factory=dict)
    details: dict[str, Any] = field(default_factory=dict)
    error: str = ""
    log_path: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "case_id": self.case_id,
            "suite": self.suite,
            "backend": self.backend,
            "status": self.status.value,
            "duration_s": round(self.duration_s, 3),
            "metrics": self.metrics,
            "invariants": self.invariants,
            "details": self.details,
            "error": self.error,
            "log_path": self.log_path,
        }


@dataclass
class SuiteResult:
    """Aggregated outcome for one test suite on one metadata backend."""

    suite: str
    backend: str
    duration_s: float
    cases: list[CaseResult] = field(default_factory=list)

    @property
    def status(self) -> CaseStatus:
        if any(c.status == CaseStatus.ERROR for c in self.cases):
            return CaseStatus.ERROR
        if any(c.status == CaseStatus.FAIL for c in self.cases):
            return CaseStatus.FAIL
        if self.cases and all(c.status == CaseStatus.SKIP for c in self.cases):
            return CaseStatus.SKIP
        return CaseStatus.PASS

    def to_dict(self) -> dict[str, Any]:
        return {
            "suite": self.suite,
            "backend": self.backend,
            "status": self.status.value,
            "duration_s": round(self.duration_s, 3),
            "counts": {
                "total": len(self.cases),
                "pass": sum(1 for c in self.cases if c.status == CaseStatus.PASS),
                "fail": sum(1 for c in self.cases if c.status == CaseStatus.FAIL),
                "error": sum(1 for c in self.cases if c.status == CaseStatus.ERROR),
                "skip": sum(1 for c in self.cases if c.status == CaseStatus.SKIP),
            },
            "cases": [c.to_dict() for c in self.cases],
        }


_DURATION_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*(ns|us|µs|μs|ms|s)\s*$")


def parse_duration_to_ms(token: str) -> float | None:
    """Convert latency strings like ``462us``, ``1.2ms``, ``12.08s`` to milliseconds."""
    tok = token.strip()
    if not tok or tok == "-":
        return None
    m = _DURATION_RE.match(tok)
    if not m:
        return None
    val = float(m.group(1))
    unit = m.group(2)
    if unit == "ns":
        return val / 1_000_000.0
    if unit in ("us", "µs", "μs"):
        return val / 1_000.0
    if unit == "ms":
        return val
    if unit == "s":
        return val * 1_000.0
    return None


class SuiteRunner(abc.ABC):
    """Abstract base class for cluster test suite orchestrators."""

    name: str = ""

    def __init__(
        self,
        cluster: ClusterManager,
        artifacts_dir: Path,
        *,
        duration_scale: float = 1.0,
    ) -> None:
        self.cluster = cluster
        self.artifacts_dir = artifacts_dir
        self.duration_scale = max(0.05, duration_scale)

    @classmethod
    @abc.abstractmethod
    def list_cases(cls) -> list[CaseSpec]:
        """Return all cases supported by this suite."""

    @classmethod
    def required_bins(cls) -> tuple[str, ...]:
        return ("stream-manager", "extent-node", "lsctl")

    @classmethod
    def required_examples(cls) -> tuple[str, ...]:
        return ()

    @classmethod
    def required_benches(cls) -> tuple[tuple[str | None, str], ...]:
        return ()

    def scaled_secs(self, default_secs: int, *, minimum: int = 2) -> int:
        return max(minimum, int(round(default_secs * self.duration_scale)))

    def filter_cases(self, selected: Iterable[str] | None) -> list[CaseSpec]:
        all_specs = self.list_cases()
        if not selected:
            return all_specs
        want = {s.strip().upper() for s in selected if s.strip()}
        matched = [spec for spec in all_specs if spec.case_id.upper() in want]
        unknown = want - {spec.case_id.upper() for spec in matched}
        if unknown:
            valid = ", ".join(s.case_id for s in all_specs)
            raise ValueError(
                f"unknown case(s) {sorted(unknown)} for suite '{self.name}'; valid: {valid}"
            )
        return matched

    @abc.abstractmethod
    def run_case(self, spec: CaseSpec, backend: str) -> CaseResult:
        """Execute one test case on ``backend``."""

    def run(self, backend: str, selected_cases: Iterable[str] | None = None) -> SuiteResult:
        import time

        t0 = time.monotonic()
        specs = self.filter_cases(selected_cases)
        results: list[CaseResult] = []
        for spec in specs:
            results.append(self.run_case(spec, backend))
        return SuiteResult(
            suite=self.name,
            backend=backend,
            duration_s=time.monotonic() - t0,
            cases=results,
        )
