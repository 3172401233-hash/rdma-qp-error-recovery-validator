"""RDMA QP error-recovery validator.

A zero-dependency executable reference model for generation-fenced QP recovery,
memory-registration version/tenant binding, completion correlation, queue
reconciliation and bounded resource accounting.
"""

from .guard import SafeRdmaGuard, CompletionDecision
from .models import ErrorCode, Limits, MemoryRef, RemoteIdentity, WorkRequest
from .performance import evaluate_slo, run_guard_benchmark
from .recovery import RecoveryCoordinator
from .scenario import DEFAULT_SEED, run_acceptance

__version__ = "1.0.0"

__all__ = [
    "DEFAULT_SEED",
    "CompletionDecision",
    "ErrorCode",
    "Limits",
    "MemoryRef",
    "RecoveryCoordinator",
    "RemoteIdentity",
    "SafeRdmaGuard",
    "WorkRequest",
    "evaluate_slo",
    "run_acceptance",
    "run_guard_benchmark",
    "__version__",
]
