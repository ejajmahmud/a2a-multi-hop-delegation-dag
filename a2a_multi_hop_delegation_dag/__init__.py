"""A2A Multi-Hop Delegation DAG: depth/fanout limits, deadline budget propagation, and cycle detection."""
from .core import (
    DeadlineBudgetError,
    DelegationCycleError,
    DelegationDagTracker,
    DelegationError,
    DelegationLimitError,
    DelegationNode,
    DelegationPolicy,
    SubtreeSummary,
)

__version__ = "0.1.0"
__all__ = [
    "DeadlineBudgetError",
    "DelegationCycleError",
    "DelegationDagTracker",
    "DelegationError",
    "DelegationLimitError",
    "DelegationNode",
    "DelegationPolicy",
    "SubtreeSummary",
]
