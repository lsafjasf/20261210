"""Active-active cross-cluster conflict arbitration.

Provides a deterministic conflict-arbitration mode for active-active
traffic switching across two write clusters. Concurrent writes to the
same business key are resolved into a single, explainable decision.
"""

from .policy import (
    RULE_VERSION,
    Candidate,
    Decision,
    arbitrate,
)
from .engine import (
    ConflictArbitrationEngine,
    DuplicateWriteIdError,
    CaseSealedError,
    CaseNotFoundError,
)

__all__ = [
    "RULE_VERSION",
    "Candidate",
    "Decision",
    "arbitrate",
    "ConflictArbitrationEngine",
    "DuplicateWriteIdError",
    "CaseSealedError",
    "CaseNotFoundError",
]
