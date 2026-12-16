"""The IAM check before a tenant erase (LLD ID-38). Pure rules; the call is in infrastructure.

IAM I-17 answers ``404`` for a tenant that is gone and ``200`` for one still there (IAM
``iam-org-membership`` ``docs/swagger/swagger.yaml`` lines 1367 to 1400, commit 881aac5). Only a
``404`` lets the erase run. Anything else, including no answer, never does (a design default the
owner is to confirm, ID-38).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from enum import Enum

CACHE_WAIT_S = 600
"""IAM caches a tenant up to 600 s (``open-items/iam.md`` I4); a ``200`` is asked again after it."""


class Answer(Enum):
    """What one call to I-17 means."""

    GONE = "gone"  # 404: offboarded, hard-deleted or never existed
    PRESENT = "present"  # 200: the tenant is still there, whatever its status
    REFUSE = "refuse"  # 401, 403, 5xx, timeout, anything else


class Decision(Enum):
    """The gate's verdict."""

    PROCEED = "proceed"
    NEVER = "never"  # keep the tenant refused, alert


def classify(status: int | None) -> Answer:
    """``None`` is no answer (timeout or connection error)."""
    if status == 404:
        return Answer.GONE
    if status == 200:
        return Answer.PRESENT
    return Answer.REFUSE


async def should_proceed(
    ask: Callable[[], Awaitable[int | None]],
    sleep: Callable[[float], Awaitable[None]],
    wait_s: float = CACHE_WAIT_S,
) -> Decision:
    """Ask; on ``200`` wait out the cache and ask once more; only ``404`` proceeds."""
    first = classify(await ask())
    if first is Answer.GONE:
        return Decision.PROCEED
    if first is Answer.REFUSE:
        return Decision.NEVER
    await sleep(wait_s)
    return Decision.PROCEED if classify(await ask()) is Answer.GONE else Decision.NEVER
