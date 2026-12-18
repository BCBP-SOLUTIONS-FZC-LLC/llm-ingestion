"""Error classes of the engine (LLD 9.2). The workflow maps each to a retry policy."""

from __future__ import annotations


class Hold(Exception):  # noqa: N818  (the LLD's name)
    """A dependency is down or busy; the workflow waits and starts a fresh attempt (WK-2)."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class Quarantine(Exception):  # noqa: N818  (the LLD's name)
    """The document or the contract is bad; carries the reason, stage and cause of LLD 22.2."""

    def __init__(self, reason: str, stage: str, cause: str | None = None) -> None:
        super().__init__(f"{reason}/{stage}/{cause}")
        self.reason, self.stage, self.cause = reason, stage, cause


class Cancelled(Exception):  # noqa: N818  (the LLD's name)
    """A purge or supersede asked the work to stop. Not a failure."""


class Gone(Exception):  # noqa: N818  (EA-6, the LLD's name)
    """The version, tender or tenant is purged, superseded or under erase; the workflow ends."""


class Interrupted(Exception):  # noqa: N818  (EA-9: the LLD's name)
    """A stop was asked at a page or batch boundary. Retryable: the next attempt resumes (17.3)."""
