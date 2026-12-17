"""A6.5: every answer row of ID-38. The ``ask`` callables are test inputs to a pure rule. The route
is checked against IAM's own swagger in ``tests/peers/test_iam_swagger.py``. The HTTP client itself
is not exercised against IAM: not verified, and not proven on a real IAM."""

from __future__ import annotations

import pytest

from ingestion.domain.iam_gate import Answer, Decision, classify, should_proceed


def seq(*answers: int | None):  # type: ignore[no-untyped-def]
    calls: list[int | None] = list(answers)
    waited: list[float] = []

    async def ask() -> int | None:
        return calls.pop(0)

    async def sleep(s: float) -> None:
        waited.append(s)

    return ask, sleep, waited, calls


@pytest.mark.parametrize(
    ("status", "answer"),
    [(404, Answer.GONE), (200, Answer.PRESENT)]
    + [(s, Answer.REFUSE) for s in (None, 400, 401, 403, 409, 429, 500, 502, 503, 504)],
)
def test_classify(status: int | None, answer: Answer) -> None:
    assert classify(status) is answer


async def test_404_proceeds_at_once_without_waiting() -> None:
    ask, sleep, waited, left = seq(404)
    assert await should_proceed(ask, sleep) is Decision.PROCEED and waited == [] and left == []


async def test_200_waits_600_seconds_and_asks_once_more() -> None:
    ask, sleep, waited, _ = seq(200, 404)
    assert await should_proceed(ask, sleep) is Decision.PROCEED and waited == [600]
    ask, sleep, waited, left = seq(200, 200)
    assert await should_proceed(ask, sleep) is Decision.NEVER and waited == [600]
    ask, sleep, _, _ = seq(200, 503)
    assert await should_proceed(ask, sleep) is Decision.NEVER, "the second answer must be a 404"


@pytest.mark.parametrize("status", [None, 401, 403, 500, 503])
async def test_anything_else_never_proceeds_and_is_not_retried(status: int | None) -> None:
    ask, sleep, waited, left = seq(status, 404)
    assert await should_proceed(ask, sleep) is Decision.NEVER
    assert waited == [] and left == [404], "no second call after a refusal"
