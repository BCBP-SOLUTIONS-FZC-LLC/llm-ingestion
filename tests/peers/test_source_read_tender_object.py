"""A2.3 (the read, not the decrypt) against Tender's known-answer set, uploaded to floci.

The sealed bytes are opaque data here: the test proves the object comes back from S3 byte for byte
by its version, and the stored-length rule (LLD 7.1.4) refuses the set's dropped-part object before
any read while letting the objects of the right length through. The decrypt of these objects is not
tested because Platform's ``platform-encryption`` cannot open them: Tender wrapped their keys with
another binding (``tests/peers/test_tender_object_format.py``, ``docs/open-items/tender.md`` T35).
Needs Tender's folder (``TENDER_TEST_OBJECT_DIR``, with the sealed files); floci stands in for
Platform's S3 (Built only).
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from ingestion.application.source import SourceQuarantine, SourceRef, read_source
from ingestion.domain.reasons import QuarantineReason
from ingestion.infrastructure.storage.s3 import S3Store
from tests import support_tender_object as t
from tests.support_floci import SOURCE_BUCKET

pytestmark = pytest.mark.integration


def folder() -> Path:
    d = os.environ.get("TENDER_TEST_OBJECT_DIR")
    if not d or not (Path(d) / "a.sealed").is_file():
        pytest.fail(
            "TENDER_TEST_OBJECT_DIR must point at the unzipped ingestion-test-object folder"
        )
    return Path(d)


class Collect:
    """Hands the sealed bytes through and verifies nothing: only the read is the subject here."""

    calls = 0

    async def plaintext(self, ref: SourceRef, sealed: AsyncIterator[bytes]) -> AsyncIterator[bytes]:
        self.calls += 1
        async for c in sealed:
            yield c


async def upload(s3: S3Store, o: t.Obj, name: str) -> tuple[SourceRef, bytes]:
    body = (folder() / name).read_bytes()
    key = t.object_key(o)
    version = await s3.put(SOURCE_BUCKET, key, body)
    ref = SourceRef(
        t.TENANT, o.row_id, o.row_id, key, version, o.wrapped_key, o.size_bytes, o.sha256, "c"
    )
    return ref, body


@pytest.mark.parametrize(("o", "name"), [(t.A, "a.sealed"), (t.B, "b.sealed"), (t.C, "c.sealed")])
async def test_tenders_objects_come_back_by_version_byte_for_byte(
    s3: S3Store, o: t.Obj, name: str
) -> None:
    ref, body = await upload(s3, o, name)
    got = b"".join([p async for p in read_source(s3, Collect(), SOURCE_BUCKET, ref)])
    assert got == body


@pytest.mark.parametrize(
    ("name", "passes"),
    [
        ("a-part2-dropped.sealed", False),  # 16 + 116 bytes short: the length rule refuses it
        (
            "a-tampered.sealed",
            True,
        ),  # the right length: only the decrypt (not run on Tender's objects, T35) catches it
        ("a-parts-swapped.sealed", True),
    ],
)
async def test_the_length_rule_refuses_the_dropped_part_before_any_read(
    s3: S3Store, name: str, passes: bool
) -> None:
    ref, body = await upload(s3, t.A, name)
    reader = Collect()
    if passes:
        assert b"".join([p async for p in read_source(s3, reader, SOURCE_BUCKET, ref)]) == body
        return
    with pytest.raises(SourceQuarantine) as e:
        [p async for p in read_source(s3, reader, SOURCE_BUCKET, ref)]
    c = e.value.classified
    assert (c.reason, c.cause) == (QuarantineReason.INPUT_CONTRACT_VIOLATION, "size_mismatch")
    assert reader.calls == 0
