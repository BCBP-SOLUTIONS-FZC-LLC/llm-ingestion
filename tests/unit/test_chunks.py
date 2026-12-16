"""A4.4: the point id and the payload (LLD 4.5)."""

from __future__ import annotations

import uuid

from ingestion.domain.chunks import (
    EXTRA_PAYLOAD_FIELDS,
    NS_CHUNK,
    PAYLOAD_FIELDS,
    Chunk,
    chunk_id,
    payload,
    point_id,
)

V = uuid.UUID("0190aaaa-bbbb-7ccc-8ddd-eeeeffff0001")


def _chunk(**over: object) -> Chunk:
    base = dict(
        document_version_id=V, chunk_ordinal=3, index_generation=2, collection_id=uuid.uuid4(),
        tenant_id=uuid.uuid4(), tender_id=uuid.uuid4(), document_id=uuid.uuid4(), document_version=1,
        knowledge_level="TENDER", language="en", script_direction="ltr", document_role="spec",
        document_title="t.pdf", text="hello", lane="text", parser_id="p", parser_version="1",
        chunker_version="1", embedding_model_version="m1", profile_version="1",
        profile_ingestion_version="1", language_config_version="1", vector=(0.1, 0.2),
        heading_path=("3 Access", "3.4 Keys"),
    )  # fmt: skip
    return Chunk(**(base | over))  # type: ignore[arg-type]


def test_the_namespace_never_changes() -> None:
    """A change breaks every retry and erase that recomputes ids: pinned here on purpose."""
    assert str(NS_CHUNK) == "6c6c6d2d-696e-4765-8374-2d6368756e6b"
    # golden value, pinned when the formula was first written; it must never move
    assert point_id(V, 3, 2) == "3efbd82e-5feb-5db9-b294-ba20c660b6f1"


def test_the_point_id_is_the_lld_formula_lowercase_and_recomputable() -> None:
    expected = str(uuid.uuid5(NS_CHUNK, f"{V}:3/2"))
    assert point_id(V, 3, 2) == expected == expected.lower()
    assert point_id(V, 3, 2) == point_id(V, 3, 2)


def test_each_part_of_the_formula_changes_the_id() -> None:
    base = point_id(V, 3, 2)
    assert len({base, point_id(V, 4, 2), point_id(V, 3, 3), point_id(uuid.uuid4(), 3, 2)}) == 4


def test_the_collection_is_not_in_the_formula() -> None:
    """A promotion copy keeps each id when generations are equal (LLD 4.5)."""
    a, b = _chunk(collection_id=uuid.uuid4()), _chunk(collection_id=uuid.uuid4())
    assert a.point_id == b.point_id


def test_the_payload_has_the_twenty_fields_then_the_nine_extras() -> None:
    assert len(PAYLOAD_FIELDS) == 20 and len(EXTRA_PAYLOAD_FIELDS) == 9
    p = payload(_chunk())
    assert list(p) == [*PAYLOAD_FIELDS, *EXTRA_PAYLOAD_FIELDS]


def test_the_payload_values() -> None:
    c = _chunk(clause_ref="3.4.1", page_number=7, entity_types=("date",))
    p = payload(c)
    assert p["is_current"] is False and payload(c, is_current=True)["is_current"] is True
    assert p["heading_path"] == "3 Access > 3.4 Keys"
    assert p["chunk_id"] == chunk_id(V, 3) == f"{V}:3"
    assert p["document_version_id"] == str(V)
    assert p["entity_types"] == ["date"] and p["page_number"] == 7
    for k in ("tenant_id", "tender_id", "collection_id", "document_id", "document_version_id"):
        assert p[k] == p[k].lower() and uuid.UUID(p[k])


def test_the_payload_never_carries_a_vector_bbox_or_references() -> None:
    p = payload(_chunk(bbox={"x": 1}, references=("a",)))
    assert not {"vector", "bbox", "references"} & set(p)
