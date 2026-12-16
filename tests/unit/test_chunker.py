"""A3.4: rules CH-1 to CH-10. The counter is whitespace words, a test input standing for the model's
own tokenizer, which is injected in production (CH-4); so this is built, not proven on the real one."""

from __future__ import annotations

import uuid

import pytest

from ingestion.domain.chunker import Block, NoUsableText, chunk, prefix

CID = uuid.UUID(int=7)


def words(text: str) -> int:
    return len(text.split())


def cut(blocks, cap=60, **kw):  # type: ignore[no-untyped-def]
    return chunk(blocks, title="Doc", collection_id=CID, cap=cap, count=words, **kw)


H1, H2 = Block("heading", "Scope", 1), Block("heading", "Payment", 1)
LONG = "This clause sets the payment terms for the contractor in full detail. " * 3


def test_ch2_a_chunk_never_spans_two_headings_and_the_heading_stays_with_its_prose() -> None:
    out = cut([H1, Block("paragraph", LONG), H2, Block("paragraph", LONG)])
    assert [p.heading_path for p in out] == [("Scope",), ("Payment",)]
    assert out[0].text.startswith("Scope") and out[1].text.startswith("Payment")


def test_ch2_heading_and_prose_stay_together_across_a_page_break() -> None:
    out = cut([H1, Block("paragraph", LONG, page=1), Block("paragraph", LONG, page=2)], cap=200)
    assert len(out) == 1 and out[0].page_number == 1 and "Scope" in out[0].text


def test_ch3_a_clause_is_one_unit_and_a_table_is_never_merged_with_prose() -> None:
    t = Block("table", rows=(("Item", "Qty"), ("Pipe", "10"), ("Valve", "4")), clause_ref="4.1")
    out = cut(
        [
            H1,
            Block("clause", LONG, clause_ref="3.1"),
            Block("clause", LONG, clause_ref="3.2"),
            t,
            Block("paragraph", LONG),
        ],
        cap=200,
    )
    assert [p.clause_ref for p in out] == ["3.1", "3.2", "4.1", None]
    assert [p.is_table for p in out] == [False, False, True, False]


def test_ch3_the_header_row_repeats_on_each_row_piece() -> None:
    rows = (("Item", "Qty"), *[(f"part{i}", str(i)) for i in range(40)])
    out = cut([Block("table", rows=rows)], cap=30)
    assert len(out) > 1
    assert all(p.text.splitlines()[0] == "Item\tQty" and p.is_table for p in out)
    body = [ln for p in out for ln in p.text.splitlines()[1:]]
    assert body == [f"part{i}\t{i}" for i in range(40)], "no row lost or repeated"


def sentences(text: str) -> list[str]:
    return [s for s in text.split(". ") if s]


def test_ch4_ch6_a_forced_cut_keeps_the_cap_with_exactly_one_sentence_of_overlap() -> None:
    para = " ".join(f"Sentence number {i} is here." for i in range(30))
    out = cut([Block("paragraph", para)], cap=40)
    assert len(out) > 2
    head = prefix("Doc", (), None, CID)
    for p in out:
        assert words(head + "\n" + p.text) <= 40
    for a, b in zip(out, out[1:], strict=False):
        last = a.text.split(". ")[-1]  # a's last full sentence
        assert b.text.startswith(last), (last, b.text[:40])
        assert b.text.count(last) == 1 and not b.text.startswith(last + ". " + last)
    assert " ".join(p.text for p in out).count("Sentence number 0 ") == 1


def test_ch6_no_overlap_at_a_paragraph_boundary() -> None:
    p1 = " ".join(f"Alpha {i} here." for i in range(8))
    p2 = " ".join(f"Beta {i} here." for i in range(8))
    out = cut([Block("paragraph", p1), Block("paragraph", p2)], cap=34)
    assert len(out) >= 2
    joined = "\n".join(p.text for p in out)
    for i in range(8):
        assert joined.count(f"Alpha {i} here.") == 1 and joined.count(f"Beta {i} here.") == 1, i


def test_ch4_one_sentence_over_the_cap_is_cut_at_words_never_past_the_cap() -> None:
    out = cut([Block("paragraph", "word " * 200)], cap=50)
    head = prefix("Doc", (), None, CID)
    assert len(out) > 1 and all(words(head + "\n" + p.text) <= 50 for p in out)


def test_ch5_a_short_chunk_merges_into_a_neighbour_and_is_never_dropped() -> None:
    items = [Block("paragraph", f"item {i}") for i in range(5)]
    out = cut([H1, *items])
    text = "\n".join(p.text for p in out)
    assert all(f"item {i}" in text for i in range(5)), "no short item lost (HLD line 1090)"
    short = cut([Block("paragraph", "alone")])
    assert [p.text for p in short] == ["alone"], "a lone short chunk is kept"


def test_ch5_a_short_chunk_does_not_merge_across_a_different_heading_or_clause() -> None:
    out = cut([H1, Block("paragraph", "tiny"), H2, Block("paragraph", "small")])
    assert [p.heading_path for p in out] == [("Scope",), ("Payment",)]
    out = cut([Block("clause", "tiny", clause_ref="1"), Block("clause", "small", clause_ref="2")])
    assert [p.clause_ref for p in out] == ["1", "2"]


def test_ch7_exact_duplicates_go_and_near_duplicates_stay() -> None:
    a = Block("clause", LONG, clause_ref="1")
    near = Block("clause", LONG + "extra", clause_ref="1")
    assert len(cut([a, a], cap=200)) == 1
    assert len(cut([a, near], cap=200)) == 2
    assert len(cut([a, Block("clause", LONG, clause_ref="2")], cap=200)) == 2, (
        "clause is in the key"
    )


def test_ch8_same_input_gives_the_same_bytes() -> None:
    blocks = [H1, Block("paragraph", LONG), H2, Block("table", rows=(("a", "b"), ("1", "2")))]
    assert cut(blocks) == cut(list(blocks))


def test_ch10_prefix_order_is_title_heading_clause_collection_and_is_not_in_the_chunk() -> None:
    p = prefix("Doc", ("A", "B"), "3.1", CID)
    assert p.split("\n") == ["Doc", "A > B", "3.1", str(CID)]
    assert "Doc" not in cut([Block("paragraph", LONG)])[0].text


def test_ch2_a_heading_with_no_prose_does_not_lead_the_next_headings_chunk() -> None:
    out = cut([Block("heading", "A", 1), Block("heading", "B", 1), Block("paragraph", LONG)])
    assert len(out) == 1 and out[0].heading_path == ("B",)
    assert out[0].text.startswith("B") and "A" not in out[0].text.split("\n")[0]


def test_a_nested_heading_path_and_a_skipped_level() -> None:
    out = cut([Block("heading", "A", 1), Block("heading", "B", 2), Block("paragraph", LONG)])
    assert out[0].heading_path == ("A", "B")
    out = cut([Block("heading", "C", 3), Block("paragraph", LONG)])
    assert out[0].heading_path == ("", "", "C")


def test_no_usable_text_is_refused() -> None:
    with pytest.raises(NoUsableText):
        cut([Block("paragraph", "   "), Block("heading", "", 1)])
    with pytest.raises(NoUsableText):
        cut([])


def test_ch3_a_table_with_no_rows_makes_no_chunk() -> None:
    out = cut([Block("table", "", rows=[]), Block("paragraph", "real text here")])
    assert [p.text for p in out] == ["real text here"]


def test_ch6_the_overlap_is_dropped_when_it_would_break_the_cap() -> None:
    """Two sentences fill a chunk; the third is so long that overlap plus it would pass the cap."""
    text = (
        "One two three. Four five six. " + "seven eight nine ten eleven twelve thirteen fourteen."
    )
    out = cut([Block("paragraph", text)], cap=10)
    assert [p.text for p in out] == [
        "One two three. Four five six.",
        "seven eight nine ten eleven twelve thirteen fourteen.",
    ]
    assert all(len(p.text.split()) <= 10 for p in out)


def test_ch5_a_short_chunk_joins_the_one_before_it_when_it_fits() -> None:
    long_clause = "A clause that is longer than the floor so it is not itself short: " + "x" * 30
    out = cut(
        [Block("clause", long_clause, clause_ref="1"), Block("clause", "tiny", clause_ref="1")]
    )
    assert len(out) == 1 and out[0].text.endswith("\ntiny")


def test_ch5_two_short_chunks_of_one_clause_join() -> None:
    out = cut(
        [Block("clause", "short one", clause_ref="1"), Block("clause", "short two", clause_ref="1")]
    )
    assert [p.text for p in out] == ["short one\nshort two"]
