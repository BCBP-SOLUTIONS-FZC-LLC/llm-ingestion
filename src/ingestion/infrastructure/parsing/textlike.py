"""Lane A for plain text, Markdown and HTML: the standard library only (PROVISIONAL, tracker 4b).

HTML is read with ``html.parser``: headings, paragraphs, list items and tables; ``script``,
``style`` and the rest of ``head`` are dropped. No network, no external entity, nothing is run.
Runs only in the sandbox child.
"""

from __future__ import annotations

from html.parser import HTMLParser

from ingestion.domain.blocks import paragraph_blocks, text_blocks
from ingestion.domain.ir import IrBlock, IrPage
from ingestion.domain.textstruct import ClauseTracker
from ingestion.infrastructure.parsing.common import Options, ReadError, clean, page_of

PARSER_ID = "stdlib-text"
PARSER_VERSION = "1"  # this module's own reader; bump with any change to what it outputs


def _decode(data: bytes) -> str:
    for enc in ("utf-8-sig", "utf-16"):
        try:
            return data.decode(enc)
        except UnicodeError:
            continue
    raise ReadError("corrupt_file")


def read_text(data: bytes, opts: Options, *, markdown: bool) -> list[IrPage]:
    """One page with no number."""
    blocks = text_blocks(_decode(data), markdown=markdown)
    return [page_of(None, "A", "T1", PARSER_ID, PARSER_VERSION, blocks,
                    reason=None if blocks else "no_text")]  # fmt: skip


class _Html(HTMLParser):
    SKIP = {"script", "style", "head", "template", "noscript"}
    BREAK = {"p", "div", "li", "br", "tr", "section", "article", "blockquote", "pre"}

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.blocks: list[IrBlock] = []
        self.skip = 0
        self.buf: list[str] = []
        self.heading: int | None = None
        self.table: list[list[str]] | None = None
        self.cell: list[str] | None = None
        self.tracker = ClauseTracker()

    def _flush(self) -> None:
        text = clean(" ".join(self.buf))
        self.buf.clear()
        if not text:
            return
        if self.heading:
            self.blocks.append(IrBlock("heading", text, self.heading))
            self.tracker.feed(text)
        else:
            self.blocks.extend(paragraph_blocks([text], self.tracker))

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in self.SKIP:
            self.skip += 1
        elif tag in ("h1", "h2", "h3", "h4", "h5", "h6"):
            self._flush()
            self.heading = int(tag[1])
        elif tag == "table":
            self._flush()
            self.table = []
        elif tag == "tr" and self.table is not None:
            self.table.append([])
        elif tag in ("td", "th") and self.table is not None:
            self.cell = []
        elif tag in self.BREAK:
            self._flush()

    def handle_endtag(self, tag: str) -> None:
        if tag in self.SKIP and self.skip:
            self.skip -= 1
        elif tag in ("h1", "h2", "h3", "h4", "h5", "h6"):
            self._flush()
            self.heading = None
        elif tag in ("td", "th") and self.table is not None and self.cell is not None:
            if not self.table:
                self.table.append([])
            self.table[-1].append(clean(" ".join(self.cell)))
            self.cell = None
        elif tag == "table" and self.table is not None:
            rows = tuple(tuple(r) for r in self.table if any(r))
            if rows:
                self.blocks.append(IrBlock("table", rows=rows))
            self.table = None
        elif tag in self.BREAK:
            self._flush()

    def handle_data(self, data: str) -> None:
        if self.skip:
            return
        (self.cell if self.cell is not None else self.buf).append(data)


def read_html(data: bytes, opts: Options) -> list[IrPage]:
    """One page with no number."""
    p = _Html()
    try:
        p.feed(_decode(data))
        p.close()
    except (AssertionError, ValueError) as exc:  # html.parser raises on some broken input
        raise ReadError("corrupt_file") from exc
    p._flush()
    return [page_of(None, "A", "T1", PARSER_ID, PARSER_VERSION, p.blocks,
                    reason=None if p.blocks else "no_text")]  # fmt: skip
