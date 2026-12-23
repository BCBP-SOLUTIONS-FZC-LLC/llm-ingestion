"""Lane A for Word: read natively, never converted to PDF (LLD 7.3, cascade step 2).

PROVISIONAL (tracker 4b): the standard library alone (``zipfile`` and ``xml.etree``). python-docx
was left out on purpose: it needs ``lxml``, whose wheels bundle an LGPL library (iconv), and it
cannot give a clause its number, which Word computes from the numbering definitions: this reader
reads ``numbering.xml`` and the styles and builds "14.2" and "(b)" itself (PC-1). Heading styles,
tables (header row first) and the order of paragraphs and tables are kept. Headers, footers and
footnotes live in other parts and are not read (PC-4). Runs only in the sandbox child.
"""

from __future__ import annotations

import re
import zipfile
from xml.etree import ElementTree as ET

from ingestion.domain.ir import IrBlock, IrPage
from ingestion.domain.textstruct import ClauseTracker
from ingestion.infrastructure.parsing.common import Options, ReadError, clean, page_of

W = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"
PARSER_ID = "ooxml-docx"
PARSER_VERSION = "1"  # this module's own reader; bump with any change to what it outputs
MAX_PART_BYTES = 256 * 1024 * 1024  # one XML part, uncompressed: the sandbox caps the rest


def _part(zf: zipfile.ZipFile, name: str) -> ET.Element | None:
    try:
        with zf.open(name) as fh:
            raw = fh.read(MAX_PART_BYTES + 1)
    except KeyError:
        return None
    if len(raw) > MAX_PART_BYTES:
        raise ReadError("decompressed_bytes")
    try:
        return ET.fromstring(raw)
    except ET.ParseError:
        raise ReadError("corrupt_file") from None


def _val(el: ET.Element | None, name: str = "val") -> str | None:
    return None if el is None else el.get(W + name)


def _text(p: ET.Element) -> str:
    out: list[str] = []
    for el in p.iter():
        if el.tag == W + "t":
            out.append(el.text or "")
        elif el.tag == W + "tab":
            out.append(" ")
        elif el.tag in (W + "br", W + "cr"):
            out.append(" ")
    return clean("".join(out))


class _Styles:
    """Style names, heading levels and the numbering a style carries (through ``basedOn``)."""

    def __init__(self, root: ET.Element | None) -> None:
        self.name: dict[str, str] = {}
        self.based: dict[str, str] = {}
        self.num: dict[str, tuple[str | None, str | None]] = {}
        self.outline: dict[str, int] = {}
        for st in [] if root is None else root.iter(W + "style"):
            sid = st.get(W + "styleId")
            if not sid:
                continue
            self.name[sid] = _val(st.find(W + "name")) or sid
            if (b := _val(st.find(W + "basedOn"))) is not None:
                self.based[sid] = b
            ppr = st.find(W + "pPr")
            if ppr is not None:
                np_ = ppr.find(W + "numPr")
                if np_ is not None:
                    self.num[sid] = (_val(np_.find(W + "numId")), _val(np_.find(W + "ilvl")))
                if (o := _val(ppr.find(W + "outlineLvl"))) is not None and o.isdigit():
                    self.outline[sid] = int(o)

    def chain(self, sid: str | None) -> list[str]:
        out: list[str] = []
        while sid and sid not in out and len(out) < 20:
            out.append(sid)
            sid = self.based.get(sid)
        return out

    def numbering(self, sid: str | None) -> tuple[str | None, str | None]:
        num = ilvl = None
        for s in self.chain(sid):  # the nearest definition of each wins
            n, lv = self.num.get(s, (None, None))
            num, ilvl = num or n, ilvl or lv
        return num, ilvl

    def heading_level(self, sid: str | None) -> int | None:
        for s in self.chain(sid):
            nm = self.name.get(s, s).lower()
            if m := re.fullmatch(r"heading\s*(\d)", nm):
                return int(m[1])
            if "heading" in nm or "title" == nm:
                d = re.search(r"(\d)", nm)
                return int(d[1]) if d else 1
            if s in self.outline:
                return min(self.outline[s] + 1, 6)
        return None


_ROMAN = (("m", 1000), ("cm", 900), ("d", 500), ("cd", 400), ("c", 100), ("xc", 90), ("l", 50),
          ("xl", 40), ("x", 10), ("ix", 9), ("v", 5), ("iv", 4), ("i", 1))  # fmt: skip


def _fmt(n: int, kind: str) -> str:
    if kind == "lowerLetter":
        return chr(ord("a") + (n - 1) % 26) * (1 + (n - 1) // 26)
    if kind == "upperLetter":
        return chr(ord("A") + (n - 1) % 26) * (1 + (n - 1) // 26)
    if kind in ("lowerRoman", "upperRoman"):
        out, left = "", n
        for sym, val in _ROMAN:
            while left >= val:
                out, left = out + sym, left - val
        return out.upper() if kind == "upperRoman" else out
    if kind == "decimalZero":
        return f"{n:02d}"
    return str(n)  # decimal, and anything this reader does not know, counts in decimals


class _Numbering:
    """Counters per abstract numbering definition; a paragraph's label is built from them."""

    def __init__(self, root: ET.Element | None) -> None:
        self.levels: dict[
            str, dict[int, tuple[int, str, str]]
        ] = {}  # abstract -> lvl -> start, fmt, text
        self.abstract_of: dict[str, str] = {}
        self.counters: dict[str, list[int]] = {}
        if root is None:
            return
        for an in root.findall(W + "abstractNum"):
            aid = an.get(W + "abstractNumId") or ""
            lv: dict[int, tuple[int, str, str]] = {}
            for lvl in an.findall(W + "lvl"):
                i = int(lvl.get(W + "ilvl") or 0)
                start = int(_val(lvl.find(W + "start")) or 1)
                fmt = _val(lvl.find(W + "numFmt")) or "decimal"
                lv[i] = (start, fmt, _val(lvl.find(W + "lvlText")) or "")
            self.levels[aid] = lv
        for num in root.findall(W + "num"):
            if (a := _val(num.find(W + "abstractNumId"))) is not None:
                self.abstract_of[num.get(W + "numId") or ""] = a

    def label(self, num_id: str, ilvl: int) -> str | None:
        """The next label of the list at ``ilvl`` ("14.2", "(b)"), or None for a bullet."""
        aid = self.abstract_of.get(num_id)
        lv = self.levels.get(aid or "", {}).get(ilvl)
        if aid is None or lv is None:
            return None
        counts = self.counters.setdefault(aid, [0] * 9)
        counts[ilvl] = lv[0] if counts[ilvl] == 0 else counts[ilvl] + 1
        for deeper in range(ilvl + 1, 9):
            counts[deeper] = 0
        start, kind, text = lv
        if kind in ("bullet", "none") or not text:
            return None

        def sub(m: re.Match[str]) -> str:
            k = int(m[1]) - 1
            fmt = self.levels[aid].get(k, (1, "decimal", ""))[1]
            return _fmt(max(counts[k], 1), fmt)

        return re.sub(r"%(\d)", sub, text).strip()


def _rows(tbl: ET.Element) -> tuple[tuple[str, ...], ...]:
    rows = []
    for tr in tbl.findall(W + "tr"):
        rows.append(tuple(
            clean(" ".join(_text(p) for p in tc.iter(W + "p"))) for tc in tr.findall(W + "tc")
        ))  # fmt: skip
    return tuple(r for r in rows if any(r))


def read(data: bytes, opts: Options) -> list[IrPage]:
    """One page with no number: the body in order. Raises ``ReadError``."""
    import io  # noqa: PLC0415

    try:
        zf = zipfile.ZipFile(io.BytesIO(data))
    except zipfile.BadZipFile:
        raise ReadError("corrupt_file") from None
    with zf:
        if any(n.startswith("EncryptedPackage") or n == "EncryptionInfo" for n in zf.namelist()):
            raise ReadError("password_protected")
        doc = _part(zf, "word/document.xml")
        if doc is None:
            raise ReadError("corrupt_file")
        styles = _Styles(_part(zf, "word/styles.xml"))
        numbering = _Numbering(_part(zf, "word/numbering.xml"))
    body = doc.find(W + "body")
    if body is None:
        raise ReadError("corrupt_file")
    blocks: list[IrBlock] = []
    tracker = ClauseTracker()
    refs: dict[int, str] = {}
    for el in body:
        if el.tag == W + "tbl":
            if rows := _rows(el):
                blocks.append(IrBlock("table", rows=rows))
            continue
        if el.tag != W + "p":
            continue
        text = _text(el)
        if not text:
            continue
        ppr = el.find(W + "pPr")
        sid = _val(ppr.find(W + "pStyle")) if ppr is not None else None
        if sid and (
            styles.name.get(sid, "").lower().startswith("toc") or sid.lower().startswith("toc")
        ):
            continue  # a table of contents repeats the headings
        npr = ppr.find(W + "numPr") if ppr is not None else None
        num_id, lvl = styles.numbering(sid)
        if npr is not None:
            num_id, lvl = _val(npr.find(W + "numId")) or num_id, _val(npr.find(W + "ilvl")) or lvl
        label = None
        if num_id and num_id != "0":
            level = int(lvl or 0)
            label = numbering.label(num_id, level)
            if label:
                tail = label.rstrip(".")
                if level and re.fullmatch(r"\(?[a-zA-Z]{1,6}\)?", tail):  # (b) under 14.2
                    refs[level] = f"{refs.get(level - 1, '')}{tail}"
                else:
                    refs[level] = tail
                for deeper in [k for k in refs if k > level]:
                    del refs[deeper]
        heading = styles.heading_level(sid) or (
            1 if sid and "clauseheading" in sid.lower() else None
        )  # fmt: skip
        if heading:
            blocks.append(IrBlock("heading", f"{label} {text}" if label else text, heading))
            tracker.feed(f"{label} {text}" if label else text)
        elif label:
            level = int(lvl or 0)
            blocks.append(IrBlock("clause", f"{label} {text}", clause_ref=refs.get(level)))
        else:
            ref = tracker.feed(text)
            blocks.append(IrBlock("clause" if ref else "paragraph", text, clause_ref=ref))
    if not blocks:
        return [page_of(None, "A", "T1", PARSER_ID, PARSER_VERSION, [], reason="no_text")]
    return [page_of(None, "A", "T1", PARSER_ID, PARSER_VERSION, blocks)]
