"""Text structure rules the readers share (LLD 7.3, PC-1, PC-6): clause numbers, headings, script.

Pure and stdlib only, so the sandboxed child can import it. Every threshold is a *design default*
(LLD 16), not a measurement: the parse scorecard (LLD 18.8, A3.3) sets them.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Iterable

UND_MIN_CHARS = 20  # `parse.und_min_chars`: below this many letters a page's language is `und`
CONTROL_CHAR_RATIO = 0.05  # `parse.control_char_ratio`
WORD_LIKE_FLOOR = 0.6  # share of letters in word-like tokens below which a text layer is poor

_NUMBERED = re.compile(
    r"^\s*(?P<num>\d{1,3}(?:\.\d{1,3})*)(?P<tail>(?:\([a-z0-9]{1,4}\))*)\.?[ \t]+(?=\S)"
)
_LETTERED = re.compile(r"^\s*\((?P<label>[a-z]{1,3}|[ivx]{1,6})\)[ \t]+(?=\S)")
_REFERENCE = re.compile(
    r"(?:\b(?:clause|clauses|paragraph|section|schedule|annex|appendix|article)s?\s+"
    r"[A-Z]?\d+(?:\.\d+)*(?:\([a-z0-9]{1,4}\))*)",
    re.IGNORECASE,
)
_SEE = re.compile(r"\bsee\s+(?:also\s+)?(\d+(?:\.\d+)*(?:\([a-z0-9]{1,4}\))*)", re.IGNORECASE)

_ARABIC = ((0x0600, 0x06FF), (0x0750, 0x077F), (0x08A0, 0x08FF), (0xFB50, 0xFDFF), (0xFE70, 0xFEFF))
_HEBREW = ((0x0590, 0x05FF), (0xFB1D, 0xFB4F))


def _in(cp: int, ranges: Iterable[tuple[int, int]]) -> bool:
    return any(lo <= cp <= hi for lo, hi in ranges)


def script_of(text: str) -> tuple[str, str]:
    """``(language, script_direction)`` read from the letters' script alone.

    PROVISIONAL (not a language detector, which is not chosen): Arabic script is ``ar``/``rtl``,
    Hebrew ``he``/``rtl``, Latin ``en``/``ltr`` (the one configuration built is English,
    ``langconfig``), anything else or under ``UND_MIN_CHARS`` letters is ``und``/``ltr``.
    """
    ar = he = la = other = 0
    for ch in text:
        if not ch.isalpha():
            continue
        cp = ord(ch)
        if _in(cp, _ARABIC):
            ar += 1
        elif _in(cp, _HEBREW):
            he += 1
        elif unicodedata.name(ch, "").startswith("LATIN"):
            la += 1
        else:
            other += 1
    total = ar + he + la + other
    if total < UND_MIN_CHARS:
        return "und", "ltr"
    top = max((ar, "ar"), (he, "he"), (la, "en"), (other, "und"))
    if top[0] * 2 < total:
        return "und", "ltr"
    return top[1], "rtl" if top[1] in ("ar", "he") else "ltr"


def control_ratio(text: str) -> float:
    """Share of characters that are control or unassigned (a garbled text layer)."""
    if not text:
        return 0.0
    odd = ("Cc", "Cn", "Co", "Cs")
    return sum(1 for c in text if unicodedata.category(c) in odd and c not in "\n\r\t") / len(text)


def word_like_share(text: str) -> float:
    """Share of letters in word-like tokens (a vowel, 2 to 25 letters); 1.0 when no letters.

    A machine OCR layer of a poor scan reads as noise ("tlCEZlSTELL &; CO OS-CS O?OC IC"): most
    of its tokens have no vowel or mix case inside the word. This is a cheap, language-agnostic
    check for Latin script; other scripts are not judged by it (1.0).
    """
    letters = words = 0
    for tok in re.findall(r"[^\W\d_]+", text):
        if not tok.isascii():
            return 1.0
        letters += len(tok)
        if (
            2 <= len(tok) <= 25
            and re.search(r"[aeiouyAEIOUY]", tok)
            and (tok.islower() or tok.isupper() or tok.istitle())
        ):
            words += len(tok)
    return words / letters if letters else 1.0


class ClauseTracker:
    """Gives each numbered line its full clause reference: ``14.2`` then ``(b)`` is ``14.2(b)``.

    PC-1: "14.2(b)" stays a child of 14.2. Feed the lines of a document in order.
    """

    def __init__(self) -> None:
        self._number: str | None = None
        self._letters: list[str] = []

    def feed(self, line: str) -> str | None:
        """The clause reference of ``line`` when it opens one, else None (a plain paragraph)."""
        m = _NUMBERED.match(line)
        if m:
            self._number = f"{m['num']}{m['tail']}"
            self._letters = []
            return self._number
        m = _LETTERED.match(line)
        if m and self._number:
            label = m["label"]
            first = self._letters[:1]
            follows = len(label) == 1 and bool(first) and ord(label) == ord(first[0][1]) + 1
            # a roman numeral that is not the next letter nests: (a) then (i) is (a)(i)
            if re.fullmatch(r"[ivx]+", label) and first and not follows:
                self._letters = [*first, f"({label})"]
            else:
                self._letters = [f"({label})"]
            return f"{self._number}{''.join(self._letters)}"
        return None


def references(text: str) -> tuple[str, ...]:
    """Raw cross-references kept as written (PC-6): "clause 14.2(b)", "see 3.1", "Schedule 2"."""
    found = [m.group(0) for m in _REFERENCE.finditer(text)] + [
        f"see {m.group(1)}" for m in _SEE.finditer(text)
    ]
    return tuple(dict.fromkeys(found))
