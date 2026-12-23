"""A token count that over-counts, standing in for the embedding model's own tokenizer (CH-4).

STAND-IN (tracker 4b): the profile's tokenizer is not chosen (LLD OQ-18) and the Gateway cuts an
over-long input silently (EM-7), so the chunker needs a count that is never below the real one. A
word costs one token per three letters (rounded up), a word with a digit one per two, and every
other visible character one, plus two for the model's special tokens. It is deliberately high:
chunks come out shorter than the cap needs. It is a guess with a margin, not a measurement; a
profile whose tokenizer is chosen replaces it.
"""

from __future__ import annotations

import re

_PIECE = re.compile(r"\w+|[^\w\s]")
SPECIAL = 2


def upper_bound_tokens(text: str) -> int:
    """The count: see the module docstring."""
    n = SPECIAL
    for piece in _PIECE.findall(text):
        if piece[0].isalnum() or piece[0] == "_":
            step = 2 if any(c.isdigit() for c in piece) else 3
            n += -(-len(piece) // step)
        else:
            n += 1
    return n
