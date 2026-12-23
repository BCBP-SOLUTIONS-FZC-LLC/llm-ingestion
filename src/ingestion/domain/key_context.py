"""What the key binding of a source object needs from the event (LLD 7.1.4 check 6, 14.3).

Platform's ``platform-encryption`` library binds a wrapped data key to ``(tenant, purpose, table,
row)``: the tenant comes from the event envelope, never a payload field; the purpose is
``documents``; the table is ``document_version``; the row is the key row id, the last segment of
the event's ``object_key`` (a restored duplicate has its own object, so its own id). The library
builds the context bytes from those four values; this module only reads the row id and the key
version. The plain data key never exists outside the library's ``DataKey``.

Tender's own test objects are bound another way (``<tenant>/document_version/<row>`` under
``tender-erasure-<tenant>``), which the library cannot open: ``docs/open-items/tender.md``.
"""

from __future__ import annotations

import re
from uuid import UUID

TABLE = "document_version"  # the table half of the binding
KEY_ROW_ID_CAUSE = "key_row_id_invalid"  # an `input_contract_violation` cause (LLD 22.2)
_WRAPPED = re.compile(r"vault:v([1-9][0-9]*):")


class KeyContextError(ValueError):
    """The key row id in ``object_key`` is not a canonical UUID: an input contract violation."""


def key_row_id(object_key: str) -> UUID:
    """The last path segment of ``object_key``; call it after check 1 has passed."""
    last = object_key.rsplit("/", 1)[-1]
    try:
        row = UUID(last)
    except ValueError:
        raise KeyContextError(KEY_ROW_ID_CAUSE) from None
    if str(row) != last:  # lower case, hyphenated: the only form Tender writes
        raise KeyContextError(KEY_ROW_ID_CAUSE)
    return row


def key_version_of(wrapped_data_key: str) -> int | None:
    """The ``N`` of a ``vault:v<N>:...`` wrapped key, or None when it is not that form."""
    m = _WRAPPED.match(wrapped_data_key)
    return int(m.group(1)) if m else None
