"""The public shape of the engine, for the snapshot and its contract test (LLD 9.2)."""

from __future__ import annotations

import dataclasses
import inspect
from typing import Any

import ingestion.engine as engine


def shape() -> dict[str, Any]:
    """Every name in ``__all__``: functions by signature, models by fields, errors by base."""
    out: dict[str, Any] = {}
    for name in sorted(engine.__all__):
        obj = getattr(engine, name)
        if name == "ENGINE_API_VERSION":
            continue
        if inspect.iscoroutinefunction(obj):
            sig = inspect.signature(obj)
            out[name] = {
                "kind": "async function",
                "params": {
                    p.name: [
                        str(p.annotation),
                        "required" if p.default is p.empty else repr(p.default),
                    ]
                    for p in sig.parameters.values()
                },
                "returns": str(sig.return_annotation),
            }
        elif dataclasses.is_dataclass(obj):
            out[name] = {
                "kind": "model",
                "fields": {f.name: str(f.type) for f in dataclasses.fields(obj)},
            }
        elif isinstance(obj, type) and issubclass(obj, Exception):
            out[name] = {"kind": "error", "base": obj.__bases__[0].__name__}
        else:
            raise TypeError(f"{name}: not a function, model or error")
    return out
