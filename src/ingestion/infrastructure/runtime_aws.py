"""The SDK's own endpoint override, read the way ``eventcommon.config.load_sqs`` reads it."""

from __future__ import annotations

import os


def aws_endpoint() -> str | None:
    """``AWS_ENDPOINT_URL``: an emulator's address, refused outside local by ``Settings``."""
    return os.environ.get("AWS_ENDPOINT_URL") or None
