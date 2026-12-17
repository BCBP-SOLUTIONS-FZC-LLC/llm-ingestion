"""A6.5: the route of I-17 and its answers are IAM's own, read from its swagger at a pinned commit.

It is a peer test: it needs a checkout of IAM's repository, which GitHub's job does not have.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest
import yaml

from ingestion.infrastructure.iam_client import PATH

pytestmark = pytest.mark.integration
IAM_COMMIT = "881aac5"


def test_the_path_and_answers_are_the_ones_in_iams_own_swagger_at_the_pinned_commit() -> None:
    """Read with ``git show`` at 881aac5, not from a working tree that may have moved.

    Needs a checkout of IAM's repository (``IAM_REPO_DIR``): `make test-ci` runs it, GitHub does not.
    """
    default = Path.home() / "Xpert-PMS/IAM/iam-org-membership"
    repo = Path(os.environ.get("IAM_REPO_DIR", default))
    try:
        text = subprocess.run(  # noqa: S603
            ["git", "-C", str(repo), "show", f"{IAM_COMMIT}:docs/swagger/swagger.yaml"],
            check=True, capture_output=True, text=True,
        ).stdout  # fmt: skip
    except (subprocess.CalledProcessError, FileNotFoundError) as exc:
        pytest.fail(f"IAM's swagger at {IAM_COMMIT} could not be read: {exc}")
    doc = yaml.safe_load(text)
    route = doc["basePath"] + "/internal/tenants/{id}/plan-context"
    assert PATH.replace("{tenant_id}", "{id}") == route
    op = doc["paths"]["/internal/tenants/{id}/plan-context"]["get"]
    assert set(op["responses"]) == {"200", "403", "404"}
    assert "iam-system" in op["description"], "the documented callers do not include ours"
