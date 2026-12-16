import os

os.environ.setdefault("OTEL_TRACES_EXPORTER", "none")  # no collector in tests: no export noise

# The fixtures every folder shares: a throwaway database (``db``) and the real stack (``env``,
# ``corpus_env``). R&G keeps a conftest per folder; ours are one file because the integration,
# e2e, peers, realmodel, repository and isolation folders all draw on the same three.
from tests.support_db import db  # noqa: F401  (fixture)
from tests.support_stack import (
    corpus_env,  # noqa: F401  (fixture)
    env,  # noqa: F401  (fixture)
)
