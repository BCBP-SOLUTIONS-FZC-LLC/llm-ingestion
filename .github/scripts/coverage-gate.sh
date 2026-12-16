#!/usr/bin/env bash
# Enforces a minimum total test coverage. Two uses:
#  - GitHub's pipeline runs `make test-ci-stack` (unit, integration and e2e on the compose stack and
#    R&G's service; no peers, no real models) and sets COVERAGE_THRESHOLD=95 (95.42% on macOS,
#    17 December 2026). The default, 67, is the unit tier alone (`make cover-unit`, no Docker).
#  - On a developer machine `make cover-check` runs unit and integration in one coverage run and sets
#    COVERAGE_THRESHOLD=95 (98% measured the same day).
# A floor stops the number falling; it does not claim the code is well covered. Raise it as slices
# land; never lower it to pass.
set -euo pipefail

THRESHOLD="${COVERAGE_THRESHOLD:-67}"
PY="${PY:-.venv/bin/python}"

test -f coverage.xml || {
  echo "::error file=coverage.xml,title=Coverage gate::coverage.xml missing. Run 'make test-ci-stack' (or 'make test-ci-unit') before the coverage gate"
  exit 1
}

pct=$("$PY" - <<'PYEOF'
import xml.etree.ElementTree as ET
print(f"{float(ET.parse('coverage.xml').getroot().get('line-rate')) * 100:.2f}")
PYEOF
)
echo "Total coverage: ${pct}%"

# Emit before the gate check so the value is available even when coverage fails.
[ -n "${GITHUB_OUTPUT:-}" ] && echo "pct=${pct}" >> "$GITHUB_OUTPUT"

gate=$(awk -v p="$pct" -v t="$THRESHOLD" 'BEGIN { print (p+0 < t) ? "FAIL" : "OK" }')
if [ "${gate}" = "FAIL" ]; then
  echo "::error file=coverage.xml,title=Coverage gate::Coverage is ${pct}%, below the ${THRESHOLD}% floor. Run 'make cover-stack' locally to see the gaps."
  exit 1
fi
