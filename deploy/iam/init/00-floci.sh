#!/bin/bash
# Floci ready-hook: runs each IAM service's own init-floci.sh (vendored, unmodified) against this one
# floci. Only SCHEMAS_DIR is rewritten, because both scripts expect their schemas at the same path.
# Each script pins its own region (both ap-south-1). A subset of llm-retrieval-generation's
# deploy/peers/init/00-peers-floci.sh: only iam-org-membership and iam-catalog-admin.
set -euo pipefail
run() { # <repo> <schemas dir relative to the repo>
  local s="/peers/vendor/$1/scripts/init-floci.sh"
  echo "=== $1"
  sed "s#^SCHEMAS_DIR=.*#SCHEMAS_DIR=/peers/vendor/$1/$2#" "$s" | bash
}
run iam-org-membership internal/adapter/outbound/eventbus/schemas
run iam-catalog-admin internal/adapter/outbound/events/schemas
echo "IAM floci init complete"
