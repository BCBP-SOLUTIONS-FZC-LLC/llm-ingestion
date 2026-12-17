#!/bin/sh
# One Postgres for the two IAM services this stack runs. The init file of org-membership (vendored
# under vendor/, byte for byte from the pinned commit; see README.md) only ever ran against that
# service's own database, so create the database here and replay the file against it. Roles use the
# names and passwords of IAM's own composes. A subset of llm-retrieval-generation's
# deploy/peers/init/00-databases.sh: only what iam-org-membership and iam-catalog-admin need.
set -eu
psql() { command psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" "$@"; }
psql -d postgres -c "CREATE DATABASE org_membership"
psql -d org_membership -f /peers/vendor/iam-org-membership/scripts/init-db.sql
# iam-catalog-admin has no init-db.sql: its compose makes catalog_admin_app the POSTGRES_USER (a
# superuser) and owner of catalog_admin; the app migrates itself on start.
psql -d postgres -c "CREATE ROLE catalog_admin_app LOGIN SUPERUSER PASSWORD 'changeme'"
psql -d postgres -c "CREATE DATABASE catalog_admin OWNER catalog_admin_app"
