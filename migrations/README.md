# Migrations

One set, one directory, one ledger: `migrations/corpus/` is applied to `llm_corpus`, schema
`ingestion`. R&G owns the same database's `public` schema and the shared roles; **R&G's migrations
run first** (`rag_app` and `rag_activity` must exist: `0000` refuses to run without them, LLD 4.7). On the local stack `scripts/init-db.sql` creates those roles, so `make migrate` works on a fresh stack; on a shared database R&G's migrations create them.

Runner: `pgcommon.migrate.Runner`, files `NNNN_name.up.sql` and `NNNN_name.down.sql`, ledger
`ingestion.pgcommon_migrations`. Every `.up.sql` has a `.down.sql` that reverses it. The migration
runs from the pre-deploy Job, never from a replica's boot path (LLD 17.1):

```bash
make migrate    # MIGRATION_DATABASE_URL: a direct Postgres DSN, never PgBouncer
```

`ingestion.migrate` applies `eventcommon`'s outbox and inbox schemas into `ingestion` first (the
numbered set grants on them), with `search_path = ingestion` on the connection. The outbox and
`processed_events` are `eventcommon`'s tables: no migration of ours creates or alters them (DEP-9).

| # | File | What it does |
|---|---|---|
| 0000 | `roles_schema` | roles and schema `ingestion`; `ing_owner` owns every object; grants R&G's roles the read view |
| 0001 | `types_and_functions` | the enumerated types, TRG-1 (`updated_at`, `record_version`) and the document-lock helpers |
| 0002 | `document_version` | the version row, row-level security, TRG-1 and TRG-3, the write-once placement rule |
| 0003 | `chunk_and_read_view` | `chunk` (hash-partitioned by tenant, eight partitions), TRG-5, and `v_chunk_read_v1` for R&G |
| 0004 | `tenant_registry` | tenant status, ids only, no row security (RLS-4) |
| 0005 | `event_table_grants` | grants on `eventcommon`'s outbox and `processed_events` |
| 0006 | `version_tombstone` | a delete, restore or purge that arrives before its version; TRG-4 |
| 0007 | `erase_grants` | what the erase worker may delete |
| 0008 | `intake_tables` | `quarantine` (append-only), `pending_role`, `reindex_request`, `c_i6_intent` |
| 0009 | `erasure_ledger` | the working copy of the erasure ledger (ids, counts and times only) |
| 0010 | `admitted_at` | admission timestamp, so a version admitted but still `received` counts against its tenant's cap |
| 0011 | `worker_reads_registry` | the worker role reads the tenant registry (the erase gate) |
| 0012 | `partition_and_default_grants` | no runtime role holds anything on a `chunk` partition, which also gets row security; `ing_app` loses UPDATE on `erasure_ledger` and `quarantine`; the default privilege that added it is removed |
| 0013 | `grants_by_name` | `ing_app` gets `document_version` and `chunk` SELECT by name (no change in effect); loses the read view and the sequence default |

Rules for a new migration (see also [`CONTRIBUTING.md`](../CONTRIBUTING.md)):

- Every tenant table carries `tenant_id`, `ENABLE` and `FORCE ROW LEVEL SECURITY`, and policies on
  the per-transaction setting. The row-security probe (`python -m ingestion.infrastructure.rls_check`,
  run by `tests/isolation` and `tests/integration/test_entrypoints.py`) fails on a table without them.
- Never touch an R&G table (DEP-5).
- A column of `v_chunk_read_v1` is a contract with R&G: renaming one is a MAJOR change
  ([`VERSIONING.md`](../VERSIONING.md)).
- Add a short schema note under *Unreleased* in `CHANGELOG.md`.
