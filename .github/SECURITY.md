# Security Policy

## Supported Versions

No version has been released yet, so there is nothing to patch separately: fixes land on `main`.
This table is filled in when the first release is tagged (see `VERSIONING.md`).

## Reporting a Vulnerability

**Do not open a public GitHub issue for security vulnerabilities.**

Report it privately to the LLM team (the GitHub team `llm` of the BCBP-SOLUTIONS-FZC-LLC
organisation), by the channel your own team uses for security reports. Do not include real tenant
documents, keys or tokens in the report.

Include in your report:
- Description of the vulnerability and the affected component (route, event, row-level security policy, Qdrant filter, key unwrap, parser sandbox, etc.)
- Steps to reproduce
- Potential impact (cross-tenant exposure, key or document disclosure, privilege escalation, denial of service, etc.)
- Suggested fix or patch (if any)

## Scope

Areas of particular sensitivity in this service:

- **Tenant isolation.** Every table has row-level security keyed on a per-transaction tenant setting (never session-wide); every Qdrant query and delete carries the tenant, the tender, the collection and the generation. A bypass would expose one tenant's documents to another.
- **Document keys.** Each document is decrypted with a key unwrapped by the platform key service. The key is held in memory for one stream and never logged. One structured audit line records each unwrap, without any key or token.
- **The parser sandbox.** Documents are untrusted input, parsed in a sandbox with memory and time limits.
- **Erasure.** Purge, tenant purge and the erasure ledger must remove everything the service holds for a version, and must never act on an unverified tenant state (the IAM check, ID-38).
- **Event payloads.** Consumed and published events are validated against their schemas; a bypass could propagate malformed data to R&G or Tender.
