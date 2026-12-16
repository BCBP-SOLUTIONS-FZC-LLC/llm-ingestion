---
name: Bug report
about: Report a defect in the llm-ingestion service (intake, parse, chunk, embed, store, erase, or its routes and events)
title: '[BUG] '
labels: bug
assignees: ''
---

## Description
A clear description of the bug.

## Service version
`github.com/BCBP-SOLUTIONS-FZC-LLC/llm-ingestion`, tag or commit SHA:

## Python version
`python --version`

## Environment
- [ ] Local dev (`make stack-up`)
- [ ] CI
- [ ] Staging
- [ ] Production

## Affected area
- [ ] Internal route (`METHOD /api/v1/internal/...` or `POST /internal/reindex/...`)
- [ ] Event consumed (type: `Tender...` or `TenantMembershipsPurged`)
- [ ] Event published (type: `Document...`)
- [ ] Intake checks, quarantine or holds
- [ ] Key unwrap, parse, chunk or embed
- [ ] Postgres, row-level security or migrations
- [ ] Qdrant (collection, points, filters)
- [ ] Erase, hide or restore
- [ ] Outbox relay

## Steps to reproduce
1.
2.
3.

## Expected behaviour
What you expected to happen.

## Actual behaviour
What actually happened. Include error messages, HTTP status codes, log output, or stack traces.
Do not paste document content, keys or tokens.

```
paste relevant log output or error here
```

## Minimal reproduction
```
paste the smallest test, event payload or curl command that triggers the bug
```

## Additional context
Any other relevant context (Postgres version, PgBouncer mode, the peer involved, related issues).
