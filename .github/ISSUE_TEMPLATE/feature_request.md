---
name: Feature request
about: Propose a new route, event, check, stage or service behaviour
title: '[FEAT] '
labels: enhancement
assignees: ''
---

## Problem / motivation
What problem does this solve? Which consumers or use cases are affected?

## Proposed solution
Describe the behaviour change you'd like, and the LLD section it touches.

## Affected areas
- [ ] Internal route (new or changed)
- [ ] Domain model (new field or entity)
- [ ] Database schema (new migration required)
- [ ] Event contract (new event type or changed payload: `schemas/events/` and `api/asyncapi.yaml` update needed)
- [ ] A peer contract (R&G, Tender, Domain Profile, IAM, the Gateway, the key service)
- [ ] Settings (new key or changed default)
- [ ] Deployment (chart, Job, queue, topic)

## Event contract impact
If this adds or changes an event type, describe the downstream consumer impact (R&G, Tender, IAM).

## Alternatives considered
Other approaches you evaluated and why you ruled them out.

## Acceptance criteria
- [ ]
- [ ]
- [ ]

## Additional context
Links to related issues, HLD sections, LLD rows, tracker rows or prior art.
