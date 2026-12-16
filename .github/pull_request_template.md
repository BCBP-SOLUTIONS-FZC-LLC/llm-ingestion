## Description
Provide a clear description of the changes.

---

## Type of Change
- [ ] Bug fix
- [ ] New feature
- [ ] Refactor
- [ ] Documentation
- [ ] Test
- [ ] Breaking change
- [ ] New migration
- [ ] Event contract change (`schemas/events/`, `api/asyncapi.yaml`)

---

## Testing
- [ ] Unit and architecture tests added or updated (`make test`)
- [ ] Integration tests added or updated and run (`make test-ci`; `make test-prereqs` lists what it needs)
- [ ] Manual testing performed (if required)

---

## Checklist

### Code Quality
- [ ] Formatted (`make fmt-check`), linted (`make lint`), type-checked (`make typecheck`)
- [ ] No debug logs or commented-out code
- [ ] No secrets, keys or DSNs hardcoded; no document content, id or tenant in a log field or metric label
- [ ] `CHANGELOG.md` updated (changes to `src/`, `migrations/`, `schemas/`)

### Event Contracts
*Complete only when `schemas/events/` or `api/asyncapi.yaml` changed.*
- [ ] Contract files kept in step with the LLD contracts register (`docs/contracts-register.md`); `tests/events/test_event_contracts.py` passes
- [ ] Consumers updated before the producer emits the change
- [ ] No semantic drift in existing fields (range, units, encoding, meaning)

### Database / Migrations
- [ ] New migrations have matching `.up.sql` and `.down.sql`
- [ ] Down migration correctly reverses the up migration
- [ ] Row-level security tested with `FORCE ROW LEVEL SECURITY` (`make rls-check`, `tests/isolation`)

### Documentation
- [ ] LLD, contracts register and `docs/build-tracker.md` updated if layering, flows, contracts or evidence changed

---

## Related Issue
Closes #<issue-id>

---

## Deployment Notes
Anything operators need to know (migration steps, new settings, breaking event changes).
