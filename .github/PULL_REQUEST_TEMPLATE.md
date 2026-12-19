## What and why

## How it was tested

- [ ] `pytest` passes without `REMEDIATOR_TEST_DSN`
- [ ] `pytest` passes with a throwaway Postgres in `REMEDIATOR_TEST_DSN`

## Safety

- [ ] No check in `docs/rerun-guarantee.md` or `docs/safety-limits.md` is loosened (or the reason is explained above)
- [ ] A new migration is additive, safe to run again, and numbered above the highest existing one

## Housekeeping

- [ ] `CHANGELOG.md` has a line under "Unreleased"
- [ ] The relevant document is updated
- [ ] No secrets, internal host names or company names
