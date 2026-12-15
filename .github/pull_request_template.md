## What changed

<!-- One concern per PR. Describe the change and why. -->

## Verification

- [ ] `python3 -m unittest discover -s tests -v` passes in full
- [ ] New/changed behaviour has regression tests
- [ ] README/docs updated if commands or semantics changed, and every
      documented command matches `mao --help`

## Design invariants

- [ ] No new third-party dependencies (standard library only)
- [ ] No permission widening by default; skip-all-permissions stays opt-in
- [ ] Receipt/verification invariants preserved (no receipt = unverified)
- [ ] Schema changes are additive with a migration test from an older schema
- [ ] No vendor/model rankings hard-coded; capability stays data
