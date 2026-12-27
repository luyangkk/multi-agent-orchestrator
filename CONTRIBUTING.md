# Contributing to mao

Thanks for your interest in `mao` (multi-agent-orchestrator), a
zero-dependency Python CLI for orchestrating headless coding/research agents.

## Ground rules

- **Zero third-party dependencies.** The runtime and the test suite use only
  the Python 3.9+ standard library. A change that adds a runtime dependency
  will not be merged.
- **Least privilege by default.** Adapters must never enable
  skip-all-permissions modes unless the coordinator explicitly opts in.
- **No required receipt, no success.** A clean exit alone never proves
  success. Only a Codex launch frozen as read-only may omit the
  receipt, and it still requires independent checks and sealed coordinator
  acceptance; any supplied receipt must validate. Keep that invariant intact.
- **Capability is data, not code.** Routing declarations live in the registry
  and site profiles. Do not hard-code vendor or model rankings.

## Development setup

No installation is required on macOS or Ubuntu with Python 3.9+:

```bash
git clone https://github.com/luyangkk/multi-agent-orchestrator.git
cd multi-agent-orchestrator
./bin/mao --version
```

## Running tests

```bash
python3 -m unittest discover -s tests -v
```

To run the full suite in four parallel processes, use `python3 scripts/run-tests.py --jobs 4`.

All tests must pass before a pull request is merged. Add regression tests for
every behaviour change, especially around settlement, receipts, contracts,
and schema migrations.

## Database changes

- Schema migrations must be additive and verified (completeness and foreign
  keys) before the schema version advances.
- Existing state databases must keep opening without data loss; include a
  migration test that starts from an older schema.

## Pull requests

- Keep changes focused; one concern per pull request.
- Describe what changed, why, and how you verified it.
- Update `README.md` and `docs/` when commands or semantics change, and keep
  every documented command consistent with `mao --help`.

## Reporting bugs and requesting features

Use the issue templates. Include your OS, Python version, the agent backend
involved (Claude Code / Antigravity `agy` / Codex / generic), and exact reproduction
steps. For security issues, see [SECURITY.md](SECURITY.md) instead of opening
a public issue.

By participating, you agree to abide by our
[Code of Conduct](CODE_OF_CONDUCT.md).
