# MAO 0.8.1 release notes

This patch fixes concurrent dispatch settlement and improves headless agy
reports and token accounting for Claude Code and agy. It keeps the
[0.8.0](release-0.8.0.md) CLI, Python 3.9+ support and zero runtime dependencies.

## What changes

- **Concurrent finish.** Two identical `dispatch finish` requests can now
  share the same result even if one releases the worker while the other is
  checking it. The initial checks use one SQLite snapshot. The final write
  still checks for a prior settlement and rejects conflicting inputs.
- **First tool choice.** An agy worker can request a shell just to read its
  task brief. File-only workflows without a source workspace now give the
  same file-tool guidance as capability trials before that first read.
  Sandbox settings, permission flags and independent acceptance checks stay
  in effect. Shell-enabled and source-bound workflows keep their prompts.
- **Structured usage.** A workflow with `pricing` or a capability trial
  with `--meter` can recognize a single Claude Code model warning followed
  by a matching result, or a native agy result with consistent counters.
  MAO includes separate cache reads in input and counts thinking tokens
  within output. See [usage and price estimates](autonomous-workflows.md#usage-and-price-estimates)
  for the accepted formats and an example. Unsupported or contradictory
  logs still yield `reported: false`.
- **Package checks.** The isolated wheel test now requires
  `workflow-optimize-v1` and `capability-eval-v1` alongside the other
  12 existing capabilities. It checks the adapter fixes with offline workers.

## Upgrade and rollback

No schema migration or routing policy change is required. Finish active
sessions on their original version. Previously saved scores and usage
remain unchanged. New reports may include counts for attempts that earlier
versions could not meter. Compare coverage before comparing totals.
Token counts provide no evidence that a task passed. A denied action with
no valid result remains unverified even when the CLI reports usage.

To pin this patch use `mao-orchestrator==0.8.1`. To roll back use
`mao-orchestrator==0.8.0` and the matching coordinator skill.
Check the installed version with `mao --version --json`.

## Reproduce the checks

Run these commands from the checkout root. Tests use local fixtures and
require no model accounts. The package check needs setuptools 77.0.3 or
later and wheel support. Release assets require GNU tar, gzip and coreutils.

```sh
python3 scripts/run-tests.py --jobs 4
work=$(mktemp -d)
python3 scripts/validate-workflow-package.py --output-dir "$work/package"
scripts/release-assets.sh 0.8.1 "$work/package"
(cd "$work/package" && sha256sum --check --strict SHA256SUMS)
```
