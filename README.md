# Multi-Agent Orchestrator

Skills and patterns for dispatching work to local coding/research agents
(Claude Code, Antigravity CLI, Codex, ...) running headlessly on your own
machines, with a verifiable result on the first attempt.

## Skills

- [`skills/dispatch_local_agents`](skills/dispatch_local_agents/SKILL.md) —
  Dispatch a research or coding task to a headless agent on the user's own
  machine over SSH or similar: written task brief first, least-privilege
  tool grants, hard timeout, skeleton-first incremental output, dispatch
  IDs with standardized completion receipts, decision gates, and a
  verify-before-reporting retrieval step.

## Usage

This repository is the source of truth for these skills. Consumers pull
updates from here instead of editing local copies:

```bash
git pull
# then sync the skill into the agent's skill directory, e.g.
cp -r skills/dispatch_local_agents <skills-dir>/
```
