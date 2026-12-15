# Security Policy

## Reporting a vulnerability

Please do **not** open a public issue for security vulnerabilities.

Use GitHub's private vulnerability reporting for this repository:
**Security tab → Report a vulnerability**. Reports are visible only to the
maintainer until a fix is published.

Please include:

- A description of the issue and its impact
- Steps to reproduce, including the mao version or commit
- Your OS and Python version, and the agent backend involved if relevant

## Scope notes

`mao` launches headless agent CLIs locally and over SSH with least-privilege
defaults. Reports about permission widening, receipt forgery, contract
tampering, path traversal, or credential leakage through logs, state, or
environment handling are especially welcome.

## Supported versions

Only the latest `main` is supported. Please verify the issue still reproduces
on current `main` before reporting.
