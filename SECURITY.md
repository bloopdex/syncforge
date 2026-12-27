# Security policy

## Supported versions

Only the latest 4.x release receives security fixes. How fixes are handled: [maintenance policy](docs/project/MAINTENANCE.md).

## Reporting a vulnerability

Please **do not** open a public issue for security problems. Use GitHub's private vulnerability reporting instead:
**Security → Report a vulnerability** on this repository.

Include what you found, how to reproduce it (with synthetic data, never real credentials or production data), and
the impact you expect. You will get an acknowledgement within 7 days. Fixes are released as soon as they are
verified, with credit if you want it.

Data integrity bugs count as security issues here: a silent loss or corruption of synchronized data, a checkpoint
that runs ahead of applied data, or a credential or row value in any output.

The controls SyncForge implements and how they are tested are described in [docs/security.md](docs/security.md).
