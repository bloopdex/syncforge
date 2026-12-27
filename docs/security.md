# Security

How SyncForge handles credentials, data and trust. To report a vulnerability, see [SECURITY.md](../SECURITY.md).

## Threat model

SyncForge is a command-line process that you run on a host you control. `syncforge serve` adds one optional
network listener, the management API, guarded by a token. It connects to databases you configure,
using credentials you give it. In scope:

- **Credential exposure:** through logs, errors, reports, the state store, process listings or the configuration
  file.
- **Data exposure:** row contents leaking into logs, errors or the state store.
- **Network attackers** between SyncForge and the databases.
- **Hostile or malformed input:** configuration files, table and column names, row values, and stored checkpoints
  that are corrupted or tampered with.
- **Silent data corruption** caused by SyncForge itself (treated as a security issue: integrity).

Out of scope: an attacker who controls the host, the configured databases, or the user account running SyncForge.

## Controls

| Area | Control | Verified by |
|---|---|---|
| Credentials at rest | Passwords come only from `password_env` or `password_file`. A password inside a `url` makes the whole configuration invalid | `all_problems_are_reported_together` (config unit test) |
| Credentials in output | Secrets are held in a type whose `Debug`/`Display` print `<redacted>`. URLs are logged without passwords. Nothing secret is written to the state store | `secret_never_formats`, `redacts_url_passwords`, `credentials_never_leak_and_bad_passwords_fail_fast` (scans stdout, stderr and the state file) |
| Authentication failures | Not retried (no lockout amplification), reported as `auth` errors | `credentials_never_leak_and_bad_passwords_fail_fast` |
| Encryption in transit | PostgreSQL connections default to `tls: verify-full` (rustls; system roots or `ca_file`). `require` encrypts without verifying; `disable` must be chosen explicitly | config defaults; `tls.rs` |
| Row data in errors and logs | PostgreSQL `DETAIL` (which quotes rows) is never used. Rejected values quoted in data-error messages are redacted. Checkpoint positions (key and cursor values) are not logged. Dead letters identify rows by key only; the state store holds keys, never other column values | `data_error_values_are_redacted_but_object_names_kept`, `invalid_values_are_record_errors_and_roll_back_the_batch` |
| SQL injection | Every identifier is quoted with `quote_ident`. Values travel as bound parameters, or as one JSON document decoded server-side by `jsonb_populate_record(set)`. The few literals embedded in cursor declarations use `quote_literal` under `standard_conforming_strings = on`, which SyncForge pins in every session | type round-trip tests with quotes and non-ASCII; identifiers from catalog lookups |
| Least privilege | Source sessions are read-only (`default_transaction_read_only`), in `cdc` mode too (the slot functions run in read-only sessions); `cdc` needs the `REPLICATION` role attribute, which also allows physical replication of the whole cluster wherever `pg_hba.conf` accepts replication connections from the role, so grant it only to the sync role and keep it out of `pg_hba.conf` replication entries. The destination needs DML only once the bookkeeping table exists | `least_privilege_roles_are_enough` |
| No destructive defaults | No DDL on user tables; `delete_missing` is off by default; a destination that lost its checkpoint is not silently re-filled; invalid records stop the run by default | G6, G11 in [guarantees](guarantees.md) |
| Tampered or corrupt state | The state store is integrity-checked on open and refused (never overwritten) if unreadable. Malformed checkpoints are refused with the remedy | `garbage_file_is_refused_not_overwritten`, `malformed_destination_checkpoint_is_refused` |
| Data minimization | `transform` keeps rows (`filter`) and values (`mask: redact`, `mask: hash`) out of the destination. Hashes are keyed BLAKE3 with a key derived from `mask_key_env`/`mask_key_file`, which is held as a secret and never logged; without the key, low-entropy values (emails, phone numbers) cannot be recovered by hashing guesses. Key columns cannot be masked, and the key itself is never in the destination | `filters_masks_and_renames`, `transforms_filter_mask_and_rename_in_every_mode` |
| Local files | The state file is created with mode `0600` on Unix | `syncforge-state` |
| Concurrency | One runner per pipeline (advisory or file lock), so two processes never interleave writes | `concurrent_runner_is_refused` |
| Supply chain | `cargo deny` in CI denies every RustSec advisory, checks licenses against an allow list, and allows crates.io as the only source. `unsafe` code is forbidden in every crate (`unsafe_code = "forbid"`) | CI `supply-chain` job |
| Auditability | Every run is recorded (start, end, status, counts, error). Dead letters record run, stream, key and reason. Reconciliation results are stored | `round_trips_and_history` |
| Management API | `serve` requires a bearer token of at least 16 characters (from env or file, never logged) on every endpoint but `/healthz`, compared in constant time. It refuses non-loopback addresses unless `--allow-remote-plaintext` is given, because it has no TLS of its own; expose it through a TLS reverse proxy ([ADR-012](adr/012-management-api.md)) | `management_api_runs_reports_and_requires_its_token` |

## Operational guidance

- Prefer `password_file` pointing to a file readable only by the service user, or an injected environment
  variable. Do not export passwords in shell profiles.
- Keep `tls: verify-full` for anything that leaves the host. Use `ca_file` for private certificate authorities.
- Give the source role `SELECT` only and the destination role DML only (see [connectors](connectors.md)).
- The state store contains table names, keys of dead-lettered rows, and checkpoint positions, which include the
  last key and cursor value. Treat it like any database metadata and protect it with filesystem permissions.
- `SYNCFORGE_FAILPOINT` exists for the test suite. Whoever can set the process environment can also make the
  process crash or fail. That is not a privilege escalation, but never set it in production.

## Not provided

Neither is a committed roadmap item ([maintenance policy](project/MAINTENANCE.md)).

- Secret-manager integrations (Vault, cloud KMS) beyond env/file references.
- Signed release artifacts. Releases ship SHA-256 checksums.
