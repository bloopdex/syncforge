# ADR-012 — A token-guarded HTTP management API that reads everything from the state store

*Status: accepted · recorded 2026-12-27*

## Context

Until v3, SyncForge was operated through the CLI. Schedulers, dashboards and alerting have to wrap the process and
parse its JSON output. v4 adds a management API: trigger runs, read history and dead letters, and expose metrics
for Prometheus. The v3 metrics endpoint was moved here, so there is one listener.

Constraints:

- the engine is synchronous, with OS threads (ADR-001), so pulling in an async runtime for one listener is not
  worth it;
- whoever can reach the API can start runs, including resyncs, so it must be authenticated from the first
  version;
- answers must agree with the CLI: `history`, `dead-letters` and the state store.

Options considered:

- **A hand-written HTTP parser on `std::net`.** It adds no dependency, but request parsing (limits, partial
  reads, malformed input) is easy to get subtly wrong at a trust boundary.
- **An async framework (axum, actix).** These are mature, but they bring a runtime and a large dependency tree
  into a synchronous program.
- **`tiny_http`.** A small, synchronous HTTP/1.1 server that is widely used (it underlies rouille). It has four
  small dependencies, all licensed MIT/Apache-2.0.

## Decision

- `syncforge serve` uses `tiny_http`. Requests are handled one at a time on the main thread; they are cheap state
  store reads. A run started through the API gets its own thread. `--every` adds a scheduler thread that runs
  every pipeline in order.
- **Authentication:** a bearer token of at least 16 characters, read from `--token-env` or `--token-file` like
  every other secret. It is compared in constant time and never logged. Only `GET /healthz` is open.
- **Transport:** the server has no TLS of its own. It refuses a non-loopback address unless
  `--allow-remote-plaintext` is given. Remote access is meant to go through a TLS reverse proxy. Building TLS in
  would mean certificate loading and rotation; proxies already do that well.
- **Runs** go through the same function as `syncforge run`, so they take the same locks, get the same
  guarantees, and are recorded in the same state store. A pipeline already running in this process gets `409`.
  A runner elsewhere is excluded by the destination lock, as it always was.
- **Every answer**, metrics included, comes from the state store at request time. The only exception is
  `running`, which only this process knows. So the API agrees with the CLI, and covers runs this server did not
  start, across restarts.
- The paths are versioned (`/v1/…`).

## Consequences

- Operators get scheduling, triggering and Prometheus metrics from one process, without parsing CLI output.
- Exposing the API beyond the host takes a reverse proxy; the refusal makes that explicit, not optional.
- One token grants everything. Read-only tokens or per-pipeline scopes can be added later if needed.
- Requests are served one at a time. Fine for operational use; not designed for high request rates.
