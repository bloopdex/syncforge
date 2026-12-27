# Management API

`syncforge serve` runs a small HTTP server for operating SyncForge from other tools. It can show run history,
start a run, list dead letters, and expose Prometheus metrics. It can also run every pipeline on a schedule, so
one long-running process can replace `run --every`. Design: [ADR-012](adr/012-management-api.md).

```
syncforge serve [--listen 127.0.0.1:7878] (--token-env VAR | --token-file PATH) [--every DURATION]
                [--allow-remote-plaintext]
```

| Option | Default | Meaning |
|---|---|---|
| `--listen` | `127.0.0.1:7878` | Address and port. A non-loopback address is refused unless `--allow-remote-plaintext` is given |
| `--token-env` / `--token-file` | — (one is required) | Where the API token comes from (at least 16 characters, e.g. `openssl rand -hex 32`). It is never logged |
| `--every` | off | Also run every pipeline in file order, with this pause between rounds (`30s`, `5m`, `1h`) |
| `--allow-remote-plaintext` | off | Listen on a non-loopback address although the server has no TLS of its own |

**Exposing it.** The server speaks plain HTTP, so the bearer token is only as private as the network path. Keep
the default loopback address, and put a TLS reverse proxy (nginx, Caddy, a Kubernetes ingress) in front of it
when other machines need access. `--allow-remote-plaintext` is for trusted networks only.

## Authentication

Every endpoint except `GET /healthz` requires `Authorization: Bearer <token>`. A missing or wrong token gets
`401` with `WWW-Authenticate: Bearer`. The token is compared in constant time.

## Endpoints

| Method and path | Answer |
|---|---|
| `GET /healthz` | `200 {"status":"ok"}`, without authentication: for liveness probes |
| `GET /v1/pipelines` | Every pipeline: `name`, `mode`, `streams`, `running` (a run started by this server is in progress), `last_run` |
| `GET /v1/pipelines/{name}/runs?limit=20` | The latest runs, newest first, as in `syncforge --json history` (`limit` 1–1000) |
| `POST /v1/pipelines/{name}/runs[?resync=true]` | Starts a run in the background: `202 {"pipeline":…,"started":true,"resync":…}`. `409` while this server is already running the pipeline. Poll `…/runs` for the outcome |
| `GET /v1/pipelines/{name}/dead-letters?limit=20` | Dead letters, as in `syncforge --json dead-letters` |
| `GET /metrics` | Prometheus text format, below |

Errors are JSON: `{"error": "…"}`. An unknown pipeline gets `404`, a bad `limit` gets `400`, and a state store
that cannot be read gets `500`.

A run started through the API is an ordinary run. It takes the same locks, so a `syncforge run` of the same
pipeline elsewhere is refused while it runs, and the reverse holds too. It is recorded in the same state store.

## Metrics

All are gauges labelled `pipeline`. Except `syncforge_pipeline_running`, they are read from the state store when
scraped, so they also cover runs started by `syncforge run` or `run --every`, and they survive restarts.

| Metric | Meaning |
|---|---|
| `syncforge_info{version}` | Always 1 |
| `syncforge_pipeline_running` | 1 while a run started by this server is in progress |
| `syncforge_last_run_succeeded` | 1 if the latest finished run succeeded (a run in progress does not count) |
| `syncforge_last_run_timestamp_seconds` | When the latest finished run finished |
| `syncforge_last_run_duration_seconds` | Duration of the latest finished run |
| `syncforge_last_success_timestamp_seconds` | When the latest successful run finished: alert on its age |
| `syncforge_last_run_rows{kind}` | The latest finished run's `records_read`, `upserted`, `deleted`, `dead_lettered`, `superseded` |

Prometheus scrape configuration:

```yaml
scrape_configs:
  - job_name: syncforge
    authorization: { type: Bearer, credentials_file: /etc/prometheus/syncforge.token }
    static_configs: [ { targets: ["127.0.0.1:7878"] } ]
```

A useful alert: `time() - syncforge_last_success_timestamp_seconds > 3 * <schedule>`.
