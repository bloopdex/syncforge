# CLI reference

```
syncforge [--config FILE] [--json] [--log-format text|json] [--log-level debug|info|warn|error] <command>
```

| Global option | Default | Meaning |
|---|---|---|
| `-c, --config` | `syncforge.yaml` | Configuration file ([reference](configuration.md)) |
| `--json` | off | Print command results as JSON on stdout (for scripts and monitoring) |
| `--log-format` | `text` | Logs go to **stderr**, as text or JSON lines |
| `--log-level` | `info` | Minimum log level |

Results go to stdout and logs to stderr, so `syncforge --json run > report.json` captures only the report.

## Commands

### `validate`

Parses and validates the configuration without connecting to anything or reading secrets. Exit 0 when valid,
2 with every problem listed otherwise.

### `run`

```
syncforge run [-p PIPELINE] [--resync] [--every DURATION]
```

Synchronizes one pipeline, or every pipeline in file order. The report shows each stream's counts: rows read,
upserted, deleted, dead-lettered, batches, retries and recovered checkpoints.

- `--resync` forgets the stream checkpoints (in the destination and in the state store) and starts from the
  beginning. Use it after restoring or replacing a destination. SyncForge refuses to guess in that case.
- `--every 5m` repeats the run with that pause (`s`, `m`, `h`) until the process is stopped. Errors in one round are
  logged and the next round runs; `--resync` applies only to the first round.

### `status`

```
syncforge status [-p PIPELINE]
```

Each stream's stored checkpoint and the latest run of each pipeline.

### `history`

```
syncforge history [-p PIPELINE] [--limit 20]
```

Past runs: start time, status, duration, counts, and the error for failed runs. A run interrupted by a crash
appears as `failed` with `abandoned: …` once the next run starts.

### `reconcile`

```
syncforge reconcile [-p PIPELINE] [--stream DESTINATION_TABLE] [--page-size 5000] [--show 20]
```

Reads both sides in key order and compares every synchronized column of every row. For each stream it reports
`matching`, `missing_in_destination`, `extra_in_destination` and `different`, with up to `--show` example keys per
stream. Row values are never printed. It takes the pipeline's run lock, so it never races a run of the same
pipeline. Counts (not keys) are saved to the state store. On a source that is being written to, rows changed after
the last run show up as differences: run it right after a run, or read it as "what the next run will fix".

### `dead-letters`

```
syncforge dead-letters [-p PIPELINE] [--limit 50]
```

Records skipped under `on_invalid: dead_letter` (rejected by the destination) or `on_conflict: dead_letter` (the
destination row was changed by someone else): run, stream, key and the reason.

### `drop-slot`

```
syncforge drop-slot [-p PIPELINE]
```

For a `mode: cdc` pipeline: drops its replication slot on the source, so the source stops retaining WAL for it.
Use it when you retire the pipeline or pause it for long. The next run then refuses until `--resync`, which takes a
new snapshot. Prints whether a slot was dropped; dropping a slot that does not exist is not an error.

### `doctor`

```
syncforge doctor [-p PIPELINE]
```

Checks a pipeline end to end without synchronizing anything, and prints one line per check (`ok`, `WARN`,
`FAIL`):
- the state store;
- each source table (key, columns, replica identity for `cdc`);
- for `incremental`, whether an index starts with the cursor column;
- for `cdc`: `wal_level`, the `REPLICATION` privilege, the publication, and the slot (exists, WAL retained,
  `wal_status`);
- the run lock (held means a run is in progress);
- destination table compatibility;
- each checkpoint, compared with the state store.

It exits 1 if any check fails, and 0 otherwise, including with warnings. Like a run, it may create SyncForge's
bookkeeping tables in the destination, never yours. The slot lag warning starts at 1 GiB of retained WAL.

### `serve`

```
syncforge serve [--listen 127.0.0.1:7878] (--token-env VAR | --token-file PATH) [--every DURATION]
                [--allow-remote-plaintext]
```

Serves the token-guarded management API: run history, run triggers, dead letters and Prometheus metrics. With
`--every`, it also runs every pipeline on that schedule. See [the API reference](api.md). It refuses a
non-loopback address unless `--allow-remote-plaintext` is given, and a token shorter than 16 characters (exit 2).

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Success (`reconcile`: source and destination are equal) |
| 1 | A run or command failed (connection, authentication, schema, invalid record, conflict, state…), or `doctor` found a failing check. See stderr |
| 2 | The configuration is invalid |
| 3 | `reconcile` found differences |
| 4 | Another runner holds the pipeline's lock |

With several pipelines, `run` continues past a failed pipeline and exits with the most recent failure code.

## Environment

| Variable | Purpose |
|---|---|
| The names in `password_env` | Database passwords |
| `SYNCFORGE_FAILPOINT` | **Testing only.** Injects a crash or error at a named protocol step (see [testing](testing.md)). Never set it in production |
