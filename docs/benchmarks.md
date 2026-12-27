# Benchmarks

Every number here was produced by `syncforge-bench` on the machine and date stated. No number is estimated or
copied from elsewhere. Optimizations are recorded as **paired** runs: the old and new binaries run back to back
against the same freshly seeded data, because absolute throughput on a developer workstation drifts by ±30%
between sessions.

## Running

```sh
cargo build --release -p syncforge-bench
SYNCFORGE_PG_BIN=/path/to/postgres/bin ./target/release/syncforge-bench [rows] [scenarios]
# scenarios (comma-separated, default all): full_pg_pg, batch_sizes, text_keys, incremental, reconcile, sqlite
```

The harness starts a throwaway PostgreSQL cluster (`fsync=off`, source and destination databases in the **same**
cluster), seeds synthetic rows (`orders`: bigint key, int, text, numeric, timestamptz, jsonb, bool; `accounts`: an
email text primary key), runs each scenario through the real engine, and prints one JSON line per scenario.
Because source and destination share one cluster and one disk, the numbers are a lower bound for a typical
two-host deployment, and `fsync=off` makes them an upper bound for commit cost. Compare runs only with each other.

## Scenarios

| Scenario | What it measures |
|---|---|
| `full_pg_pg_initial` | Full copy into an empty destination (batch 1000) |
| `full_pg_pg_unchanged_rerun` | Full rerun over identical data: every row is read and compared, none is written |
| `full_pg_pg_batch_{100,1000,5000}` | Batch-size sensitivity of the full copy |
| `full_pg_pg_text_key` | Full copy keyed by a text column (canonical bytewise order) |
| `incremental_initial` / `_1pct_changed` / `_no_change` | Cursor mode: first run, after updating 1% of rows, and with no changes |
| `reconcile_pg_pg` | Row-by-row comparison of source and destination |
| `full_pg_sqlite` | Full copy into a SQLite file |

## Baseline — 2026-12-27, Windows 11, x86_64, PostgreSQL 18.7 (local), release build

| Scenario | 100k rows | 1M rows |
|---|---|---|
| full initial | 1.891 s (52,894 rows/s) | 18.283 s (54,695 rows/s) |
| full unchanged rerun | 1.768 s | 25.149 s |
| batch 100 / 1000 / 5000 | 3.239 s / 1.645 s / 1.305 s | — |
| text key | 2.339 s | **91.799 s (10,893 rows/s)** |
| incremental initial / 1% / none | 1.843 s / 0.090 s / 0.085 s | — |
| reconcile | 0.806 s (124,011 rows/s) | 5.784 s (172,888 rows/s) |
| PG → SQLite | 0.831 s (120,370 rows/s) | — |

The text-key copy is 5× slower than the integer-key copy at 1M rows, while it was within 25% at 100k:
time grows faster than linearly. That shape led to finding P1.

## P1 — text-key paging was quadratic (fixed)

**Symptom.** Text-key throughput fell from 42,744 rows/s (100k) to 10,893 rows/s (1M).

**Cause.** Text keys must be read in bytewise order (`ORDER BY key COLLATE "C"`) so that every connector
agrees on key order; a database-collation order would make reconciliation and delete sweeps compare keys in two
different orders. The primary-key index uses the database's default collation, so it cannot serve a `COLLATE "C"`
order. Each page (`WHERE key > $last ORDER BY key COLLATE "C" LIMIT n`) became a parallel sequential scan plus a
top-N sort of the remaining table. `EXPLAIN (ANALYZE, BUFFERS)` at 200k rows showed 1,508 buffers and 22.9 ms per
page, against an index scan of 207 buffers for the same query in the native collation. Pages × table size makes
the run quadratic.

**Fix.** Ordered reads now declare one server-side cursor per run
(`BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; DECLARE … NO SCROLL CURSOR FOR … ORDER BY …`) and `FETCH` one
batch at a time (`crates/syncforge-postgres/src/conn.rs`). The server sorts once per run. The cursor is kept only
while the engine continues exactly where the last batch stopped. Any other position, error or reconnect re-declares it
from the requested position, so restart and retry semantics are unchanged. A side benefit: a full copy now reads one
consistent snapshot. The destination's reconcile/sweep scans use a separate read-only session, because a cursor's
transaction cannot share a session with apply transactions.

**Paired measurement (same session, same seed, baseline = commit `e42683f`):**

| Scenario | rows | before | after | change |
|---|---|---|---|---|
| text key | 1M | 95.112 s (10,514 rows/s) | 14.658 s (68,223 rows/s) | **6.5× faster** |
| full initial | 1M | 29.066 s | 28.477 s | unchanged (noise) |
| full unchanged rerun | 1M | 21.990 s | 21.977 s | unchanged |
| reconcile | 1M | 8.954 s | 9.552 s | 6.7% slower |
| reconcile | 100k (3 runs each) | 0.738 / 0.765 / 0.766 s | 0.812 / 0.815 / 0.821 s | ~6% slower |
| full initial, batches 100/1000/5000, incremental | 100k (3 runs each) | — | — | within run-to-run spread |

**Cost accepted.** Reconcile is about 6% slower on integer keys. The cursor returns rows over the text protocol
instead of the extended protocol. Text-key tables gain far more (6.5×, and the gain grows with table size).

**Not yet done.** Only a database created with `C` collation, or an index declared `COLLATE "C"` on the key, lets
PostgreSQL skip the one sort per run. The `doctor` diagnostics planned for v2 should suggest that index for large
text-keyed tables.

## Cost of the pre-release correctness fixes (D10–D12) — 2026-12-27, paired, 100k rows

The skip-identical-rows guard now compares text forms under `COLLATE "C"` (D11), and serde_json keeps numbers
exact (`arbitrary_precision`, D10). Old binary = commit `0443b3a`, new = `7a308dd`, two alternating runs each,
same machine and harness as above:

| Scenario | old (run 1 / run 2) | new (run 1 / run 2) | change |
|---|---|---|---|
| full initial | 1.776 s / 1.765 s | 1.910 s / 2.063 s | 8–17% slower |
| full unchanged rerun | 1.573 s / 1.540 s | 1.661 s / 1.682 s | 6–9% slower |
| reconcile | 0.913 s / 0.873 s | 0.907 s / 0.901 s | within noise |
| PG → SQLite | 1.202 s / 0.807 s | 0.846 s / 0.823 s | within noise (old run 1 is an outlier) |

Accepted: the old guard could not sync `json` columns at all and skipped case-only changes in `citext` columns.
No optimization was attempted; casting each column to text in the guard is the likely cost.
