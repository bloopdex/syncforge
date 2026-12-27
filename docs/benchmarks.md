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
| `conflicts_{overwrite,detect}_{initial,unchanged_rerun}` | The full copy and rerun without and with conflict detection (`on_conflict: fail`, ADR-009) |
| `cdc_snapshot` / `_1pct_changed_one_txn` / `_single_row_txns` / `_no_change` | CDC: first run (slot + snapshot), then the log after one 1% `UPDATE`, after 1000 one-row transactions, and with nothing to read |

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

## v2 features — 2026-12-27, Windows 11, PostgreSQL 18.7 (local), release build, 100k rows

Raw output: `cargo run --release -p syncforge-bench -- 100000 conflicts,cdc`.

**CDC** (one run):

| Scenario | rows | time |
|---|---|---|
| `cdc_snapshot` (slot creation + full copy) | 100,000 | 1.678 s (59,597 rows/s), comparable to `full_pg_pg_initial` |
| `cdc_1pct_changed_one_txn` | 1,000 | 0.216 s |
| `cdc_single_row_txns` (1000 transactions) | 1,000 | 0.238 s |
| `cdc_no_change` | 0 | 0.071 s |

A run that reads the log costs about 0.07 s fixed (connections, discovery, slot checks), plus about
0.15–0.2 ms per change at this size. That time has not been profiled further.

**Conflict detection** costs one locked read of the current rows plus a bookkeeping row per written row
(ADR-009).

| Scenario | overwrite (2 runs) | detect, first build (1 run) | detect, after P2 (2 runs) |
|---|---|---|---|
| full initial | 1.815 / 1.769 s | 2.967 s | 3.433 / 3.240 s |
| full unchanged rerun | 1.602 / 1.673 s | 4.567 s | 3.577 / 3.479 s |

**P2 — rewriting unchanged bookkeeping rows (fixed).** The first build rewrote every row's hash on every run, even
when it was unchanged. A rerun was therefore slower than the initial copy. The upsert now updates only hashes that
differ (`WHERE row_hashes.row_hash <> EXCLUDED.row_hash`). The unchanged rerun went from 4.567 s to about 3.5 s
(−23%).

**Accepted:** detection costs about 1.8–2.1× overwrite at this size. The remaining cost is the locked read
(`FOR UPDATE` writes each locked tuple), the hash lookup and decoding the current rows. It has not been broken
down further. The lock stays: without it, an edit committed between the read and the upsert would be
overwritten silently. Detection is opt-in.

## 2.0.0 against 1.0.0 — 2026-12-27, paired, 100k rows

The v1.0.0 bench binary (built from the tag) and the 2.0.0 candidate, run alternately on the same machine.

| Scenario | 1.0.0 | 2.0.0 | change |
|---|---|---|---|
| full initial | 1.798 / 1.740 s | 1.742 / 1.778 s | within noise |
| full unchanged rerun | 1.681 / 1.579 s | 1.569 / 1.692 s | within noise |
| incremental initial | 1.707 / 1.733 / 1.791 / 1.731 / 1.778 s | 1.789 / 1.878 / 2.358 / 1.847 / 1.774 s | medians 1.733 → 1.847 s (+7%); high spread (one 2.36 s outlier). No per-row work was added on this path (per batch: one shared-pointer clone and a transform check), so not investigated further |
| incremental 1% / none | 0.095 / 0.089 s · 0.090 / 0.078 s | 0.090 / 0.085 s · 0.078 / 0.075 s | within noise |
| reconcile, first 2.0.0 candidate | 0.881 / 0.909 s | 0.979 / 0.930 s | +5–8% |
| reconcile, after P3 | 0.913 / 0.896 / 0.928 s | 0.959 / 0.943 / 0.923 s | +2–4% |
| PG → SQLite | 0.873 / 0.842 s | 0.945 / 0.804 s | within noise |

**P3 — reconcile cloned every source row (fixed).** Applying the stream's transform in `compare` copied each
source record, even with no transform. `Transform::record` now takes the record by value. The 2–4% that remains
is close to the run-to-run spread and was not investigated further. Neither difference was judged to warrant work before
release.
