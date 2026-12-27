# Benchmarks

Every number here was produced by `syncforge-bench` on the machine and date stated. No number is estimated or
copied from elsewhere. Optimizations are recorded as **paired** runs: the old and new binaries run back to back
against the same freshly seeded data, because absolute throughput on a developer workstation drifts by ±30%
between sessions.

## Running

```sh
cargo build --release -p syncforge-bench
SYNCFORGE_PG_BIN=/path/to/postgres/bin ./target/release/syncforge-bench [rows] [scenarios]
# scenarios (comma-separated, default all): full_pg_pg, batch_sizes, text_keys, incremental, conflicts, cdc,
#   reconcile, sqlite, latest, headroom, partition
```

The harness starts a throwaway PostgreSQL cluster (`fsync=off`, source and destination databases in the **same**
cluster), seeds synthetic rows (`orders`: bigint key, int, text, numeric, timestamptz, jsonb, bool; `accounts`: an
email text primary key), runs each scenario through the real engine, and prints one JSON line per scenario.
Because source and destination share one cluster and one disk, the numbers are a lower bound for a typical
two-host deployment, and `fsync=off` makes them an upper bound for commit cost. Compare runs only with each other.

On hosted runners: run the `bench` workflow (Actions → bench → Run workflow) with a row count and scenarios. It
runs on Linux and Windows; hosted runners are shared, so compare scenarios within one run only.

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
| `cdc_latest_snapshot` / `_1pct_changed_one_txn` | The CDC snapshot and a 1% change batch under `on_conflict: latest` (ADR-011): rows locked and their last writer read before applying |
| `headroom_*` | What parallel execution could buy (v3): a source scan alone, one copy, then four 100k-row tables as one four-stream pipeline, as four pipelines in series and as four pipelines on four threads (twice, interleaved) |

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

**Not done** (not a committed item). Only a database created with `C` collation, or an index declared `COLLATE "C"` on the key, lets
PostgreSQL skip the one sort per run. `doctor` does not suggest that index for large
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

## Parallel headroom (v3 decision) — 2026-12-27, 100k rows per table

The `headroom` scenario on three machines: the local Windows 11 machine (16 CPUs, PostgreSQL 18.7 portable) and
the hosted runners of `bench` run [52113048982](https://github.com/bloopdex/syncforge/actions/runs/52113048982)
(4 CPUs each; Ubuntu with PostgreSQL 18.7, Windows with PostgreSQL 17.12). Source and destination share one cluster,
so the concurrent case also competes for the same server.

| Scenario | local Windows (16 CPUs) | Linux runner (4) | Windows runner (4) |
|---|---|---|---|
| source scan only (1 table) | 0.37 s | 0.16 s | 0.42 s |
| full copy (1 table) | 1.69–1.78 s | 1.02 s | 3.15 s |
| 4 tables, 4 pipelines in series | 6.5–7.8 s | 4.01 / 4.21 s | 13.57 / 12.67 s |
| 4 tables, one 4-stream pipeline | 8.5–10.2 s | 4.00 / 4.18 s | 12.52 / 12.21 s |
| 4 tables, 4 pipelines on 4 threads | 1.98–2.48 s | 1.67 / 1.69 s | 6.69 / 6.41 s |
| 4 tables, one pipeline with `parallelism: 4` (built, ADR-010) | 2.15 / 1.93 s (same bench run, sequential pipeline: 8.47 / 8.72 s) | 1.72 / 1.70 s (same run, sequential: 8.05* / 4.07 s; series 4.18 / 4.10 s) | 5.72 / 5.41 s (same run, sequential: 11.39 / 11.91 s) |

- **Concurrent streams pay off:** 3.3–3.5× locally, 2.4× on the 4-CPU Linux runner, 2.0× on the Windows runner,
  with source and destination on the same server.
- **Overlapping a stream's read with its writes would not, on its own:** reading is 16–22% of a copy, so that bounds
  the saving.
- **The local machine's sessions slow down; the runners' do not.** Locally, one destination session gets ~1.8×
  slower per batch after 150–200 batches of 1000 rows (one table or several); the server's own `bind`/`execute`
  timings (`log_min_duration_statement`) double, backend memory does not grow, and a new connection restores the
  speed. v1.0.0 behaves the same (1M-row copy, paired: 26.3/31.4 s v1, 27.1/29.7 s v2), which is also why 1M rows
  now take ~27 s against the 18.3 s baseline above. Neither runner shows it (one pipeline ≈ pipelines in series), so
  it is a property of this machine's PostgreSQL build, not of SyncForge; not worked around.

Decision: v3.0.0 builds concurrent streams (`parallelism` per pipeline, each worker with its own source and
destination sessions; ADR-010) and measures partitioned snapshots of one large table before building them. Built:
the `headroom_4_streams_parallelism_4` row above is the engine itself, about 4× the sequential pipeline locally.
On the runners (`bench` run [52115092514](https://github.com/bloopdex/syncforge/actions/runs/52115092514), on
`2791ed2`): about 2.4× on Linux and 2.1× on Windows. *One Linux sequential run took 8.05 s against 4.07 s in the
second round; hosted runners are shared, and the comparison uses the series figures (4.1–4.2 s).

## Partitioned copy of one table (v3 decision) — 2026-12-27, 400k rows

`syncforge-bench 400000 partition`: one pipeline copying a 400k-row table, against four pipelines copying four
100k-row key ranges of it concurrently into the same destination table (simulated with one source table per
range; the engine does not split tables). Two rounds per run.

| Machine | one stream | 4 ranges concurrently |
|---|---|---|
| local Windows (16 CPUs) | 9.44 / 8.99 s, 9.45 / 8.50 s | 2.30 / 2.21 s, 2.23 / 2.21 s |
| Linux runner, run [52115821331](https://github.com/bloopdex/syncforge/actions/runs/52115821331) | 5.96 / 5.94 s | 5.16 / 2.96 s |
| Linux runner, run [52116270691](https://github.com/bloopdex/syncforge/actions/runs/52116270691) | 5.98 / 9.70 s | 2.85 / 2.82 s |
| Windows runner, run 52115821331 | 20.71 / 10.72 s | 7.61 / 6.40 s |
| Windows runner, run 52116270691 | 11.52 / 12.51 s | 5.96 / 12.64 s |

The local figures overstate the gain: one long destination session slows down on that machine (see above). On
Linux the split is about 2.1× in three rounds out of four (1.15× in the other); on Windows it varies from 1.0× to
2.7×. **Decision: not built in 3.0.0.** The gain is real on Linux but not consistent, and the feature needs a
source contract change (reads bounded above), per-range checkpoints and a sweep merged across ranges. Each of
those touches the crash-safety protocol. It stays a candidate for a 3.x release if a workload shows one table
dominating. Tables of different sizes are already spread over workers by `parallelism`.

## 3.0.0 against 2.0.0 — 2026-12-27, paired, 100k rows, sequential pipelines

The v2.0.0 bench binary (built from the tag) and the 3.0.0 candidate (`ebcdcc3`), run alternately, two rounds each,
on the local machine. `parallelism` is 1 here: this measures what every existing pipeline pays for 3.0.0 (one
stream lock taken and released per stream).

| Scenario | 2.0.0 | 3.0.0 |
|---|---|---|
| full initial | 1.725 / 1.879 s | 1.839 / 1.779 s |
| full unchanged rerun | 1.571 / 1.694 s | 1.724 / 1.633 s |
| incremental initial | 1.663 / 1.907 s | 1.723 / 1.697 s |
| incremental 1% / none | 0.082 / 0.100 s · 0.079 / 0.076 s | 0.088 / 0.089 s · 0.095 / 0.077 s |
| conflicts overwrite initial / rerun | 1.642 / 1.899 s · 1.521 / 1.695 s | 1.906 / 1.663 s · 1.772 / 1.509 s |
| conflicts detect initial / rerun | 3.037 / 3.054 s · 3.287 / 3.194 s | 3.383 / 3.100 s · 3.724 / 3.272 s |
| cdc snapshot | 1.731 / 1.682 s | 1.829 / 1.690 s |
| cdc 1% one txn / single-row txns / none | 0.181 / 0.180 · 0.333 / 0.332 · 0.169 / 0.123 s | 0.197 / 0.184 · 0.258 / 0.336 · 0.067 / 0.127 s |
| reconcile | 0.868 / 0.867 s | 0.885 / 0.879 s |
| PG → SQLite | 1.113 / 0.856 s | 1.085 / 0.899 s |

The first 3.0.0 round was 5–17% slower on several scenarios. The second matched or beat 2.0.0 on each of them,
so the spread between rounds is larger than any difference between versions. Reconcile is +1–2%. No regression
was found that warrants work. The per-stream lock adds two queries per stream per run, not per batch.

## 4.0.0 against 3.0.0 — 2026-12-27, paired, 100k rows

The v3.0.0 bench binary (built from the tag) and the 4.0.0 candidate (`ee85292`), run alternately on the local
machine (Windows 11, PostgreSQL 18.7, fsync off): two rounds of every scenario, and a third of `full_pg_pg` and
`cdc`. Seconds, rounds separated by `/`.

| Scenario | 3.0.0 | 4.0.0 |
|---|---|---|
| full initial | 1.734 / 1.705 / 1.680 | 2.184 / 1.790 / 1.742 |
| full unchanged rerun | 1.651 / 1.540 / 1.541 | 1.622 / 1.628 / 1.593 |
| incremental initial | 1.663 / 1.683 | 1.754 / 1.659 |
| incremental 1% / none | 0.080 / 0.079 · 0.075 / 0.073 | 0.081 / 0.083 · 0.081 / 0.077 |
| conflicts overwrite initial / rerun | 1.633 / 1.621 · 1.461 / 1.464 | 1.653 / 1.640 · 1.530 / 1.482 |
| conflicts detect initial / rerun | 3.113 / 2.937 · 3.339 / 3.144 | 3.062 / 3.089 · 3.250 / 3.125 |
| cdc snapshot | 2.125 / 1.663 / 1.698 | 1.683 / 1.662 / 1.729 |
| cdc 1% in one transaction | 0.212 / 0.179 / 0.178 | 0.216 / 0.213 / 0.212 |
| cdc single-row transactions | 0.339 / 0.331 / 0.292 | 0.268 / 0.379 / 0.265 |
| cdc no change | 0.124 / 0.124 / 0.061 | 0.078 / 0.125 / 0.064 |
| reconcile | 0.912 / 0.877 | 0.870 / 0.886 |
| PG → SQLite | 0.820 / 0.817 | 0.814 / 0.811 |
| new: cdc under `on_conflict: latest`, snapshot / 1% | — | 2.324 / 2.299 · 0.231 / 0.224 |

- Within the spread between rounds everywhere except **cdc with changes: about +30 ms per run**. The run now has
  one more batch (2 instead of 1): when the change log is exhausted, a checkpoint-only batch moves the slot to the
  server's flushed WAL. That is the v4 fix that stops slots retaining WAL of transactions that produced no rows.
  It is a cost per run, not per row, and it was kept.
- The first 4.0.0 full copy (2.18 s) was a cold-start outlier; the next two rounds match 3.0.0.
- `on_conflict: latest` costs about +37% on a snapshot (each segment's rows are locked and their last writer
  read before applying) and +5–8% on a 1% change batch, compared with plain cdc in the same session. It is
  opt-in and on by default only for bidirectional pipelines.

Raw output: `syncforge-bench 100000 full_pg_pg,incremental,conflicts,cdc,reconcile,sqlite,latest`.
