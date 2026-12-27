# Architecture decision records

| ADR | Decision |
|---|---|
| [001](001-rust-synchronous-single-binary.md) | Rust, synchronous code, one static binary |
| [002](002-checkpoint-in-the-destination-transaction.md) | The checkpoint commits with the data, in the destination |
| [003](003-canonical-model-lossless-or-refuse.md) | A lossless canonical model: convert exactly or refuse |
| [004](004-no-ddl-on-user-tables.md) | No DDL on user tables |
| [005](005-ordered-reads-bytewise-keys-server-side-cursors.md) | Bytewise key order, read through server-side cursors |
| [006](006-run-exclusion-with-destination-native-locks.md) | One runner per pipeline, enforced by destination-native locks |
| [007](007-v1-scope-one-way-state-sync.md) | v1 is one-way state synchronization; reconciliation is a full ordered comparison |
| [008](008-cdc-with-peek-and-advance.md) | CDC peeks a logical replication slot and advances it only after the destination commit |
| [009](009-conflict-detection-with-last-written-row-hashes.md) | Conflicts are detected against a hash of the last-written row, kept in the destination |
| [010](010-concurrent-streams-with-per-stream-locks.md) | Streams run concurrently in workers with their own sessions, each stream fenced by its own lock |
| [011](011-bidirectional-sync-with-origins-and-commit-times.md) | Bidirectional sync: replication origins stop echoes, commit times pick the winner, deletes always win |
| [012](012-management-api.md) | A token-guarded HTTP management API that reads everything from the state store |
| [013](013-stable-interfaces-in-4x.md) | What 4.x keeps stable, how it grows without breaking, and why there is no config v2 |

Format: context (with the alternatives considered), decision, consequences. New decisions get the next number;
superseded ones stay and are marked.
