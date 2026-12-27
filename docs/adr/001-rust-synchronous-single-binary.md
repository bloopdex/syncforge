# ADR-001 — Rust, synchronous code, one static binary

*Status: accepted · recorded 2026-12-27*

## Context

SyncForge's niche is "no infrastructure": one process, one file of configuration, no broker, no JVM. It talks
binary database protocols for hours at a time and must not crash or leak. The lab already ships Rust tools
(Weftcheck, Vaultline, Recall) with proven PostgreSQL, TLS (rustls) and SQLite patterns.

Alternatives: Go (equally viable, no lab precedent for database drivers), JVM (runtime weight contradicts the
niche), TypeScript (weaker for long-running binary protocol work). For concurrency: async/Tokio vs synchronous
code with OS threads.

## Decision

Rust (edition 2024, MSRV 1.89), `unsafe` forbidden workspace-wide. Code is synchronous: the `postgres` crate's
blocking client, `rusqlite`, OS threads where parallelism is needed. No async runtime in SyncForge's own code.

## Consequences

- One statically linked binary per platform. The release ships Linux musl and Windows builds.
- Simpler control flow for the checkpoint protocol, which is the correctness-critical part.
- Thousands of concurrent sockets would need a different design. No v1–v3 workload needs it; revisit if a
  connector does (recorded in the research risks).
