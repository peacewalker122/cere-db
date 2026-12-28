# CereDB

CereDB is an experimental embedded storage engine and SQL database written in Rust. It is a playground for comparing storage engine designs—log-structured merge trees (LSM), WAL-indexed value logs, paged B-trees, and Raft-replicated state machines—inside one repository with a shared CLI REPL and optional TCP server.

> **Note:** CereDB is experimental and not production-hardened. This README is a high-level map of what exists today rather than a benchmark dump.

## What CereDB is (high level)

```text
                CLI REPL  or  Multi-client TCP server (--server-mode)
                                    │
            ┌───────────────────────┴───────────────────────┐
            ▼                                               ▼
       Key-Value (+ FTS)                                SQL mode
   (SET / GET / DELETE / BATCH,                     (--sql-mode, PostgreSQL
    DOC / FTS on standalone)                         dialect via sqlparser)
            │                                               │
   ┌────────┼────────┐                         ┌────────────┼────────────┐
   ▼        ▼        ▼                         ▼            ▼            ▼
Exp. WAL   KV2    RaftKV2                   cf-lsm        btree     RaftSqlDB
(default) (legacy) (--raft-mode)           (default)   (--sql-backend  (--raft-mode)
                                                         btree)
```

Every mode runs over its own isolated, mutually exclusive on-disk format. There is no automatic migration between engines, and opening an unknown or mixed directory fails before initialization.

| Mode | Use it when you want… |
|---|---|
| **Key-Value (standalone)** | Embedded KV (`SET`/`GET`/`DELETE`/`BATCH`) plus exact-term/BM25 full-text search (`DOC`/`FTS`). New directories use `ExperimentalEngine`; existing `KV2` roots stay `KV2`. |
| **Key-Value (Raft)** | Multi-node replicated KV via OpenRaft (`--raft-mode`). Raw KV only; no `BATCH` or FTS. |
| **SQL (standalone)** | Partitioned PostgreSQL-dialect tables backed by either a **Column Family LSM** (`cf-lsm`, default) or **one 4 KiB paged B-tree file per partition** (`btree`). |
| **SQL (Raft)** | Multi-node OpenRaft consensus over CF-LSM with a dedicated segmented Raft WAL, atomic `BEGIN`/`COMMIT`/`ROLLBACK` replication, snapshots, and follower forwarding. |

## Engine comparison

| Engine / Mode | How to open | Root marker | Storage model | Value & index layout | WAL / Durability | Replication | Supported APIs |
|---|---|---|---|---|---|---|---|
| **`ExperimentalEngine`** | Default CLI on empty dir | `EXPERIMENTAL-WAL-VALUES` | WAL-indexed value log + LSM | Values live in retained generation WAL; LSM stores 107-byte value references | Retained generation WAL; full replay on reopen; space reclaimed only by explicit `clean()` | Single-node | KV, atomic `BATCH`, FTS |
| **`KV2`** | Existing KV2 dir, or `KV2::open` | *(none — WAL/SSTable/MANIFEST)* | Classic LSM-tree | Keys and values stored directly in memtable (`SkipMap`) and SSTables | WAL + manifest checkpoints; old WAL segments removed after checkpoint validation | Single-node | KV, atomic `BATCH`, FTS |
| **`RaftKV2`** | `--raft-mode` (without `--sql-mode`) | `raft/` subdir + KV2 | Replicated KV2 | OpenRaft log store & state machine feeding `KV2`'s write path | Raft log + KV2 WAL | Multi-node (OpenRaft) | Raw KV only (no `BATCH`, no FTS) |
| **`cf-lsm`** *(SQL default)* | `--sql-mode` (or `--sql-backend cf-lsm`) | `CEREDB-CF-LSM-V1` | Column Family LSM | Shared WAL & `MANIFEST`; isolated `sstable/cf-<id>/level-<n>/` per table/partition (reuses Block/Bloom/SparseIndex codecs) | Shared WAL; optional group commit, preallocated WAL, bg flush/compaction, block cache | Single-node | SQL, DDL/DML, partitioning, optional secondary indexes & binary batch |
| **`btree`** | `--sql-mode --sql-backend btree` | `CEREDB-SQL-V1` | Slotted paged B-tree | `catalog.db` (`file_id = 0`) + one 4 KiB paged B-tree file per partition (`partitions/<id>.db`), CRC32 pages, overflow chains, in-file freelist | Shared Physical Full-Page-Image (FPI) redo WAL (`wal/sql.wal`) | Single-node | SQL, DDL/DML, partitioning, optional group commit |
| **`RaftSqlDatabase`** | `--sql-mode --raft-mode` | `CEREDB-RAFT-SQL-V1` | Replicated CF-LSM | `raft-wal/` (`SegmentedRaftLogStore`), `state/` (CF-LSM), `raft-snapshots/` (CRC32 `RFSN` snapshots) | Segmented `RFWL` Raft WAL (`fsync` or `quorum-mem`); optional single-WAL mode skipping local CF-LSM WAL | Multi-node (OpenRaft 0.9.24) | SQL, multi-statement `BEGIN`/`COMMIT`/`ROLLBACK`, leader forwarding, linearizable or stale reads, optional secondary indexes & binary batch |

### Key differences between the engines

- **`ExperimentalEngine` vs `KV2` (KV engines):**
  - `KV2` writes values inline into SSTables, so compaction rewrites values over time and reads go straight to the SSTable block.
  - `ExperimentalEngine` keeps values in the retained WAL and only puts fixed-size 107-byte references in the LSM index. That avoids rewriting large values during LSM compaction, but adds overhead for small values, makes point reads re-read the whole referenced WAL transaction, replays the retained log on reopen, and requires an explicit stop-the-world `clean()` (not exposed in the CLI) to reclaim space.
- **`cf-lsm` vs `btree` (SQL storage backends):**
  - `cf-lsm` is append-heavy and writes sorted runs (SSTables) organized by Column Family ID (`cf-0` for catalog, one CF per table/partition). Dropping a partition drops its CF directory directly. Reads check memtable + SSTables (with optional Bloom filters, block cache, and secondary index range scans).
  - `btree` updates 4 KiB slotted pages in place across one file per partition, backed by a Physical Full-Page-Image redo WAL so torn pages recover cleanly. Point reads and ordered scans traverse a B-tree directly without compaction, at the cost of in-place page splits, overflow chains, and freelist management.
- **`RaftKV2` vs `RaftSqlDatabase` (replicated modes):**
  - `RaftKV2` is the older KV-only OpenRaft wrapper around `KV2`.
  - `RaftSqlDatabase` pairs a generic `SegmentedRaftLogStore` (`RFWL` segments with torn-tail recovery and optional preallocation) with `cf-lsm`, replicating SQL DDL/DML and `BEGIN`/`COMMIT`/`ROLLBACK` transactions as single Raft log entries with real `RFSN` snapshots and transparent follower-to-leader HTTP forwarding.
- **Root isolation:** `KV2`, `ExperimentalEngine`, `CEREDB-CF-LSM-V1`, `CEREDB-SQL-V1`, and `CEREDB-RAFT-SQL-V1` are mutually exclusive. Every SQL and Raft config fails closed (`enabled: false` by default) in the library API before touching disk.

## Quick start

Requires a Rust toolchain supporting the 2024 edition (and `protobuf-compiler` in minimal CI containers).

```bash
git clone https://github.com/peacewalker122/cere-db.git
cd cere-db

# Standalone KV + FTS REPL (opens ExperimentalEngine for a new dir)
cargo run -- --data-dir ./data

# Standalone SQL REPL (defaults to cf-lsm; pass --sql-backend btree for paged B-trees)
cargo run -- --sql-mode --data-dir ./sql-data
cargo run -- --sql-mode --sql-backend btree --data-dir ./sql-btree-data

# Multi-client TCP server over SQL mode (default bind: 127.0.0.1:6380)
cargo run -- --sql-mode --server-mode --server-bind 127.0.0.1:6380 --data-dir ./sql-data
```

See `cargo run -- --help` for the full flag list. Note that `src/main.rs` prints configuration errors and exits with code `0` on invalid flag combinations.

## SQL mode

SQL mode is opt-in (`--sql-mode` in the CLI, or `SqlDatabase::open(path, SqlConfig::column_family_lsm())` / `SqlConfig::paged_btree()` in Rust). It parses SQL using `sqlparser` with `PostgreSqlDialect`.

### Example session

```sql
CREATE TABLE orders (
    id BIGINT NOT NULL,
    region TEXT NOT NULL,
    note TEXT,
    PRIMARY KEY (id, region)
) PARTITION BY RANGE (id);

CREATE TABLE orders_2026 PARTITION OF orders FOR VALUES FROM (0) TO (1000);
CREATE TABLE orders_default PARTITION OF orders DEFAULT;

INSERT INTO orders VALUES (42, 'us', 'first');
EXPLAIN SELECT id, note FROM orders WHERE id = 42 AND region = 'us';
SELECT id, note FROM orders WHERE id BETWEEN 0 AND 999 ORDER BY id DESC LIMIT 10;
UPDATE orders SET id = 1500 WHERE id = 42;
DELETE FROM orders WHERE id = 1500;
DROP TABLE orders CASCADE;
```

### What is supported

- **Types:** `INT`, `BIGINT`, `DOUBLE`, `BOOLEAN`, `TEXT`, `BLOB`/`BYTEA`, and `TIMESTAMP` (stored as UTC microseconds since epoch).
- **Tables & partitioning:** unpartitioned tables (1 CF or 1 `.db` file), or single-column `NOT NULL` `RANGE` / `LIST` partitioned tables with an optional `DEFAULT` partition. `PRIMARY KEY` is required and must include the partition key (`DOUBLE` is disallowed in primary and partition keys).
- **Atomicity:** every DDL and DML statement commits atomically via the shared WAL. Cross-partition `UPDATE` moves execute atomically in a single commit. Uncommitted torn tails stop recovery cleanly; corrupt frames before a later valid commit fail closed.
- **Queries & plans:** direct `SELECT` works on child partitions; writes go through the parent table. `EXPLAIN` shows partition pruning and scan access. Adding a partition fails if `DEFAULT` already holds matching rows.
- **Distributed Raft SQL:** combine `--sql-mode --raft-mode` for 3+ node OpenRaft consensus. Multi-statement `BEGIN`/`COMMIT`/`ROLLBACK` sessions execute as one Raft log entry (and TCP server sessions clear uncommitted buffers on `ROLLBACK`, `EXIT`, or disconnect). Reads are linearizable (`ReadIndex`) by default; `--sql-read-local` opts into local follower reads.
- **Sharded Multi-Raft (library API):** `MultiRaftCluster` / `MultiRaftConfig` (`src/sql/multi_raft/mod.rs`) runs multiple independent OpenRaft groups across logical nodes with staggered preferred leaders.

### On-disk layouts

```text
cf-lsm (CEREDB-CF-LSM-V1)                  btree (CEREDB-SQL-V1)
├── CEREDB-CF-LSM-V1                       ├── CEREDB-SQL-V1
├── LOCK                                   ├── LOCK
├── MANIFEST                               ├── catalog.db                 # file_id = 0
├── wal/00000000000000000000.log           ├── wal/sql.wal                # shared FPI redo WAL
└── sstable/                               └── partitions/
    ├── cf-00000000000000000000/ (catalog)     ├── 00000000000000000001.db
    └── cf-00000000000000000001/ (table)       └── 00000000000000000002.db
        ├── level-0/sstable-....dat
        └── level-1/sstable-....dat
```

```text
raft-sql (CEREDB-RAFT-SQL-V1)
├── CEREDB-RAFT-SQL-V1
├── raft-wal/          # SegmentedRaftLogStore (META + RFWL .rlog segments)
├── state/             # CF-LSM state machine (catalog + table/partition CFs)
└── raft-snapshots/    # CRC32-checked RFSN snapshots
```

### Current limits

- Single-writer / concurrent-reader OS-locked access (`LOCK` file); native filesystem only (no WASM build).
- No joins, subqueries, aggregates, `ALTER TABLE`, or `VACUUM`.
- `UPDATE SET` accepts literal assignments only.
- Secondary indexes (`CREATE INDEX` / `DROP INDEX`) are opt-in via `--sql-secondary-indexes`.

## Key-Value mode & full-text search

Standalone KV mode supports raw key-value commands and explicit document indexing in the same database:

```text
SET greeting "hello world"
GET greeting
DELETE greeting
BATCH SET greeting "hello again" SET visits 1 DELETE obsolete

DOC PUT article-1 "Rust stores text as UTF-8 bytes"
DOC GET article-1
FTS AND "rust text"
FTS OR "utf-8 bytes"
FTS RANK AND "rust text"
DOC DELETE article-1
EXIT
```

- `BATCH` submits all operations on the line as one atomic, durable engine batch (last op wins for repeated keys). Backends without batch support (including `RaftKV2`) return an explicit error instead of falling back.
- `DOC`/`FTS` tokenize valid UTF-8 into lowercased Unicode alphanumeric terms inside a reserved versioned key namespace. Exact-term AND/OR matching and BM25 ranking (`k1=1.2`, `b=0.75`) are supported; there is no stemming, stop-word removal, or phrase search. Raw `SET`/`BATCH` writes do not update the FTS index.
- `FtsIndex::put_documents` batches up to 256 docs / 4 MiB input / 8 MiB encoded mutations / 16,384 mutations atomically, and requires `AsyncKVEngine::await_pending_writes`. Only one open `FtsIndex` per database is supported.

## Multi-client server & opt-in flags

All performance, indexing, and server features are opt-in and default to fail-closed (`enabled: false` / `fsync`):

| Flag | Scope | What it enables |
|---|---|---|
| `--server-mode` | All modes | TCP server (`--server-bind`, default `127.0.0.1:6380`, `--server-max-clients`, default `128`) using bounded line-request / length-prefixed response framing. Built on pluggable `TaskSpawner` and `ClientTransport` traits in `src/server/`. |
| `--sql-group-commit` | SQL / Raft SQL | Coalesces concurrent DML writes into a single shared WAL commit (or Raft proposal) with DDL barriers and per-statement error isolation. |
| `--sql-group-commit-delay-us <N>` | SQL / Raft SQL | Optional coalescing delay window in microseconds (requires `--sql-group-commit`). |
| `--sql-bg-maintenance` | CF-LSM | Background frozen-memtable flush and compaction worker. |
| `--sql-wal-prealloc` | CF-LSM / Raft WAL | Zero-filled preallocated WAL segments using `sync_data()`. |
| `--sql-block-cache` | CF-LSM | Block cache (`--sql-block-cache-mb`, default `256`, or `--sql-block-cache-auto`). |
| `--sql-secondary-indexes` | SQL / Raft SQL | `CREATE INDEX` / `DROP INDEX` with per-partition index files and bounded range scans. |
| `--sql-binary-batch` | SQL / Raft SQL | Zero-SQL-parse `BinaryAppendBatch` / `BinaryIndexFetch` API with cross-partition k-way merge. |
| `--sql-read-local` | Raft SQL | Opt into local (potentially stale) follower reads instead of linearizable `ReadIndex`. |
| `--raft-single-wal` | Raft SQL | Skip the local CF-LSM WAL and rely on the Raft WAL + atomic multi-CF checkpoints. |
| `--raft-async-checkpoint` | Raft SQL | Asynchronous checkpointing (requires `--raft-single-wal`). |
| `--raft-binary-rpc` | Raft SQL | Binary TCP framing for inter-node Raft RPCs. |
| `--raft-durability fsync\|quorum-mem` | Raft SQL | Strict per-batch `fdatasync` (`fsync`, default) or OS page-cache quorum replication (`quorum-mem`). Metadata, votes, and segment creation stay `sync_all()`. |

Example 3-node Raft SQL launch (node 1):

```bash
cargo run -- \
  --sql-mode --raft-mode --raft-init \
  --raft-node-id 1 \
  --raft-http-bind 127.0.0.1:21001 \
  --raft-peers "2:127.0.0.1:21002,3:127.0.0.1:21003" \
  --server-mode --server-bind 127.0.0.1:6380 \
  --data-dir ./raft-sql-1
```

## Testing & verification

```bash
cargo test --lib
cargo test --test integration
```

Integration tests include property-based suites built with `hegeltest` covering differential models, crash/corruption recovery, partition pruning, root isolation, group commit, Raft log/cluster invariants, and secondary indexes:

- `tests/integration/properties.rs` (`KV2`, `ExperimentalEngine`, `FtsIndex`, CLI parser)
- `tests/integration/sql_properties.rs` (paged B-tree, FPI WAL, SQL on `btree`)
- `tests/integration/cf_lsm_properties.rs` (CF-LSM, prealloc WAL, bg maintenance, SQL on `cf-lsm`)
- `tests/integration/multi_client_properties.rs` (TCP server, group commit, serializability)
- `tests/integration/raft_sql_properties.rs` (`SegmentedRaftLogStore`, 3-node replication, snapshots, failover)
- `tests/integration/secondary_index_properties.rs` (composite secondary indexes, binary batch, single-WAL durability)

```bash
cargo test --test integration cf_lsm_properties
HEGEL_TEST_CASES=200 cargo test --test integration raft_sql_properties
```

## Benchmarks & deeper docs

Benchmarks live outside this README so the overview stays readable:

- Storage module & end-to-end harness: `cargo bench --bench storage -- --run` — see [benches/storage/README.md](benches/storage/README.md).
- Experimental WAL value storage format & matched comparison harness: [docs/experimental-wal-storage.md](docs/experimental-wal-storage.md).
- Standalone comparison examples under `examples/`: `experimental_compare`, `outbox_replay`, `kafka_outbox_bench`, and `raft_sql_cluster`.
- Interactive architecture / anatomy files (if generated locally): [docs/anatomy/](docs/anatomy/).
- Paged B-tree notes: [docs/paged-btree-implementation-guide.md](docs/paged-btree-implementation-guide.md) and [docs/handling-large-data-in-btree.md](docs/handling-large-data-in-btree.md).
