# CereDB

CereDB is an experimental embedded key-value store written in Rust. Single-node mode persists data with a write-ahead log (WAL) and SSTables. Optional Raft mode adds multi-node replication. Optional SQL mode adds a PostgreSQL-dialect SQL engine backed by either a Column Family LSM (default) or one paged B-tree file per partition. The project includes a command-line REPL for trying each mode.

## Install and run

Install a Rust toolchain with Rust 2024 edition support, then run:

```bash
git clone https://github.com/peacewalker122/cere-db.git
cd cere-db
cargo run -- --data-dir ./data
```

Cargo builds the project and starts the REPL. The `./data` directory stores database files.

## Use

Enter commands at the prompt:

```text
SET greeting "hello world"
GET greeting
DELETE greeting
BATCH SET greeting "hello again" SET visits 1 DELETE obsolete
EXIT
```

`BATCH` accepts a sequence of `SET <key> <value>` and `DELETE <key>` operations
on one line. Quote keys or values containing whitespace. The full line is
validated before execution, then submitted as one engine batch; it is not
implemented as sequential CLI writes. KV2 applies batches atomically and
durably, preserving operation order (the final operation for a repeated key
wins). Backends without batch support, including the current Raft backend,
return an explicit unsupported-operation error rather than falling back to
individual writes.

Raft mode is available with `--raft-mode`. See `cargo run -- --help` for CLI options. Raft support is experimental and not production-hardened.

## Full-text search

Single-node CLI mode also supports explicit document indexing:

```text
DOC PUT article-1 "Rust stores text as UTF-8 bytes"
DOC GET article-1
FTS AND "rust text"
FTS OR "utf-8 bytes"
FTS RANK AND "rust text"
FTS RANK OR "utf-8 bytes"
DOC DELETE article-1
```

Document IDs are non-empty. Text is tokenized into Unicode alphanumeric terms,
lowercased, and deduplicated; Boolean search uses exact AND or OR term matching,
orders results by document ID, and returns at most 100 documents per command.
Ranked search uses the same query normalization and AND/OR matching, with
positive BM25 IDF and defaults `k1=1.2`, `b=0.75`. It materializes and scores
all matching candidates, sorts by descending score with ascending document ID
ties, then applies the 100-result CLI limit; it does not use WAND or top-k
pruning and makes no performance promises. Documents must contain valid UTF-8
for indexing. `SET`, `GET`, `DELETE`, and `BATCH` remain
raw key-value operations and do not update the search index automatically.

The search index and documents persist in a reserved, versioned key namespace
inside the same database and are updated atomically by document commands. Do
not use that reserved namespace for raw keys. The index is managed by one open
`FtsIndex` at a time; separate independently opened writers to the same database
are not coordinated. The current CLI's Raft backend supports raw key-value
commands but reports document and search commands as unsupported.

`AsyncKVEngine::await_pending_writes` is the completion barrier used by FTS
before loading or querying persisted index state. Implementations must wait for
all writes admitted before the barrier to finish publishing their running
state, or return an error when they cannot guarantee that. The default is
unsupported, so custom engines used with `FtsIndex` must implement the barrier;
it does not prevent writes admitted after the barrier from racing.

The public `FtsIndex::put_documents` method indexes a document batch atomically
in one format-2 write batch. It accepts at most 256 documents, 4 MiB of input
document bytes, 8 MiB of encoded mutations, and 16,384 mutations. All input
must be valid UTF-8; repeated document IDs use the final occurrence in the
batch. The method returns only after the underlying batch's durable completion,
so a successful return is the acknowledgment for the whole batch. Cancellation
before that acknowledgment does not establish whether the write committed;
callers that need certainty should reopen/read the affected IDs rather than
assuming cancellation rolled it back. Larger logical imports should be split
into multiple calls and are therefore not atomic as one whole import.

Use document batches when one caller has a set of FTS documents to index:
tokenization and index-state updates are prepared for the batch before one
atomic storage write. Group commit instead benefits overlapping independent
durable writer calls by coordinating their WAL synchronization; sequential FTS
batching and concurrent writer group commit are different workload shapes.
Neither guarantees a performance improvement. Raw `SET`/`BATCH` key-value
operations still do not update the FTS index; use `DOC PUT` or the FTS library
API for searchable documents.

This is exact-term retrieval, not phrase search or a full GIN-compatible
implementation: it has no stemming, stop-word processing, or compatibility
with PostgreSQL GIN. Corpus statistics are updated in the same atomic batch as
document/index records. The FTS format change requires rebuilding existing
indexes before opening them; there is no automatic migration or data deletion.
The library API allows search limits up to 1000; posting scans and ranked
candidate materialization are not bounded by the result limit.

## Experimental WAL value storage

New standalone CLI databases use `ExperimentalEngine` by default. Existing KV2 roots keep
their format and records without conversion; unknown or mixed roots are rejected before
initialization. This CLI default does not change the `KV2` library API, and `--raft-mode`
continues to use `RaftKV2`, which does not support this format.

`ExperimentalEngine` is a format-incompatible alternative that keeps values in
the retained WAL and stores fixed-size value references in the LSM index. It is
single-node, has no Raft support, retains the full committed generation log (so reopen
replays it), and reclaims space only through an explicit full-rewrite `clean()` whose
stop-the-world pause, peak space, and rewrite bytes are part of its cost. The CLI does not
run `clean()` automatically and has no clean command. Existing `KV2` data cannot be opened
by it, and there is no migration.

A 107-byte reference per live record is pure overhead and is larger than a 64-byte value,
so small values can look worse. A point read re-reads and validates the whole referenced
WAL transaction, so read cost scales with transaction bytes rather than value bytes. Any
ingest or space benefit is a workload-dependent hypothesis, not a promise. See
[experimental WAL value storage](docs/experimental-wal-storage.md) for the format, timing
contract, matched comparison harness, and limitations.

The comparison harness needs a fresh run directory (absent or empty) and never deletes or
reuses existing paths:

```bash
cargo build --example experimental_compare
./target/debug/examples/experimental_compare --pilot \
  --data-dir target/bench-data/pilot-$(date +%s)
```

## SQL mode (Column Family LSM or paged B-trees)

SQL mode is opt-in and runs in its own isolated storage format:

```bash
cargo run -- --sql-mode --data-dir ./sql-data
cargo run -- --sql-mode --sql-backend cf-lsm --data-dir ./sql-lsm-data
cargo run -- --sql-mode --sql-backend btree --data-dir ./sql-btree-data
```

`--sql-mode` runs standalone SQL or combines with `--raft-mode` for distributed Raft SQL consensus (see below). `--sql-backend` selects `cf-lsm` (default) or `btree`. The library API (`SqlDatabase::open(path, SqlConfig::column_family_lsm())` or `SqlConfig::paged_btree()`) fails closed when `SqlConfig::default()` (`enabled: false`) is passed, before touching disk.

Each backend uses its own root marker and exclusive `LOCK` file, and all four roots (`KV2`, `ExperimentalEngine`, `CEREDB-CF-LSM-V1`, `CEREDB-SQL-V1`) are mutually exclusive:

- **`cf-lsm` (`CEREDB-CF-LSM-V1`, default):** dedicated Column Family LSM reusing CereDB's `Block`/`BloomFilter`/`SparseIndex`/`SSTableFooter` codecs, with a shared WAL and `MANIFEST` and isolated `sstable/cf-<id>/level-<n>/sstable-<file_id>.dat` directories per partition (so `DROP PARTITION` removes its CF directory directly and cold CFs are flushed when reclaiming retained WAL segments).
- **`btree` (`CEREDB-SQL-V1`):** `catalog.db` (`file_id = 0`) plus one 4 KiB slotted paged B-tree file per partition (`partitions/<file_id>.db`) with per-page CRC32 checksums, overflow page chains, an in-file freelist, and a shared Physical Full-Page-Image redo WAL (`wal/sql.wal`).

```text
<cf-lsm-dir>/
  CEREDB-CF-LSM-V1
  LOCK
  MANIFEST
  wal/
    00000000000000000000.log
  sstable/
    cf-00000000000000000000/   # catalog CF
      level-0/sstable-....dat
    cf-00000000000000000001/   # partition or unpartitioned table CF
      level-0/sstable-....dat
      level-1/sstable-....dat
```

```text
<btree-dir>/
  CEREDB-SQL-V1
  LOCK
  catalog.db                  # file_id = 0 (schemas, schema_version, partitions, next file_id)
  wal/
    sql.wal                   # shared Physical Full-Page-Image redo WAL
  partitions/
    00000000000000000001.db   # one 4 KiB slotted paged B-tree file per partition or unpartitioned table
    00000000000000000002.db
```

In both backends, every DDL and DML statement is committed atomically via the shared WAL; uncommitted torn tails stop recovery cleanly while corrupt frames preceding a later valid commit fail closed.

SQL parsing uses `sqlparser` with `PostgreSqlDialect`:

```sql
CREATE TABLE orders (id BIGINT NOT NULL, region TEXT NOT NULL, note TEXT, PRIMARY KEY (id, region)) PARTITION BY RANGE (id);
CREATE TABLE orders_2026 PARTITION OF orders FOR VALUES FROM (0) TO (1000);
CREATE TABLE orders_default PARTITION OF orders DEFAULT;
INSERT INTO orders VALUES (42, 'us', 'first');
EXPLAIN SELECT id, note FROM orders WHERE id = 42 AND region = 'us';
SELECT id, note FROM orders WHERE id BETWEEN 0 AND 999 ORDER BY id DESC LIMIT 10;
UPDATE orders SET id = 1500 WHERE id = 42;
DELETE FROM orders WHERE id = 1500;
DROP TABLE orders CASCADE;
```

Supported types are `INT`, `BIGINT`, `DOUBLE`, `BOOLEAN`, `TEXT`, `BLOB`/`BYTEA`, and `TIMESTAMP` (stored as UTC microseconds since epoch). Both unpartitioned tables (1 file) and single-column `NOT NULL` `RANGE` or `LIST` partitioned tables (plus optional `DEFAULT`) are supported. `PRIMARY KEY` is required and must include the partition key (`DOUBLE` is disallowed in primary and partition keys). Direct `SELECT` works on child partitions while writes go through the parent table; adding a new partition is rejected if `DEFAULT` already holds matching rows; `UPDATE` moving a row across partitions executes atomically via the shared WAL.

Current limits: single-writer / concurrent-reader OS-locked access, native filesystem only (not yet ported to WASM), literal-only `UPDATE SET` assignments, no joins, subqueries, aggregates, secondary indexes, `ALTER TABLE`, or `VACUUM`. `src/main.rs` prints an error and returns exit code `0` on invalid flag combinations, matching existing CLI behavior.

## Multi-client server & SQL group commit

All flags below are opt-in (fail-closed `enabled: false` by default):

```bash
cargo run -- --sql-mode --sql-group-commit --sql-bg-maintenance --sql-wal-prealloc --sql-group-commit-delay-us 500 --server-mode --server-bind 127.0.0.1:6380 --data-dir ./sql-data
cargo run -- --server-mode --server-bind 127.0.0.1:6380 --server-max-clients 128 --data-dir ./data
cargo run -- --raft-mode --server-mode --server-bind 127.0.0.1:6380 --data-dir ./raft-data
```

`src/server/` provides plug-and-play abstractions shared across `SqlEntrypoint` and `KvEntrypoint` (`ExperimentalEngine+FTS`, `KV2+FTS`, `RaftKV2`):

- `TaskSpawner` (`TokioSpawner` for production, `DeterministicSpawner` for single-threaded schedule-driven tests).
- `ClientTransport` (`TcpTransport` bounded line-request / length-prefixed `<STATUS> <bytes>\n<payload>\n` response framing, and `InProcessTransport`).
- `MultiClientServer` spawning one task per accepted client up to `max_clients`, with graceful shutdown and `ServerMetricsSnapshot`.
- `GroupCommitConfig` (`--sql-group-commit`, optional `--sql-group-commit-delay-us` coalescing window): FIFO SQL write admission that coalesces concurrent DML into one shared WAL commit/sync (with DDL barriers and per-statement constraint isolation).
- CF-LSM `BackgroundMaintenanceConfig` (`--sql-bg-maintenance`) and `WalPreallocateConfig` (`--sql-wal-prealloc`): opt-in frozen-memtable background flush/compaction worker and persistent zero-filled preallocated WAL segments using `sync_data()`. Default `CfLsmConfig` thresholds are 16 MiB memtable/SSTable/WAL segments (`max_level0_files: 4`, `level_base_bytes: 64 MiB`, `max_retained_wal_segments: 4`).

## Outbox replay benchmark (NVMe `btrfs` vs PostgreSQL 17)

```bash
cargo build --release --example outbox_replay
./target/release/examples/outbox_replay --backend cf-lsm --optimized --via-tcp --work-dir target/outbox-bench-tmp
```

On NVMe `btrfs` (`i5-1135G7`, exact PG17 scale — keep `--work-dir` off `tmpfs` `/tmp`):

| Variant | `partitioned_cycle` (1c, 3k) | `partitioned_write` (8c, 16k, 12.8 KB) | `partitioned_write_small` (8c, 16k, `{}`) | `consumer_end_to_end` (5×500) |
|---|---:|---:|---:|---:|
| PostgreSQL 17 (Podman `btrfs`) | 137.24 TPS | 582.18 TPS | 543.53 TPS | 27,078 eps |
| CF-LSM Direct (1 MiB) | 121.79 TPS | 115.71 TPS (p99 349.4 ms) | 158.69 TPS (p99 396.7 ms) | 31,496 eps |
| CF-LSM +GC +TCP (1 MiB) | 135.26 TPS | 285.70 TPS (p99 279.5 ms) | 559.64 TPS (p99 19.5 ms) | 25,993 eps |
| CF-LSM +`bg_maint` +`wal_prealloc` (`delay_us=0`) +TCP | 135.78 TPS | 532.96 TPS (p99 30.7 ms) | 562.61 TPS (p99 19.6 ms) | 28,698 eps |
| CF-LSM +`--optimized` (`delay_us=500`) +TCP | 88.39 TPS | 794.43 TPS (p99 21.4 ms, avg_b 8.00) | 887.59 TPS (p99 12.4 ms, avg_b 8.00) | 21,164 eps |

## Distributed Raft SQL & pluggable Raft WAL

Both `RaftWalConfig` (`src/storage/raft_wal/mod.rs`) and `RaftSqlConfig` (`src/sql/raft/`) fail closed (`enabled: false` by default).

- `SegmentedRaftLogStore<C>` implements OpenRaft 0.9.24 `RaftLogStorage<C>` generically for any `C: RaftTypeConfig<NodeId = u64>` (plugged into `SqlRaftTypeConfig` and compatible with `ceredb::storage::raft::types::TypeConfig`). Persists CRC32-checked `META` (atomic tmp -> `sync_all` -> rename -> dir sync) and segmented `RFWL` `.rlog` files with inclusive `truncate`/`purge`, optional zero-fill preallocation + `sync_data()`, torn-tail recovery, and fail-closed mid-log corruption detection.
- `RaftSqlDatabase` runs OpenRaft consensus over CF-LSM (`<root>/CEREDB-RAFT-SQL-V1`, `<root>/raft-wal/`, `<root>/state/`, `<root>/raft-snapshots/`):
  - Multi-statement `BEGIN`/`COMMIT`/`ROLLBACK` transactions execute as ONE Raft log entry, persisting `b"raft:state"` atomically in the same CF-LSM transaction (and rolling back SQL mutations on conflict while advancing `b"raft:state"`).
  - Optional `--sql-group-commit` + `--sql-group-commit-delay-us` coalesces concurrent single-statement DML writes into one `IndependentBatch` Raft proposal.
  - Transparent follower-to-leader HTTP forwarding (`POST /raft/sql/forward`, 64 MiB body limit) for writes and linearizable `ReadIndex` reads (`ensure_linearizable`) by default; `--sql-read-local` opts into local follower reads.
  - Real CRC32-checked `RFSN` snapshots (`build_snapshot`/`install_snapshot`/`get_current_snapshot`) catch up lagging or restarted nodes after log purge.
- `RaftSqlEntrypoint` and `SqlEntrypoint` buffer per-client `BEGIN`/`COMMIT`/`ROLLBACK` sessions in `MultiClientServer` and clear uncommitted buffers on `ROLLBACK`, `EXIT`/`QUIT`, or abrupt disconnect (`ClientEntrypoint::on_disconnect`).

```bash
cargo run -- --sql-mode --raft-mode --raft-init --raft-node-id 1 --raft-http-bind 127.0.0.1:21001 --raft-peers "2:127.0.0.1:21002,3:127.0.0.1:21003" --sql-group-commit --sql-bg-maintenance --sql-wal-prealloc --sql-group-commit-delay-us 500 --sql-secondary-indexes --sql-binary-batch --raft-single-wal --raft-durability fsync --server-mode --server-bind 127.0.0.1:6380 --data-dir ./raft-sql-1
```

Opt-in outbox/streaming flags (all default fail-closed: `false` / `fsync`):

- `--sql-secondary-indexes` (`SecondaryIndexConfig`): `CREATE INDEX` / `DROP INDEX` with per-partition index files, `IndexScan` keyset cursor planning, and `O(log N + LIMIT)` bounded LSM range scans (`SstableRangeIter` + `scan_range_limit`).
- `--sql-binary-batch` (`BinaryBatchConfig`): zero-SQL-parse `BinaryAppendBatch` / `BinaryIndexFetch` API with cross-partition k-way merge and Raft forwarding/coalescing.
- `--raft-single-wal` (`SingleWalApplyConfig` / `ExternalWalConfig`): runs CF-LSM without a second local WAL; writes stay in memory until atomic multi-CF `checkpoint_all_cfs` (DDL, membership, memtable threshold, snapshot, or shutdown).
- `--raft-durability fsync|quorum-mem` (`DurabilityMode`): strict per-batch `fdatasync` (`fsync`, default) or OS page-cache quorum replication (`quorum-mem`, matching Kafka `acks=all`; metadata/votes/segment creation remain `sync_all()`).
- `MultiRaftCluster` / `MultiRaftConfig` (`src/sql/multi_raft/mod.rs`): runs `shard_count` independent OpenRaft groups across `replication_factor` logical nodes with staggered preferred leaders and per-node kill/restart failover.

Run the 100k-row indexed polling and Multi-Raft benchmark:

```bash
cargo build --release --example kafka_outbox_bench
./target/release/examples/kafka_outbox_bench --work-dir target/kafka-bench-tmp
```

On NVMe `btrfs` (`i5-1135G7`, all replicas on one drive, 100k rows / 50 polls × `LIMIT 100`):

| Poll Mode | Avg | p99 | Events/sec |
|---|---:|---:|---:|
| `sql_full_scan` (no index) | 109.183 ms | 158.551 ms | 910 |
| `sql_index_scan` (`(shard_key, txid, id)`) | 0.114 ms | 0.210 ms | 850,302 |
| `binary_index_fetch` (no SQL parse) | 0.073 ms | 0.090 ms | 1,283,500 |

Replicated 8-client writes on NVMe `btrfs` (vs single-node PG17 Podman `btrfs`: `543.53 TPS` small / `582.18 TPS` large):

| Variant | Msgs/sec | MB/s | Avg | p99 |
|---|---:|---:|---:|---:|
| 1-raft single-wal `fsync` small `1r` | 813 | 0.00 | 9.84 ms | 24.45 ms |
| 1-raft single-wal `fsync` 12.8 KB `1r` | 723 | 8.84 | 11.04 ms | 20.07 ms |
| 1-raft single-wal `quorum-mem` small `1r` | 3,062 | 0.01 | 2.61 ms | 5.79 ms |
| 4-raft single-wal `fsync` small `1r` | 643 | 0.00 | 12.43 ms | 18.61 ms |
| 4-raft single-wal `quorum-mem` small `1r` | 3,786 | 0.01 | 2.10 ms | 4.40 ms |
| 4-raft single-wal `quorum-mem` small `64r` | 154,582 | 0.29 | 3.24 ms | 5.72 ms |
| 4-raft single-wal `quorum-mem` 12.8 KB `64r` | 6,720 | 82.11 | 71.43 ms | 784.01 ms |

Run the live 3-node cluster walkthrough and durable 8-client NVMe `btrfs` benchmark:

```bash
cargo build --release --example raft_sql_cluster
./target/release/examples/raft_sql_cluster --optimized --work-dir target/raft-bench-tmp --write-tx 4000 --write-small-tx 4000 --clients 8
```

On NVMe `btrfs` (all 3 nodes on one drive, `routing=leader`, `--optimized`, `avg_b 8.00`):

| Variant | `partitioned_write` (8c, 12.8 KB) | `partitioned_write_small` (8c, `{}`) |
|---|---:|---:|
| 3-node Raft SQL (`4000 tx`, `btrfs`) | 507.93 TPS (avg 15.72 ms, p99 46.7 ms) | 629.07 TPS (avg 12.71 ms, p99 18.8 ms) |
| Single-node CF-LSM `--optimized` +TCP (`16000 tx`) | 794.43 TPS (avg 10.05 ms, p99 21.4 ms) | 887.59 TPS (avg 9.01 ms, p99 12.4 ms) |
| PostgreSQL 17 Podman `btrfs` (`16000 tx`) | 582.18 TPS (avg 13.74 ms) | 543.53 TPS (avg 14.72 ms) |

## Benchmark

Run the public storage-module and end-to-end benchmarks with:

```bash
cargo bench --bench storage -- --run
```

See [benchmark workloads and measurement boundaries](benches/storage/README.md)
for filtering, filesystem selection, checkpoint/recovery comparisons, and JSON
results.

## Property-based testing

Integration tests include property-based suites built with `hegeltest`:

- `tests/integration/properties.rs`: differential model checks for `KV2`, `ExperimentalEngine`, `FtsIndex`, and the CLI command parser.
- `tests/integration/sql_properties.rs`: paged B-tree + overflow + freelist invariants, FPI WAL crash/corruption recovery, partitioned SQL differential model, and partition-pruning soundness with `EXPLAIN` (plus deterministic tests for the fail-closed flag, symmetric root isolation, `DEFAULT` conflict rejection, and `DROP TABLE ... CASCADE`).
- `tests/integration/cf_lsm_properties.rs`: Column Family LSM multi-CF flush/compaction/tombstone/reopen model, CF-LSM WAL crash/corruption atomicity, preallocated WAL zero-tail & corruption invariants, background maintenance concurrent read/drop model, partitioned SQL differential model on `cf-lsm`, partition-pruning soundness + `EXPLAIN`, 4-way symmetric root isolation, `DROP TABLE ... CASCADE` CF directory removal, and cold-CF WAL reclamation.
- `tests/integration/multi_client_properties.rs`: fail-closed `ServerConfig`/`GroupCommitConfig`/`CommitDelayConfig` defaults, deterministic single-threaded group-commit coalescing + error isolation + torn-tail recovery, Hegel schedule-driven serializability across `cf-lsm`/`btree` and `max_clients` cap checks on `KvEntrypoint(Experimental)`, and concurrent TCP multi-client SQL/KV tests (including `commit_delay` coalescing).
- `tests/integration/raft_sql_properties.rs`: fail-closed `RaftSqlConfig`/`RaftWalConfig` defaults, Hegel differential `SegmentedRaftLogStore` model (inclusive `truncate`/`purge`, prealloc zero-tail, torn-tail, non-final corruption), 3-node atomic commit/rollback/forwarding/linearizable + `LocalStale` reads, follower snapshot catch-up + leader failover, Hegel 3-node replica convergence model, and end-to-end TCP `RaftSqlEntrypoint` `BEGIN`/`COMMIT`/`ROLLBACK` + disconnect cleanup.
- `tests/integration/secondary_index_properties.rs`: fail-closed index/binary/single-WAL/durability flags, Hegel composite secondary index differential model across `INSERT`/`UPDATE`/cross-partition move/`DELETE`/partition churn/`Reopen`, Hegel `BinaryAppendBatch` + `BinaryIndexFetch` cross-partition pagination model, and 3-node single-WAL `Fsync`/`QuorumMemory` tests.

```bash
cargo test --test integration properties
cargo test --test integration sql_properties
cargo test --test integration cf_lsm_properties
cargo test --test integration multi_client_properties
cargo test --test integration raft_sql_properties
cargo test --test integration secondary_index_properties
HEGEL_TEST_CASES=200 cargo test --test integration cf_lsm_properties
HEGEL_TEST_CASES=20 cargo test --test integration raft_sql_properties
HEGEL_TEST_CASES=20 cargo test --test integration secondary_index_properties
```

## Tombstone reclamation

Compaction removes a winning delete record when its key falls outside every SSTable range excluded from that merge. Overlapping ranges retain the tombstone, even if the other table might not contain that exact key. Reclamation runs during the existing compaction process; a lone source file does not trigger compaction.

The output is synced before one checksummed manifest entry replaces all inputs together. A changed manifest aborts publication so concurrent flushes or compactions cannot invalidate the range check. Obsolete input files are deleted after publication. Interrupted cleanup can leave unregistered files; output creation skips occupied filenames.

Checkpointing also authorizes WAL reclamation in KV2. After the SSTable and its directory are synced and registered in the manifest, the engine rotates the active WAL and records a trusted recovery checkpoint. On a later open, KV2 validates the complete contents of registered SSTables and every WAL segment at or after the checkpoint's replay floor before removing covered earlier segments. SSTable preflight currently reads each complete table into memory, so startup validation can temporarily require memory proportional to the largest table. Missing required files or invalid contents fail closed; failures deleting covered files are logged and retried at startup. A public flush or a foreign `WriteComponent` does not receive checkpoint ownership merely by writing or publishing a table. Only the engine's trusted checkpoint path can grant cleanup authority. Legacy manifest checkpoint metadata remains informational and does not grant deletion authority.

The checkpoint's committed sequence is an application/MVCC sequence, while WAL record LSNs and segment IDs are physical recovery positions; they are not interchangeable. WAL space is bounded by checkpoint progress and the active/post-checkpoint history, not by a fixed-size ring. Segments are deleted only after they are covered; identifiers are not reused. Standalone WAL managers and the public raw WAL append API do not acquire KV2 checkpoint ownership, so rotating or appending through those APIs alone cannot authorize reclamation. The public `KV2::wal_manager()` handle originates from the engine-owned manager; the standalone `WALManager::new` constructor does not carry that authority.

This reclamation is separate from SSTable tombstone compaction. The public database API has no retained historical snapshots. Manifest entries interrupted during append still fail closed on reopen; automatic manifest tail repair is not implemented. Databases written with the new compaction entry require a reader that supports that entry.
