---
title: TidesDB Python API Reference
description: Python API reference for TidesDB
---

<div class="no-print">

If you want to download the source of this document, you can find it [here](https://github.com/tidesdb/tidesdb-python/blob/master/doc/python.md).

<hr/>

</div>

## Getting Started

The `tidesdb` package provides Python bindings for TidesDB, an embeddable key-value storage engine based on a log-structured merge-tree. The bindings are pure Python over `ctypes` and have no third-party runtime dependencies. This release (0.12.1) binds **TidesDB 10.3.0** and needs at least that version of the shared library.

```python
import tidesdb

# the release these bindings were written against
assert tidesdb.TIDESDB_VERSION == "10.3.0"
```

### Prerequisites

You need the TidesDB 10 shared library, version 10.3.0 or newer, built and installed. See the TidesDB build instructions for your platform; in short:

```bash
git clone --depth 1 --branch v10.3.0 https://github.com/tidesdb/tidesdb.git
cd tidesdb
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DTIDESDB_BUILD_TESTS=OFF
cmake --build build
sudo cmake --install build
sudo ldconfig   # Linux
```

Compression codecs (Snappy, LZ4, Zstd) are optional build-time features of the C library; `compression_available()` reports which ones your build has.

Python 3.10 or newer is required.

### Installing

```bash
pip install tidesdb
```

or from a checkout:

```bash
git clone https://github.com/tidesdb/tidesdb-python.git
cd tidesdb-python
pip install -e .
```

### Finding the Library

On import the package loads the shared library and checks that it exports every TidesDB 10.3.0 call; a library missing one (an older 10.x or a 9.x) raises `RuntimeError` naming the missing symbol, rather than failing later.

The library is found in this order:

1. The path in the `TIDESDB_LIBRARY` environment variable, if set. Nothing else is tried.
2. The system loader's search path, then `/usr/local/lib`, `/usr/lib`, `/opt/homebrew/lib`, `/mingw64/bin` and `/mingw64/lib`, trying `libtidesdb.so.10` and `libtidesdb.so` on Linux and the BSDs, `libtidesdb.10.dylib` and `libtidesdb.dylib` on macOS, and `libtidesdb.dll` and `tidesdb.dll` on Windows.

When several TidesDB installs are present, set `TIDESDB_LIBRARY` to pick one:

```bash
export TIDESDB_LIBRARY=/opt/tidesdb/lib/libtidesdb.so.10
```

### Running as root

TidesDB refuses to open a database from a process running as root on POSIX systems, since the database files would end up owned by root. `TidesDB.open` raises `TidesDBError` with code `TDB_ERR_ROOT_EXECUTION`. Run as an unprivileged user.

## Upgrading from TidesDB 9 (package 0.11.x)

TidesDB 10 is a new major version. It cannot open a database written by TidesDB 9, and there is no migration tool: to keep your data, read it out with a program using `tidesdb` 0.11.x (TidesDB 9) and write it into a new database with a program using `tidesdb` 0.12 (TidesDB 10). The two packages load different shared libraries, so run them as two programs, for example one that exports every key and value to a file and one that imports it:

```python
# importer, using tidesdb 0.12
import tidesdb

def import_pairs(pairs):
    with tidesdb.TidesDB.open("./mydb-v10") as db:
        db.create_column_family("my_cf")
        cf = db.get_column_family("my_cf")
        with db.begin_txn() as txn:
            for key, value in pairs:
                txn.put(cf, key, value)
            txn.commit()
```

For large data sets, commit in batches rather than in one transaction. Package 0.11.x cannot read a key's expiry back, so keys written with a TTL come across as permanent unless your application knows their lifetimes.

The API changed with the engine; see [Migrating from 0.11.x](#migrating-from-011x) for the full list.

## Usage

### Opening and Closing a Database

```python
import tidesdb

# open with library defaults
db = tidesdb.TidesDB.open("./mydb")
db.close()

# any Config field may be passed by name
db = tidesdb.TidesDB.open(
    "./mydb",
    num_flush_threads=2,
    num_compaction_threads=2,
    log_level=tidesdb.LogLevel.LOG_WARN,
    memtable_sync_mode=tidesdb.SyncMode.SYNC_INTERVAL,
    memtable_sync_interval_us=100_000,
)
db.close()

# or build a Config
config = tidesdb.Config(db_path="./mydb", block_cache_size=128 * 1024 * 1024)
with tidesdb.TidesDB(config) as db:
    ...
```

The directory is created if it does not exist. A directory can be open in only one handle at a time; a second open, from this process or another, raises `TDB_ERR_LOCKED`.

`close()` first closes every iterator, transaction and snapshot still open on the database (uncommitted transactions are rolled back), then closes the database. Calling it twice is harmless. Any call on a closed database raises `TDB_ERR_INVALID_DB`.

### Column Families

A column family is an independent key space with its own configuration and its own LSM levels. Every column family shares the database's memtable, write-ahead log, value log and block cache.

#### Creating and Getting

```python
db.create_column_family("users")

config = tidesdb.ColumnFamilyConfig(
    level_size_ratio=10,
    enable_bloom_filter=True,
    bloom_fpr=0.01,
    default_isolation_level=tidesdb.IsolationLevel.SNAPSHOT,
)
config.compression_algorithm = tidesdb.CompressionAlgorithm.LZ4_COMPRESSION
db.create_column_family("logs", config)

users = db.get_column_family("users")
```

Names are at most `TDB_MAX_CF_NAME_LEN` bytes. Creating a name that exists raises `TDB_ERR_EXISTS`; getting one that does not raises `TDB_ERR_NOT_FOUND`. A configuration that fails validation is refused with `TDB_ERR_INVALID_ARGS`.

#### Listing

```python
names = db.list_column_families()  # list[str]
```

#### Renaming

```python
db.rename_column_family("users", "accounts")
```

Existing `ColumnFamily` handles stay valid and refer to the renamed family. Their `name` attribute keeps the name they were looked up with; `cf.get_stats().name` reports the current name. Renaming onto a taken name raises `TDB_ERR_EXISTS`.

#### Cloning

```python
db.clone_column_family("users", "users_copy")
```

The clone is a point-in-time copy with the source's configuration and is independent of it afterwards.

#### Dropping

```python
db.drop_column_family("users_copy")
```

A `ColumnFamily` handle belongs to the database it came from; passing it to a transaction of another database raises `TDB_ERR_INVALID_ARGS`.

### Reading and Writing

Every read and write goes through a transaction. Writes are buffered until `commit()`. Keys and values are `bytes`; `bytearray` and `memoryview` are accepted too.

#### Writing Data

```python
with db.begin_txn() as txn:
    txn.put(users, b"user:1", b"alice")
    txn.put(users, b"user:2", b"bob")
    txn.commit()
```

Keys must not be empty. An empty value is allowed and stores the key as present with an empty value. Leaving the `with` block without committing rolls the transaction back.

#### Writing with TTL

```python
with db.begin_txn() as txn:
    txn.put(users, b"session:abc", b"token", ttl=3600)  # expires in an hour
    txn.commit()
```

`ttl` is a lifetime in seconds from now; `0` (the default) or a negative value never expires. The engine converts it to an absolute deadline when the write is buffered. An expired key reads as absent; it is removed from disk by compaction.

#### Reading Data

```python
with db.begin_txn() as txn:
    value = txn.get(users, b"user:1")          # bytes

    try:
        txn.get(users, b"missing")
    except tidesdb.TidesDBError as e:
        assert e.is_not_found()

    if txn.contains(users, b"user:2"):
        ...

    expires_at = txn.get_ttl(users, b"session:abc")  # unix seconds, or None
```

| Method | Returns | Records the read |
|--------|---------|------------------|
| `get(cf, key)` | `bytes`; raises `TDB_ERR_NOT_FOUND` when absent, deleted or expired | yes |
| `get_notrack(cf, key)` | as `get` | no |
| `contains(cf, key)` | `bool` | no |
| `get_ttl(cf, key)` | absolute expiry in unix seconds, `None` if the key never expires; raises `TDB_ERR_NOT_FOUND` when absent | yes |
| `get_latest(cf, key)` | `(value or None, seq)`, see below | yes |

A recorded read is checked at commit under `REPEATABLE_READ` and stronger. `get_notrack` and `contains` are for probes, such as a uniqueness check, that should not add to the transaction's conflict footprint. A transaction reads its own uncommitted writes and deletes.

### Reading the Latest Version

At `SNAPSHOT` isolation a transaction reads from its snapshot, and a write it commits is checked against every version committed after that snapshot. A caller that holds its own lock on a key, such as a SQL layer doing a locking read, can instead read the newest committed version and have the write checked from there.

| Method | Returns | Notes |
|--------|---------|-------|
| `get_latest(cf, key)` | `tuple[bytes \| None, int]` | The newest committed value (`None` when absent) and the sequence to pass to `set_write_base`. The transaction's own write is returned as in `get`. Below `SNAPSHOT` this is `get` with a sequence of 0 |
| `set_write_base(cf, key, base)` | `None` | Checks the write of `key` at commit against versions committed after `base` instead of after the snapshot. Below `SNAPSHOT` it does nothing |

The lowest base noted for a key is kept, it is capped at the first `get_latest` of the key, and a rollback to a savepoint drops the bases noted after it. A base is also valid for a key every writer commits together with such a key, such as a row's index entries. A base above what has committed raises `TDB_ERR_INVALID_ARGS`. A commit later than the base still conflicts.

```python
txn = db.begin_txn_with_isolation(tidesdb.IsolationLevel.SNAPSHOT)
# the caller already holds its own lock on b"row:7"
current, seq = txn.get_latest(cf, b"row:7")
nxt = 1 if current is None else current[0] + 1
txn.put(cf, b"row:7", bytes([nxt]))
txn.set_write_base(cf, b"row:7", seq)
txn.commit()
txn.close()
```

#### Deleting Data

```python
with db.begin_txn() as txn:
    txn.delete(users, b"user:2")
    txn.commit()
```

#### Single-Delete

```python
with db.begin_txn() as txn:
    txn.single_delete(users, b"user:1")
    txn.commit()
```

`single_delete` reads like `delete`, but promises that the key was written at most once since it was last deleted. Compaction can then drop the tombstone together with the one version it covers, instead of carrying the tombstone to the bottom level. Use it only where the promise holds, such as keys that are written once and deleted once.

#### Range and Prefix Deletes

```python
with db.begin_txn() as txn:
    txn.delete_range(cf, b"log:2024", b"log:2025")   # [lo, hi)
    txn.delete_range(cf, b"tmp:")                   # from lo to the end
    txn.delete_prefix(cf, b"session:")              # every key starting with the prefix
    txn.commit()
```

Each is one entry however many keys it covers, and covers keys written before it, flushed or not. A newer write inside the range, including one later in the same transaction, survives it. Bounds and prefixes must not be empty and are at most `TDB_MAX_RANGE_BOUND_SIZE` bytes; otherwise `TDB_ERR_INVALID_ARGS`. Pass `hi=None`, not `b""`, for no upper bound.

#### Multi-Column-Family Transactions

```python
orders = db.get_column_family("orders")
with db.begin_txn() as txn:
    txn.put(users, b"user:1", b"alice")
    txn.put(orders, b"order:1", b"user:1")
    txn.commit()  # both or neither
```

#### Rollback

```python
txn = db.begin_txn()
txn.put(users, b"k", b"v")
txn.rollback()
txn.close()
```

### Transactions

#### Isolation Levels

```python
txn = db.begin_txn_with_isolation(tidesdb.IsolationLevel.SERIALIZABLE)
```

| `IsolationLevel` | Reads | Checked at commit |
|------------------|-------|-------------------|
| `READ_UNCOMMITTED` | Every version, including sequences still in progress | nothing |
| `READ_COMMITTED` | The newest committed version, re-read on every operation (default) | nothing |
| `REPEATABLE_READ` | A snapshot taken at begin | every key read still holds the version read, and no key appeared in a scanned range |
| `SNAPSHOT` | A snapshot taken at begin | each key written, first committer wins |
| `SERIALIZABLE` | A snapshot taken at begin | both of the above |

`begin_txn()` uses `READ_COMMITTED`. `begin_txn_cf(cf)` uses the family's `default_isolation_level`:

```python
db.create_column_family(
    "rr", tidesdb.ColumnFamilyConfig(default_isolation_level=tidesdb.IsolationLevel.REPEATABLE_READ)
)
rr = db.get_column_family("rr")
txn = db.begin_txn_cf(rr)  # REPEATABLE_READ
```

`txn.read_snapshot()` returns the sequence the transaction's reads filter at: `2**64 - 1` under `READ_UNCOMMITTED`, the current sequence under `READ_COMMITTED`, and the sequence frozen at begin otherwise.

At `REPEATABLE_READ` and `SERIALIZABLE` the range an iterator covered is recorded when the iterator is closed, so close iterators before committing.

#### Handling Conflicts

`commit` raises `TDB_ERR_CONFLICT` when another transaction committed a conflicting write first. Even at `READ_COMMITTED`, a commit is refused with `TDB_ERR_CONFLICT` if it writes a key that a prepared but not yet resolved two-phase transaction read. A refused commit has aborted the transaction; retry the whole transaction:

```python
while True:
    with db.begin_txn_with_isolation(tidesdb.IsolationLevel.SNAPSHOT) as txn:
        try:
            n = int(txn.get(cf, b"counter"))
        except tidesdb.TidesDBError as e:
            if not e.is_not_found():
                raise
            n = 0
        txn.put(cf, b"counter", str(n + 1).encode())
        try:
            txn.commit()
            break
        except tidesdb.TidesDBError as e:
            if not (e.is_conflict() or e.is_locked()):
                raise
```

`DbStats.txn_conflicts` counts commits and prepares refused with a conflict.

#### Savepoints

```python
with db.begin_txn() as txn:
    txn.put(cf, b"a", b"1")
    txn.savepoint("sp1")
    txn.put(cf, b"b", b"2")
    txn.rollback_to_savepoint("sp1")  # b is gone, a stays
    txn.release_savepoint("sp1")
    txn.commit()
```

An unknown savepoint name raises `TDB_ERR_NOT_FOUND`.

#### Transaction Reset

```python
txn = db.begin_txn()
for batch in batches:
    for key, value in batch:
        txn.put(cf, key, value)
    txn.commit()
    txn.reset(tidesdb.IsolationLevel.READ_COMMITTED)
txn.close()
```

`reset` discards the transaction's buffered state, committed or not, begins it again at a fresh snapshot and detaches every iterator still open under it. It saves the allocation of a new transaction. A level outside `IsolationLevel` raises `TDB_ERR_INVALID_ARGS` and leaves the transaction as it was, and `begin_txn_with_isolation` refuses one the same way.

#### Transaction State

```python
txn.state()  # TxnState.ACTIVE, PREPARED, COMMITTED or ABORTED
```

A transaction that has committed, rolled back or aborted refuses further reads and writes with `TDB_ERR_INVALID_ARGS` until it is reset.

#### Timeouts

```python
# every transaction of this database
db = tidesdb.TidesDB.open("./mydb", txn_timeout_seconds=30)

# one transaction; overrides the database default, <= 0 clears it
txn = db.begin_txn()
txn.set_timeout(5)
```

The deadline is measured from the `set_timeout` call (or from begin, for the database default). The transaction is not aborted in the background: its next operation notices the deadline, aborts it and raises `TDB_ERR_TXN_EXPIRED`.

#### Aborting from Another Thread

```python
import threading

txn = db.begin_txn()
threading.Thread(target=txn.request_abort).start()
# the owning thread's next call, commit included, raises TDB_ERR_TXN_ABORTED
```

`request_abort` only sets a flag. A transaction that has already prepared is not affected, and aborting a resolved transaction does nothing. It is the one call that may be made from a thread other than the transaction's owner.

### Snapshots and Point-in-Time Reads

#### Snapshots

```python
with db.snapshot() as snap:
    print(snap.seq)
    with db.begin_txn_at_snapshot(snap) as txn:
        txn.get(cf, b"k")  # as of the snapshot, whatever committed since
```

A snapshot holds the reclamation floor at its sequence for as long as it lives, keeping the versions it resolves to from being compacted away. That is also its cost, the same as a long-running transaction's, so release it as soon as it is no longer wanted. Every transaction begun at it must be closed first; `release()` raises `TDB_ERR_INVALID_ARGS` otherwise. Releasing twice is harmless.

#### Reading at a Sequence Number

```python
holder = db.begin_txn_with_isolation(tidesdb.IsolationLevel.REPEATABLE_READ)
seq = holder.read_snapshot()
...
with db.begin_txn_at_seq(seq) as txn:
    txn.get(cf, b"k")  # as of seq
```

A sequence stays readable only while an open transaction or a snapshot holds the reclamation floor under it. `db.oldest_readable_seq()` returns the oldest sequence still accepted; it only rises. Asking for an older one raises `TDB_ERR_TOO_OLD`.

### Two-Phase Commit

```python
txn = db.begin_txn()
txn.put(cf, b"k", b"v")
txn.prepare(b"xid-42")     # phase one, durable, writes still invisible
# ... the coordinator decides ...
txn.commit_prepared()      # or txn.rollback_prepared()
txn.close()
```

`prepare` runs the commit's conflict checks and durably logs the batch under the transaction id, which must not be empty. A prepare refused with `TDB_ERR_CONFLICT` or `TDB_ERR_LOCKED` has aborted the transaction. `commit_prepared` and `rollback_prepared` on a transaction that is not prepared raise `TDB_ERR_INVALID_ARGS`. If `commit_prepared` raises `TDB_ERR_LOCKED` or a transient I/O error, the transaction stays prepared and the call can be retried. The commit hook fires on `commit_prepared`.

#### Recovering Prepared Transactions

```python
with tidesdb.TidesDB.open("./mydb") as db:
    for prepared in db.recover_prepared():
        if coordinator_committed(prepared.xid):
            prepared.txn.commit_prepared()
        else:
            prepared.txn.rollback_prepared()
        prepared.txn.close()
```

`recover_prepared()` lists the transactions prepared before the last shutdown and never resolved, as `PreparedTransaction(xid, txn)` entries whose `txn` is in the `PREPARED` state. The set is fixed when the database opens, so calling it again before a reopen lists the same transactions, including ones already resolved. Resolve each entry once.

### Iterating Over Data

An iterator walks a column family at its transaction's snapshot, merging the memtable and every sstable.

#### Forward Iteration

```python
with db.begin_txn() as txn:
    with txn.new_iterator(cf) as it:
        it.seek_to_first()
        for key, value in it:
            print(key, value)
```

#### Backward Iteration

```python
with txn.new_iterator(cf) as it:
    it.seek_to_last()
    while it.valid():
        print(it.key(), it.value())
        it.prev()
```

#### Seek Operations

```python
it.seek(b"user:")          # first key >= target
it.seek_for_prev(b"user;") # last key <= target
```

#### Iterator Methods

| Method | Description |
|--------|-------------|
| `seek_to_first()` / `seek_to_last()` | Position at the first or last key |
| `seek(key)` / `seek_for_prev(key)` | Position at the first key `>=` or last key `<=` the target |
| `next()` / `prev()` | Step |
| `valid()` | Whether the iterator is positioned on an entry |
| `key()` / `value()` / `key_value()` | The current entry; `TDB_ERR_NOT_FOUND` when not valid |
| `ttl()` | The current entry's absolute expiry in unix seconds, or `None` |
| `close()` | Free the iterator; also done by `with` and by the transaction's close |

Positioning calls that run off either end leave the iterator invalid rather than raising. Iterating with `for` yields `(key, value)` tuples from the current position.

Any call may raise `TDB_ERR_LOCKED` when a source it needed was busy. That is transient: the position did not move and the call should be retried.

#### Range Iterators

```python
with txn.new_range_iterator(cf, b"log:2024-01", b"log:2024-02") as it:
    it.seek(b"log:2024-01")
    while it.valid() and it.key() <= b"log:2024-02":
        ...
        it.next()
```

A range iterator opens only the sstables whose key range overlaps `[lower, upper]`, so a narrow scan of a large family costs what the band costs rather than what the family costs. The range is a promise about what will be read, not a fence: results are defined only inside it, and seeking or stepping outside it may report a key that exists as absent. Seek inside the range and stop at the bound yourself.

#### Iterators and the Transaction

Closing or resetting a transaction detaches its iterators; a detached iterator reports `valid()` as `False`. Closing the database closes them too.

### Commit Hooks (Change Data Capture)

```python
def on_commit(ops: list[tidesdb.CommitOp], commit_seq: int) -> int:
    for op in ops:
        if op.is_delete and op.range_end is not None:
            print("range delete", op.key, op.range_end)
        elif op.is_delete:
            print("delete", op.key)
        else:
            print("put", op.key, op.value, op.ttl)
    return 0

cf.set_commit_hook(on_commit)
...
cf.clear_commit_hook()
```

The hook fires synchronously on the committing thread after every commit, and every `commit_prepared`, that touches the column family. It receives that family's part of the batch once the commit is logged, applied and visible, and the commit's sequence number, which increases from commit to commit. It is not a durability signal under `SYNC_NONE` or `SYNC_INTERVAL`.

`CommitOp` fields:

| Field | Type | Description |
|-------|------|-------------|
| `key` | `bytes` | The key, or the lower bound of a range or prefix delete |
| `value` | `bytes \| None` | The value; `None` for a delete |
| `ttl` | `int \| None` | Absolute expiry in unix seconds, `None` if it never expires |
| `is_delete` | `bool` | Whether this is a delete |
| `range_end` | `bytes \| None` | Exclusive upper bound of a range or prefix delete; `None` for a point operation or a range delete to the end |

Return `0` or `None` on success. A non-zero return or an exception is logged by the engine as a failure but does not roll back the commit. Commits on different threads may run the hook concurrently, so make it thread-safe and keep it short: it runs inside the commit. The hook belongs to the column family, not the handle, and stays installed until it is replaced, cleared or the database closes; it is not persisted.

## Maintenance

### Memtable Flush

```python
db.flush_memtable()
while db.is_flushing():
    time.sleep(0.05)
```

The memtable is shared by every column family, so flushing is a database operation. `flush_memtable` rotates the active memtable and waits a bounded time for the flush queue; it raises `TDB_ERR_LOCKED` if the queue had not drained by then, while the flush itself carries on.

### Compaction

```python
cf.compact()                              # one forced pass
cf.compact_range(b"user:1000", b"user:2000")  # sstables overlapping [start, end)
cf.compact_range(None, b"user:2000")      # unbounded start
cf.is_compacting()
```

Both run synchronously. `compact` raises `TDB_ERR_LOCKED` without waiting if a compaction, a runtime configuration update or a rename already holds the family; retry or ignore it. `compact_range` with both endpoints `None` raises `TDB_ERR_INVALID_ARGS`; use `compact` for the whole family.

### WAL Sync

```python
db.sync_wal()
```

Forces an fsync of the write-ahead log, for explicit durability under `SYNC_NONE` or `SYNC_INTERVAL`.

### Checkpoint

```python
db.checkpoint()
```

A durability barrier in the live database: flushes the memtable to L1, then forces the value log, the write-ahead log and the manifest to disk regardless of the sync mode. It writes no copy anywhere; use `backup` for that.

### Backup

```python
db.backup("./mydb-backup")
backup = tidesdb.TidesDB.open("./mydb-backup")
```

Writes a consistent, directly openable copy of the database to a directory that must be absent or empty. The backup cuts between complete transactions, so it briefly holds commits. A commit or prepare held past the wait bound raises `TDB_ERR_LOCKED` and has aborted its transaction, so retry the whole transaction; a `commit_prepared` held the same way stays prepared and can be retried.

### Runtime Configuration Updates

```python
config = cf.get_stats().config
config.l1_file_count_trigger = 8
config.bloom_fpr = 0.005
cf.update_runtime_config(config, persist_to_disk=True)
```

Every `ColumnFamilyConfig` field can be changed at runtime. With `persist_to_disk` the change is written to the manifest and survives a reopen. A configuration that fails validation is refused with `TDB_ERR_INVALID_ARGS`. The commit hook is not part of the update and stays as it is.

### Open File Limit

```python
tidesdb.raise_open_file_limit(65536)  # returns the ceiling now in effect
tidesdb.raise_open_file_limit(0)      # only reports it
```

TidesDB reads the process's open-file ceiling at open and lowers `max_open_sstables` to fit it, so call this before opening a database. TidesDB never raises the limit itself, and a failed or partial raise is not an error.

## Statistics

### Column Family Statistics

```python
stats = cf.get_stats()
print(stats.name, stats.num_levels, stats.total_keys, stats.unflushed_key_count)
for i, size in enumerate(stats.level_sizes):
    print(f"L{i + 1}: {size} bytes, {stats.level_num_sstables[i]} sstables")
print(stats.config)
```

`CfStats` fields:

| Field | Type | Description |
|-------|------|-------------|
| `name` | `str` | The family's current name (reflects renames) |
| `num_levels` | `int` | Deepest level that currently holds an sstable (0 when nothing is flushed) |
| `config` | `ColumnFamilyConfig` | A copy of the column family configuration |
| `level_sizes` | `list[int]` | On-disk size of each level; index 0 is L1 |
| `level_num_sstables` | `list[int]` | Sstable count of each level |
| `level_key_counts` | `list[int]` | Key count of each level |
| `level_tombstone_counts` | `list[int]` | Tombstone count of each level |
| `total_keys` | `int` | Sum of each sstable's distinct key count |
| `total_data_size` | `int` | The family's own on-disk size; separated values are in `DbStats.vlog_file_size` |
| `avg_key_size` | `float` | Average key length in bytes |
| `avg_value_size` | `float` | Average value length in bytes |
| `read_amp` | `float` | Point-lookup read amplification |
| `btree_total_nodes` | `int` | Total btree nodes |
| `btree_max_height` | `int` | Maximum btree height |
| `btree_avg_height` | `float` | Average btree height |
| `total_tombstones` | `int` | Tombstones across every sstable |
| `tombstone_ratio` | `float` | `total_tombstones / total_keys` |
| `max_sst_density` | `float` | Worst per-sstable tombstone density |
| `max_sst_density_level` | `int` | 1-based level of `max_sst_density`, 0 if none |
| `wal_bytes_written` | `int` | This family's share of write-ahead log bytes |
| `flush_bytes_written` | `int` | Bytes this family's flushes wrote |
| `compaction_bytes_written` | `int` | Bytes this family's compactions wrote |
| `compaction_bytes_read` | `int` | Bytes this family's compactions read |
| `user_bytes_written` | `int` | Logical key and value bytes committed to this family |
| `compaction_count` | `int` | Compactions this family has run |
| `unflushed_key_count` | `int` | Distinct keys still only in the shared memtables |
| `filter_resident_bytes` | `int` | Memory held by this family's bloom filter directories outside the block cache |

The `level_*` lists all have `num_levels` entries.

### Cardinality and Range Statistics

```python
cf.estimate_cardinality()  # approximate distinct keys in the family

r = cf.range_stats(b"user:1000", b"user:2000")  # [key_a, key_b)
print(r.estimated_keys, r.keys_exact, r.sstables_overlapping)
```

`range_stats` is meant for a query planner. The count is memtable-aware, so a range whose data has not been flushed reports a real count. A range small enough to walk is counted exactly and reports `keys_exact`; a wider one is estimated from sstable metadata. It may raise `TDB_ERR_LOCKED` if the layout moved while it was read; retry.

### Database Statistics

```python
s = db.get_db_stats()
print(s.num_column_families, s.global_seq, s.memtable_bytes, s.txn_commits, s.txn_conflicts)
```

`DbStats` fields:

| Field | Description |
|-------|-------------|
| `num_column_families` | Column families open |
| `immutable_memtable_count` | Rotated memtables waiting to flush |
| `compaction_pending_count` | Families queued for compaction |
| `total_sstable_count` | Sstables across every family |
| `total_data_size_bytes` | On-disk size of every family's key logs |
| `num_open_sstables` | Sstables with an open file handle |
| `global_seq` | Last sequence number issued |
| `min_snapshot_seq` | Reclamation floor held by open transactions and snapshots |
| `active_txn_count` | Transactions open |
| `txn_memory_bytes` | Memory held by open transactions |
| `txn_commits` | Commits since open |
| `txn_conflicts` | Commits and prepares refused with a conflict since open |
| `memtable_bytes` | Bytes in the active memtable |
| `is_flushing` | Whether a memtable is queued or flushing |
| `next_cf_index` | Next column family index to be assigned |
| `wal_generation` | Current write-ahead log generation |
| `flush_count`, `compaction_count` | Flushes and compactions run since open |
| `flush_bytes_written`, `compaction_bytes_written`, `compaction_bytes_read` | Bytes moved by flushes and compactions |
| `wal_bytes_written`, `user_bytes_written` | Write-ahead log bytes and logical bytes committed |
| `vlog_file_size`, `vlog_value_count`, `vlog_used_bytes`, `vlog_stored_bytes`, `vlog_live_bytes`, `vlog_segment_count`, `vlog_bytes_written`, `vlog_dead_bytes` | Value log size and contents |
| `vlog_reclaim_calls`, `vlog_reclaim_passes`, `vlog_segments_retired`, `vlog_segments_drainable` | Value log space reclamation |
| `writes_throttled`, `writes_blocked`, `write_stall_us`, `write_stall_ceiling_hits` | Write backpressure |

### Cache Statistics

```python
c = db.get_cache_stats()
print(c.enabled, c.hits, c.misses, c.hit_rate, c.total_bytes, c.num_partitions)
```

### Stall Statistics

```python
for name, stat in db.get_stall_stats().items():
    print(name, stat.count, stat.total_us, stat.max_us)
```

`StallStats` has one `StallStat` per `StallReason`: `wal_append`, `rotate_lock`, `rotate_work`, `admission` and `manifest_commit`, each with the number of waits, their total and their longest in microseconds. `items()` returns them with the library's names; `tidesdb.stall_reason_name(reason)` gives one name.

### I/O Statistics

```python
for name, stat in db.get_io_stats().items():
    print(name, stat.ops, stat.bytes, stat.total_us, stat.max_us)
```

`IoStats` has one `IoStat` per `IoClass`: `sstable`, `wal` and `vlog`, each counting device writes, bytes, and their total and longest time in microseconds. `tidesdb.io_class_name(io_class)` gives one name.

### Encoding Statistics

```python
for e in db.get_klog_encoding_stats() + db.get_vlog_encoding_stats():
    print(e.ids, e.item_count, e.logical_bytes, e.stored_bytes, e.ratio())
```

Each `EncodingStats` describes one encoding chain in use (at most `TDB_MAX_ENCODING_CHAINS` per log): its stage `ids` as `CompressionAlgorithm` values, the items encoded with it, and their bytes before and after encoding. `ratio()` is `logical_bytes / stored_bytes`. An empty list means nothing has been written yet.

## Configuration

### Sync Modes

The write-ahead log is shared, so durability is set once per database:

```python
db = tidesdb.TidesDB.open(
    "./mydb",
    memtable_sync_mode=tidesdb.SyncMode.SYNC_INTERVAL,
    memtable_sync_interval_us=100_000,
)
```

| `SyncMode` | Behavior |
|------------|----------|
| `SYNC_NONE` | Nothing at commit; fastest, a crash may lose recent commits (default) |
| `SYNC_FULL` | fsync every commit; no commit loss on crash |
| `SYNC_INTERVAL` | fsync on a background interval; a machine crash can lose the last interval |

Under `SYNC_NONE` or `SYNC_INTERVAL`, call `db.sync_wal()` or `db.checkpoint()` to force durability when you choose.

### Compression

Compression is configured per column family as an encoding pipeline of up to `TDB_ENCODING_PIPELINE_MAX` (eight) stages applied in order to key-log nodes and separated values. The default pipeline is empty, which stores data verbatim.

```python
config = tidesdb.ColumnFamilyConfig()
config.compression_algorithm = tidesdb.CompressionAlgorithm.ZSTD_COMPRESSION  # one stage
config.encoding_pipeline = [tidesdb.CompressionAlgorithm.LZ4_COMPRESSION]     # explicit
config.compression_algorithm = tidesdb.CompressionAlgorithm.NO_COMPRESSION    # clears it
```

| `CompressionAlgorithm` | Value |
|------------------------|-------|
| `NO_COMPRESSION` | 0 |
| `SNAPPY_COMPRESSION` | 1 |
| `LZ4_COMPRESSION` | 2 |
| `ZSTD_COMPRESSION` | 3 |
| `LZ4_FAST_COMPRESSION` | 4 |

A codec is usable only when the C library was built with it:

```python
algo = tidesdb.CompressionAlgorithm.ZSTD_COMPRESSION
if not tidesdb.compression_available(algo):
    algo = tidesdb.CompressionAlgorithm.NO_COMPRESSION
```

A pipeline longer than eight stages is rejected with `TDB_ERR_INVALID_ARGS`.

### Log Levels

| `LogLevel` | Emits |
|------------|-------|
| `LOG_NONE` | Nothing |
| `LOG_TRACE` | Detailed messages for debugging, and everything below |
| `LOG_INFO` | Engine status and operations, and everything below (default) |
| `LOG_WARN` | Warnings and errors |
| `LOG_ERROR` | Failed operations only |

Logs go to stderr unless `log_to_file=True`, in which case they go to `<db_path>/LOG`. Logging is process-wide: the level is set by the most recently opened database.

## Database Configuration Reference

`Config` is a dataclass. Its defaults are read from the C library's `tidesdb_default_config()` at import; `tidesdb.default_config()` returns them with an empty `db_path`. The defaults below are those of TidesDB 10.3.0.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `db_path` | `str` | required | Path to the database directory |
| `num_flush_threads` | `int` | 2 | Flush worker threads |
| `num_compaction_threads` | `int` | 2 | Compaction worker threads |
| `log_level` | `LogLevel` | `LOG_INFO` | Minimum severity to log (process-wide) |
| `block_cache_size` | `int` | 64 MiB | Block cache size in bytes |
| `max_open_sstables` | `int` | 1024 | Maximum open sstable file handles; lowered at open to fit the open-file ceiling |
| `log_to_file` | `bool` | `False` | Write the log to `<db_path>/LOG` instead of stderr |
| `log_truncation_at` | `int` | 0 | Log file size past which it is truncated (0 = never) |
| `memtable_write_buffer_size` | `int` | 64 MiB | Memory the active memtable may use before it is rotated |
| `memtable_skip_list_max_level` | `int` | 12 | Memtable skip list max level |
| `memtable_skip_list_probability` | `float` | 0.25 | Memtable skip list level probability |
| `memtable_sync_mode` | `SyncMode` | `SYNC_NONE` | Durability mode for the write-ahead log |
| `memtable_sync_interval_us` | `int` | 1,000,000 | fsync interval in microseconds for `SYNC_INTERVAL` |
| `value_separation_threshold` | `int` | 1024 | Values at or above this size go to the shared value log |
| `vlog_segment_size` | `int` | 256 MiB | Size at which the value log seals a segment |
| `memtable_l0_queue_stall_threshold` | `int` | 16 | Immutable memtable queue depth at which writes stall (0 = never) |
| `memtable_idle_flush_seconds` | `int` | 30 | Seconds an unwritten active memtable waits before rotation (0 = never) |
| `txn_timeout_seconds` | `int` | 0 | Seconds a transaction may stay active (0 = no timeout); see `set_timeout` |

## Column Family Configuration Reference

`ColumnFamilyConfig` is a dataclass whose defaults come from `tidesdb_default_column_family_config()`; `tidesdb.default_column_family_config()` returns them. Configurations compare equal field by field, so one read back through `cf.get_stats().config` can be compared with the one you created.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `level_size_ratio` | `int` | 10 | Target size ratio between successive levels |
| `min_levels` | `int` | 1 | Floor on the level count |
| `dividing_level_offset` | `int` | 1 | How far above the largest level the dividing level sits |
| `keep_values_inline` | `bool` | `False` | Keep every value in the key log whatever the value separation threshold |
| `btree_klog_block_size` | `int` | 4096 | Target btree key-log node size in bytes |
| `encoding_pipeline` | `list[CompressionAlgorithm]` | `[]` | Encodings applied in order, at most eight |
| `compression_algorithm` | property | | One-stage view of `encoding_pipeline`; `NO_COMPRESSION` clears it |
| `enable_bloom_filter` | `bool` | `True` | Build bloom filters for point lookups |
| `bloom_fpr` | `float` | 0.01 | Bloom filter false-positive rate |
| `default_isolation_level` | `IsolationLevel` | `READ_COMMITTED` | Isolation level for `begin_txn_cf` |
| `l1_file_count_trigger` | `int` | 4 | L1 sstable count that triggers compaction (0 = off) |
| `tombstone_density_trigger` | `float` | 0.5 | Tombstone density at or above which an sstable escalates compaction (0 = off) |
| `tombstone_density_min_entries` | `int` | 4096 | Minimum entries for an sstable to be judged by the density trigger |

## Error Handling

Every failure raises `tidesdb.TidesDBError`, carrying the library's code in `code` and a message built from `tidesdb.strerror(code)`.

```python
try:
    txn.get(cf, b"key")
except tidesdb.TidesDBError as e:
    if e.is_not_found():
        ...
    elif e.is_locked():
        ...  # transient, retry
    elif e.code == tidesdb.TDB_ERR_NO_SPACE:
        ...  # free space and retry
    else:
        raise
```

| Constant | Value | Meaning |
|----------|-------|---------|
| `TDB_SUCCESS` | 0 | Success |
| `TDB_ERR_MEMORY` | -1 | Memory allocation failed |
| `TDB_ERR_INVALID_ARGS` | -2 | Invalid arguments, or a call not allowed in the current state |
| `TDB_ERR_NOT_FOUND` | -3 | Not found |
| `TDB_ERR_IO` | -4 | I/O error |
| `TDB_ERR_CORRUPTION` | -5 | Data corruption |
| `TDB_ERR_EXISTS` | -6 | Already exists |
| `TDB_ERR_CONFLICT` | -7 | Another transaction committed a conflicting write first |
| `TDB_ERR_TOO_LARGE` | -8 | A value does not fit the space that must hold it |
| `TDB_ERR_MEMORY_LIMIT` | -9 | Memory limit exceeded |
| `TDB_ERR_INVALID_DB` | -10 | Invalid handle, or the database is closing or closed |
| `TDB_ERR_UNKNOWN` | -11 | Unknown error |
| `TDB_ERR_LOCKED` | -12 | Transient contention; retry |
| `TDB_ERR_READONLY` | -13 | The database is read-only |
| `TDB_ERR_TXN_EXPIRED` | -14 | The transaction's timeout passed |
| `TDB_ERR_NO_SPACE` | -15 | The device or filesystem is out of space |
| `TDB_ERR_TXN_ABORTED` | -16 | Aborted through `request_abort()` |
| `TDB_ERR_TOO_OLD` | -17 | The point in time asked for is no longer readable |
| `TDB_ERR_ROOT_EXECUTION` | -18 | The database was opened by a root process |

`TidesDBError` helpers: `is_not_found()`, `is_conflict()`, `is_locked()`, and `TidesDBError.from_code(code, context)` to build one.

### Retrying on Contention

`TDB_ERR_LOCKED` is transient contention, never a failed operation and never data loss: something else held what the call needed, nothing was written, and the remedy is to try again. It is not confined to operations that take a family exclusively; a read has to open sstables and walk sources a compaction may be moving, so any get, existence check or iterator step can report it too. Treat it as retry, never as absence.

A commit or prepare that reports it, held behind a backup past its wait bound, has ended its transaction, so there the whole transaction is retried, as on `TDB_ERR_CONFLICT`. A `commit_prepared` that reports it stays prepared and the call itself is retried.

```python
import time

for attempt in range(10):
    try:
        with db.begin_txn() as txn:
            txn.put(cf, b"k", b"v")
            txn.commit()
        break
    except tidesdb.TidesDBError as e:
        if not (e.is_locked() or e.is_conflict()):
            raise
        time.sleep(0.001 * (1 << attempt))
```

`TDB_ERR_NO_SPACE` is distinct from `TDB_ERR_IO` because it says what to do: the data is intact and the operation succeeds once space is freed.

## Thread Safety

| Object | Shared across threads |
|--------|-----------------------|
| `TidesDB` | Yes |
| `ColumnFamily` | Yes |
| `Snapshot` | Yes; many threads may begin transactions at one snapshot |
| `Transaction` | No; use it from one thread at a time. `request_abort()` may be called from any thread |
| `Iterator` | No; use it on the thread that owns its transaction |

The C calls release the GIL while they run, so threads doing reads and commits proceed in parallel inside the engine.

## Complete Example

```python
import tidesdb

with tidesdb.TidesDB.open("./mydb", log_level=tidesdb.LogLevel.LOG_WARN) as db:
    config = tidesdb.ColumnFamilyConfig()
    if tidesdb.compression_available(tidesdb.CompressionAlgorithm.LZ4_COMPRESSION):
        config.compression_algorithm = tidesdb.CompressionAlgorithm.LZ4_COMPRESSION
    db.create_column_family("users", config)
    users = db.get_column_family("users")

    with db.begin_txn() as txn:
        txn.put(users, b"user:1", b"alice")
        txn.put(users, b"user:2", b"bob")
        txn.put(users, b"session:1", b"token", ttl=3600)
        txn.commit()

    with db.begin_txn() as txn:
        print(txn.get(users, b"user:1"))
        with txn.new_iterator(users) as it:
            it.seek(b"user:")
            for key, value in it:
                if not key.startswith(b"user:"):
                    break
                print(key, value)

    with db.begin_txn() as txn:
        txn.delete_prefix(users, b"session:")
        txn.commit()

    db.checkpoint()
    stats = users.get_stats()
    print(stats.total_keys, stats.num_levels)
```

## Utility Functions

| Function | Description |
|----------|-------------|
| `tidesdb.TIDESDB_VERSION` | The TidesDB release these bindings target (`"10.3.0"`) |
| `tidesdb.strerror(code)` | The library's description of an error code |
| `tidesdb.compression_available(algo)` | Whether the library was built with a codec |
| `tidesdb.raise_open_file_limit(desired)` | See [Open File Limit](#open-file-limit) |
| `tidesdb.default_config()` | The library's database defaults |
| `tidesdb.default_column_family_config()` | The library's column family defaults |
| `tidesdb.stall_reason_name(reason)` | Stable short name of a `StallReason` |
| `tidesdb.io_class_name(io_class)` | Stable short name of an `IoClass` |

Limits are exported as `TDB_MAX_CF_NAME_LEN`, `TDB_ENCODING_PIPELINE_MAX`, `TDB_MAX_RANGE_BOUND_SIZE`, `TDB_MAX_LEVELS` and `TDB_MAX_ENCODING_CHAINS`.

## Migrating from 0.11.x

Version 0.12.0 targets TidesDB 10.3.0 and is a breaking change. The on-disk format is new as well: **a TidesDB 9 database cannot be opened by TidesDB 10**; see [Upgrading from TidesDB 9](#upgrading-from-tidesdb-9-package-011x).

### Removed

TidesDB 10 no longer has these features, so neither do the bindings.

- Object store and S3: `ObjStoreConfig`, `ObjStoreBackend`, `objstore_default_config`, `objstore_fs_create`, `objstore_s3_create`, `objstore_s3_create_config`, and the `object_store` and `object_store_config` options.
- Replicas: `TidesDB.promote_to_primary` and every replica setting.
- Comparators: `TidesDB.register_comparator`, `TidesDB.get_comparator`, `COMPARATOR_FUNC` and `ColumnFamilyConfig.comparator_name`. Keys are ordered bytewise.
- INI files: `save_config_to_ini` and `load_config_from_ini`.
- `init` and `finalize`. The library needs no process setup.
- `TidesDB.purge`, `ColumnFamily.purge`, `TidesDB.cancel_background_work`, `TidesDB.delete_column_family` (use `drop_column_family` by name) and `ColumnFamily.range_cost` (use `range_stats`).
- `Config` fields `max_memory_usage`, `unified_memtable`, `max_concurrent_flushes` and `finish_compactions_on_close`. The memtable is always shared by every column family.
- `ColumnFamilyConfig` fields `write_buffer_size`, `klog_value_threshold`, `enable_block_indexes`, `index_sample_ratio`, `block_index_prefix_len`, `sync_mode`, `sync_interval_us`, `skip_list_max_level`, `skip_list_probability`, `min_disk_space`, `use_btree`, `object_lazy_compaction` and `object_prefetch_compaction`. Memtable, sync and value separation settings moved to `Config`; the btree is the only key-log format.
- Error codes `TDB_ERR_BUSY` and `TDB_ERR_PRECONDITION`. Contention is reported as `TDB_ERR_LOCKED`.
- `LogLevel.LOG_DEBUG` and `LogLevel.LOG_FATAL`.

### Moved

- `ColumnFamily.flush_memtable`, `ColumnFamily.is_flushing` and `ColumnFamily.sync_wal` are now `TidesDB.flush_memtable`, `TidesDB.is_flushing` and `TidesDB.sync_wal`, since the memtable and the write-ahead log are shared.
- `Config.unified_memtable_write_buffer_size`, `unified_memtable_skip_list_max_level`, `unified_memtable_skip_list_probability`, `unified_memtable_sync_mode` and `unified_memtable_sync_interval_us` are now `memtable_write_buffer_size`, `memtable_skip_list_max_level`, `memtable_skip_list_probability`, `memtable_sync_mode` and `memtable_sync_interval_us`.

### Changed

- `Transaction.put(..., ttl=)` takes a lifetime in seconds from now, no longer an absolute unix time, and defaults to `0` (never expires) instead of `-1`. `CommitOp.ttl` is the absolute expiry or `None`.
- `TidesDB.checkpoint()` takes no directory. It is now a durability barrier in the live database; use `backup(dir)` for a copy.
- `ColumnFamily.get_stats()` returns `CfStats` (was `Stats`), with the current `name`, `unflushed_key_count` and `filter_resident_bytes`. `memtable_size`, `hit_rate`, `use_btree` and `flush_count` are gone (memtable and cache figures are database-wide).
- `DbStats` follows the TidesDB 10 struct: memory pressure, queue, object store, replica and `unified_*` fields are gone; transaction, value log and write stall figures are new.
- `ColumnFamilyConfig.compression_algorithm` is a property over the new `encoding_pipeline` list. The default is no compression instead of LZ4.
- `LogLevel` values follow TidesDB 10: `LOG_NONE` 0, `LOG_TRACE` 1, `LOG_INFO` 2, `LOG_WARN` 3, `LOG_ERROR` 4.
- `Config` and `ColumnFamilyConfig` defaults are read from the library instead of being written into the bindings.
- `TidesDB.open(path, **options)` accepts any `Config` field by name.
- `TidesDBError` messages come from the library's `tidesdb_strerror`.
- `TidesDB.close()` closes the iterators, transactions and snapshots still open on it.
- Iterator keys and values are copied out and freed by the bindings, as TidesDB 10 hands them to the caller.
- A missing or too old shared library is reported at import with the symbol it lacks. The library can be chosen with `TIDESDB_LIBRARY`.

### Added

- Transactions: `get_notrack`, `contains`, `get_ttl`, `get_latest`, `set_write_base`, `delete_range`, `delete_prefix`, `set_timeout`, `request_abort`, `read_snapshot`, `state`, `prepare`, `commit_prepared`, `rollback_prepared` and `new_range_iterator`, plus `TxnState`.
- `TidesDB.begin_txn_cf`, `snapshot`, `begin_txn_at_snapshot`, `begin_txn_at_seq`, `oldest_readable_seq`, `recover_prepared` and `PreparedTransaction`, plus `Snapshot`.
- `Iterator.ttl()`.
- `ColumnFamily.estimate_cardinality` and `ColumnFamily.range_stats`.
- `TidesDB.get_stall_stats`, `get_io_stats`, `get_klog_encoding_stats` and `get_vlog_encoding_stats`, with `StallReason`, `IoClass`, `stall_reason_name` and `io_class_name`.
- `CommitOp.range_end` for range and prefix deletes.
- `Config` fields `value_separation_threshold`, `vlog_segment_size`, `memtable_l0_queue_stall_threshold`, `memtable_idle_flush_seconds` and `txn_timeout_seconds`; `ColumnFamilyConfig` fields `keep_values_inline`, `btree_klog_block_size`, `encoding_pipeline` and `l1_file_count_trigger`.
- Error codes `TDB_ERR_TXN_EXPIRED`, `TDB_ERR_NO_SPACE`, `TDB_ERR_TXN_ABORTED`, `TDB_ERR_TOO_OLD` and `TDB_ERR_ROOT_EXECUTION`; `strerror`; `TidesDBError.is_not_found`, `is_conflict` and `is_locked`.
- `TIDESDB_VERSION` and the limit constants.

## Testing

```bash
pip install -e ".[dev]"

# run all tests
pytest

# a single file or test
pytest tests/test_transactions.py
pytest tests/test_transactions.py -k write_base

# against a library that is not on the default search path
TIDESDB_LIBRARY=/path/to/libtidesdb.so.10 pytest

# formatting, lint and types
black --check src tests
ruff check src tests
mypy src
```

Tests create their databases under the system temporary directory; set `TMPDIR` to put them elsewhere.
