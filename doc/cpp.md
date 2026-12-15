---
title: TidesDB C++ API Reference
description: C++ API reference for TidesDB
---

<div class="no-print">

If you want to download the source of this document, you can find it [here](https://github.com/tidesdb/tidesdb-cpp/blob/master/doc/cpp.md).

<hr/>

</div>

## Getting Started

tidesdb-cpp is a C++17 binding for TidesDB, an embeddable key-value storage engine based on a log-structured merge-tree. Every handle is an RAII object and every failure is thrown as a `tidesdb::Exception`. This release (2.6.0) binds **TidesDB 10.3.0**.

### Versioning

| tidesdb-cpp | TidesDB |
|-------------|---------|
| 2.5.x and older | 9.x |
| 2.6.x | 10.x, at least 10.3.0 |

TidesDB 10 cannot open a database written by TidesDB 9. See [Migrating from 2.5.x](#migrating-from-25x) for what changed in the API.

### Prerequisites

- A C++17 compiler (GCC, Clang, or MinGW-w64)
- CMake 3.16 or newer
- TidesDB 10.3.0 built and installed, with the compression libraries it was built with (zstd, lz4 and snappy by default)

TidesDB refuses to open a database when the process runs as root on POSIX systems (`ErrorCode::RootExecution`), so run your program, and the tests, as an ordinary user.

### Building TidesDB

```bash
git clone --depth 1 --branch v10.3.0 https://github.com/tidesdb/tidesdb.git
cd tidesdb
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DTIDESDB_BUILD_TESTS=OFF
cmake --build build
cmake --install build --prefix "$HOME/tidesdb-10.3.0"
```

### Building the Binding

Point `CMAKE_PREFIX_PATH` at the TidesDB install. Its `include` and `lib` directories are searched before the system ones, so an older TidesDB under `/usr/local` is not picked up by mistake. `TIDESDB_INCLUDE_DIR` and `TIDESDB_LIBRARY` can be set instead to name the header directory and the library file directly.

```bash
git clone https://github.com/tidesdb/tidesdb-cpp.git
cd tidesdb-cpp
cmake -S . -B build -DCMAKE_PREFIX_PATH="$HOME/tidesdb-10.3.0" -DCMAKE_BUILD_TYPE=Release
cmake --build build
cmake --install build --prefix "$HOME/tidesdb-cpp"
```

The binding is a static library, `tidesdb_cpp`, exported as `tidesdb::cpp`:

```cmake
find_package(tidesdb_cpp REQUIRED)
target_link_libraries(my_app PRIVATE tidesdb::cpp)
```

On Windows TidesDB builds as a static library, so the binding also links the zstd, lz4 and snappy libraries it finds.

### Including

```cpp
#include <tidesdb/tidesdb.hpp>
```

The header includes `<tidesdb/db.h>`, so the C API stays available next to the wrapper, and every wrapper type exposes its C handle through `handle()`.

## Migrating from 2.5.x

TidesDB 10 is a new major version and the binding follows it. A database written by TidesDB 9 cannot be opened. To keep data, read it out with a program built against 2.5.x and write it into a new database with a program built against 2.6.0; the two versions link libraries exporting the same `tidesdb_*` symbols and cannot share a binary.

### Removed

| 2.5.x | Reason |
|-------|--------|
| `tidesdb::init`, `tidesdb::finalize`, allocator hooks | TidesDB 10 has no global init or pluggable allocator |
| Custom comparators, `registerComparator`, `getComparator`, `comparatorName`, `comparatorCtxStr`, the `comparators` namespace | Keys are always ordered byte-wise; encode keys so their bytes sort the way you need |
| Object store, S3 and filesystem connectors, `ObjectStoreConfig`, every object store and replica field of `Config`, `promoteToPrimary` | TidesDB 10 has no object store or replica mode |
| `ColumnFamilyConfig::loadFromIni`, `saveToIni` | No INI configuration files |
| `TidesDB::purge`, `ColumnFamily::purge` | Use `flushMemtable`, `compact` or `checkpoint` |
| `ColumnFamily::rangeCost` | Use `ColumnFamily::rangeStats` |
| `TidesDB::cancelBackgroundWork` | Background work stops at close |
| `TidesDB::deleteColumnFamily(ColumnFamily&)` | Use `dropColumnFamily(name)` |
| `ColumnFamilyConfig` fields `writeBufferSize`, `klogValueThreshold`, `enableBlockIndexes`, `indexSampleRatio`, `blockIndexPrefixLen`, `syncMode`, `syncIntervalUs`, `skipListMaxLevel`, `skipListProbability`, `minDiskSpace`, `l0QueueStallThreshold`, `useBtree` | The memtable and WAL are shared by the whole database, so their settings moved to `Config`; the btree is the only key log format |
| `Config` fields `maxMemoryUsage`, `unifiedMemtable`, `maxConcurrentFlushes`, `finishCompactionsOnClose` | The memtable is always shared; the other limits no longer exist |
| `Stats::memtableSize`, `hitRate`, `useBtree`, `flushCount` and the memory, queue, unified, object store and replica fields of `DbStats` | Not reported by TidesDB 10 |
| `ErrorCode::Busy`, `ErrorCode::Precondition` | Not returned by TidesDB 10 |
| `LogLevel::Debug`, `LogLevel::Fatal` | Replaced by `LogLevel::Trace`; there is no fatal level |

### Moved or Renamed

| 2.5.x | 2.6.0 |
|-------|-------|
| `ColumnFamily::flushMemtable()` | `TidesDB::flushMemtable()`, the memtable is shared |
| `ColumnFamily::isFlushing()` | `TidesDB::isFlushing()` |
| `ColumnFamily::syncWal()` | `TidesDB::syncWal()`, the WAL is shared |
| `ColumnFamilyConfig::syncMode`, `syncIntervalUs` | `Config::memtableSyncMode`, `memtableSyncIntervalUs` |
| `ColumnFamilyConfig::writeBufferSize`, `skipListMaxLevel`, `skipListProbability` | `Config::memtableWriteBufferSize`, `memtableSkipListMaxLevel`, `memtableSkipListProbability` |
| `ColumnFamilyConfig::l0QueueStallThreshold` | `Config::memtableL0QueueStallThreshold` |
| `ColumnFamilyConfig::klogValueThreshold` | `Config::valueSeparationThreshold`, per family `keepValuesInline` |
| `ColumnFamilyConfig::compressionAlgorithm` | `encodingPipeline`, or `setCompression(algorithm)` for a single stage |
| `Config::unifiedMemtable*` | `Config::memtable*` |
| `tidesdb::Stats` | `tidesdb::CfStats` |
| `DbStats::unifiedIsFlushing`, `unifiedNextCfIndex`, `unifiedWalGeneration` | `isFlushing`, `nextCfIndex`, `walGeneration` |
| `DbStats::flushPendingCount`, `totalImmutableCount` | `immutableMemtableCount` |

### Changed

| Call | 2.5.x | 2.6.0 |
|------|-------|-------|
| `Transaction::put(cf, key, value, ttl)` | `ttl` was an absolute Unix time, `-1` for none | `ttl` is a lifetime in seconds from now, `0` (the default) or less for none |
| `TidesDB::checkpoint` | `checkpoint(dir)` wrote a copy | `checkpoint()` is a durability barrier in the live database; use `backup(dir)` for a copy |
| `CfStats::config` | `std::optional` | Always present |
| `Iterator::seek`, `seekForPrev`, `seekToFirst`, `seekToLast` | Threw when nothing was there | Leave the iterator invalid |
| `Iterator::key`, `value` | Leaked the library's buffer | Copy and release it |
| `ColumnFamilyConfig`, `Config` defaults | Hand-picked | Match `tidesdb_default_column_family_config` and `tidesdb_default_config` |
| Column family handles | Bare C handle | Carry their name and the database they belong to |

### Added

| Area | Calls |
|------|-------|
| Transactions | `beginTransaction(ColumnFamily&)`, `beginTransactionAtSnapshot`, `beginTransactionAtSeq`, `getNotrack`, `contains`, `getTtl`, `getLatest`, `setWriteBase`, `deleteRange`, `deletePrefix`, `setTimeout`, `requestAbort`, `readSnapshot`, `state` |
| Snapshots | `TidesDB::createSnapshot`, `Snapshot`, `oldestReadableSeq` |
| Two-phase commit | `prepare`, `commitPrepared`, `rollbackPrepared`, `TidesDB::recoverPrepared`, `PreparedTransaction` |
| Iterators | `newRangeIterator`, `Iterator::ttl`, byte vector `seek` and `seekForPrev` |
| Commit hooks | `setCommitHook(CommitHook)` taking a `std::function`, `CommitOp`, `CommitOp::rangeEnd` |
| Statistics | `ColumnFamily::estimateCardinality`, `rangeStats`, `TidesDB::getStallStats`, `getIoStats`, `getKlogEncodingStats`, `getVlogEncodingStats`, `stallReasonName`, `ioClassName` |
| Configuration | `ColumnFamilyConfig::encodingPipeline`, `keepValuesInline`, `btreeKlogBlockSize`; `Config::valueSeparationThreshold`, `vlogSegmentSize`, `memtableIdleFlushSeconds`, `txnTimeoutSeconds` |
| Utilities | `tidesdb::strerror`, `compressionAvailable`, `raiseOpenFileLimit`, `Exception::isNotFound`, `isConflict`, `isLocked` |
| Error codes | `NoSpace`, `TxnExpired`, `TxnAborted`, `TooOld`, `RootExecution` |

## Usage

### Opening and Closing a Database

```cpp
#include <tidesdb/tidesdb.hpp>

int main()
{
    tidesdb::Config config;
    config.dbPath = "./mydb";
    config.numFlushThreads = 2;
    config.numCompactionThreads = 2;
    config.logLevel = tidesdb::LogLevel::Warn;
    config.blockCacheSize = 64 * 1024 * 1024;
    config.maxOpenSSTables = 1024;

    tidesdb::TidesDB db(config);
    // ...
    return 0;
}  // the destructor closes the database
```

`TidesDB::defaultConfig()` returns the library's defaults, which are also what a default-constructed `Config` holds. Opening a directory that another handle already has open throws `ErrorCode::Locked`.

`TidesDB` is movable but not copyable. Column family handles, transactions and snapshots must not outlive the database they came from.

### Column Families

A column family is an independent key space with its own configuration. All column families share one memtable, one write-ahead log and one value log.

```cpp
auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
cfConfig.setCompression(tidesdb::CompressionAlgorithm::LZ4);
db.createColumnFamily("users", cfConfig);

tidesdb::ColumnFamily cf = db.getColumnFamily("users");

for (const auto& name : db.listColumnFamilies())
{
    std::cout << name << "\n";
}

db.renameColumnFamily("users", "accounts");
db.cloneColumnFamily("accounts", "accounts_copy");  // point-in-time copy
db.dropColumnFamily("accounts_copy");
```

Creating a name that exists throws `ErrorCode::Exists`; getting, dropping or cloning a missing one throws `ErrorCode::NotFound`. `ColumnFamily::name()` is the name it was fetched under and does not follow a rename; fetch a new handle after renaming. Rename, clone and drop can throw `ErrorCode::Locked` while a compaction holds the family; retry them.

### Reading and Writing

Every read and write goes through a transaction. Keys and values are taken as `std::string_view` or as `std::vector<std::uint8_t>`, and reads return `std::vector<std::uint8_t>`.

```cpp
{
    auto txn = db.beginTransaction();
    txn.put(cf, "user:1", "alice");
    txn.put(cf, "session:1", "token", 3600);  // expires in an hour
    txn.commit();
}

{
    auto txn = db.beginTransaction();
    std::vector<std::uint8_t> value = txn.get(cf, "user:1");
    std::string text(value.begin(), value.end());
}
```

A missing key throws `ErrorCode::NotFound` from `get`. A transaction destroyed without `commit` is rolled back.

| Method | Description |
|--------|-------------|
| `put(cf, key, value, ttl = 0)` | Buffer a write. `ttl` is a lifetime in seconds; `0` or less never expires |
| `get(cf, key)` | Read at the transaction's snapshot and add the key to its read set |
| `getNotrack(cf, key)` | Read without adding the key to the read set, so it cannot cause a conflict |
| `contains(cf, key)` | `true` when the key is visible; does not add it to the read set |
| `getTtl(cf, key)` | The absolute expiry as a Unix time, or `std::nullopt` when the key never expires; throws `NotFound` for a missing key |
| `del(cf, key)` | Delete a key |
| `singleDelete(cf, key)` | Delete a key written at most once since it was last deleted, so compaction can drop the delete together with the put |
| `deleteRange(cf, lo, hi)` | Delete every key in `[lo, hi)`; without `hi` it runs to the end of the family |
| `deletePrefix(cf, prefix)` | Delete every key starting with `prefix` |

`getNotrack` and `contains` suit existence probes, such as uniqueness checks, that should not make a commit conflict at `RepeatableRead` or above.

A range delete costs one entry however many keys it covers, and it deletes keys written before it whether or not they are visible to the transaction. A write to a key inside the range survives it when it is newer: buffered after it in the same transaction, or committed later. The lower bound must not be empty (a single zero byte is below every key), and each bound is at most `TDB_MAX_RANGE_BOUND_SIZE` bytes.

```cpp
auto txn = db.beginTransaction();
txn.deleteRange(cf, "log:2024", std::string_view("log:2025"));
txn.deleteRange(cf, "tmp:");  // to the end of the family
txn.deletePrefix(cf, "session:");
txn.commit();
```

A transaction can write to several column families and commits them atomically.

### Reading the Latest Version

At `Snapshot` isolation a transaction reads from its snapshot, and a write it commits is checked against every version committed after that snapshot. A caller that holds its own lock on a key, such as a SQL layer doing a locking read, can read the newest committed version instead and have its write checked from there.

| Method | Returns | Notes |
|--------|---------|-------|
| `getLatest(cf, key)` | `LatestValue` | `value` is the newest committed value, `std::nullopt` when absent; `seq` is the sequence to pass to `setWriteBase`. The transaction's own write is returned as in `get`. Below `Snapshot` this is `get` with a sequence of 0 |
| `setWriteBase(cf, key, base)` | `void` | Check the write of `key` at commit against versions committed after `base` instead of after the snapshot. Below `Snapshot` it does nothing |

The lowest base noted for a key is kept, it is capped at the first `getLatest` of the key, and a rollback to a savepoint drops the bases noted after it. A commit later than the base still conflicts. A base above what has committed throws `ErrorCode::InvalidArgs`.

```cpp
auto txn = db.beginTransaction(tidesdb::IsolationLevel::Snapshot);
// the caller already holds its own lock on row:7
tidesdb::LatestValue latest = txn.getLatest(cf, "row:7");
int next = latest.value ? (*latest.value)[0] + 1 : 1;
txn.put(cf, "row:7", std::string(1, static_cast<char>(next)));
txn.setWriteBase(cf, "row:7", latest.seq);
txn.commit();
```

### Transactions

#### Isolation Levels

```cpp
auto txn = db.beginTransaction(tidesdb::IsolationLevel::Serializable);
```

| Level | Description |
|-------|-------------|
| `ReadUncommitted` | Sees the newest version of every key, committed or not |
| `ReadCommitted` | Sees what has committed at each read (the default) |
| `RepeatableRead` | Reads from a snapshot taken at begin; conflicts when a key it read was overwritten |
| `Snapshot` | Reads from a snapshot; conflicts when a key it writes was written after the snapshot |
| `Serializable` | Snapshot isolation plus read-write conflict detection |

`beginTransaction()` uses `ReadCommitted`; `beginTransaction(cf)` uses the column family's `defaultIsolationLevel`. `readSnapshot()` returns the sequence the transaction reads at, `UINT64_MAX` at `ReadUncommitted`.

#### Handling Conflicts and Retries

A commit that loses a conflict throws `ErrorCode::Conflict` and the transaction is aborted; run the whole transaction again.

`ErrorCode::Locked` is transient contention: nothing was written and retrying succeeds. A `commit` or `prepare` that throws `Locked` behind a backup has already aborted its transaction, so the whole transaction is retried. A `commitPrepared` that throws `Locked` leaves the transaction prepared, so retry `commitPrepared` itself.

```cpp
for (;;)
{
    try
    {
        auto txn = db.beginTransaction(tidesdb::IsolationLevel::Snapshot);
        auto balance = txn.get(cf, "balance");
        // ... compute ...
        txn.put(cf, "balance", "42");
        txn.commit();
        break;
    }
    catch (const tidesdb::Exception& e)
    {
        if (!e.isConflict() && !e.isLocked())
        {
            throw;
        }
    }
}
```

#### Savepoints

```cpp
auto txn = db.beginTransaction();
txn.put(cf, "a", "1");
txn.savepoint("sp1");
txn.put(cf, "b", "2");
txn.rollbackToSavepoint("sp1");  // drops b
txn.releaseSavepoint("sp1");
txn.commit();
```

A missing savepoint throws `ErrorCode::NotFound`.

#### Reset

`reset(isolation)` discards a finished or open transaction's buffered state and reuses the handle at a new isolation level, which avoids an allocation per transaction. Iterators still open under it are detached.

An isolation value outside `ReadUncommitted` to `Serializable`, such as one cast from an integer, throws `ErrorCode::InvalidArgs` before anything is discarded, so the transaction is left as it was. `beginTransaction(isolation)` refuses such a value the same way.

```cpp
auto txn = db.beginTransaction();
txn.put(cf, "a", "1");
txn.commit();
txn.reset(tidesdb::IsolationLevel::ReadCommitted);
txn.put(cf, "b", "2");
txn.commit();
```

#### State

`state()` returns `TxnState::Active`, `Prepared`, `Committed` or `Aborted`.

#### Timeouts

`setTimeout(seconds)` expires the transaction once it has been active that long; `0` clears it. `Config::txnTimeoutSeconds` sets a default for every transaction. An expired transaction is aborted and every later operation throws `ErrorCode::TxnExpired`. The deadline is checked against a clock the engine updates once a second, so expiry can trail the deadline by up to a second.

#### Aborting from Another Thread

`requestAbort()` is the one transaction call that may be made from another thread while the owner is using it. Every operation after the request, commit included, throws `ErrorCode::TxnAborted`. The transaction object itself must still be alive.

```cpp
auto txn = db.beginTransaction();
std::thread watchdog([&txn] { txn.requestAbort(); });
watchdog.join();
// txn.commit() now throws TxnAborted
```

### Snapshots and Point-in-Time Reads

A snapshot pins a point in time so that transactions can read there later.

```cpp
tidesdb::Snapshot snapshot = db.createSnapshot();
// ... later writes ...
auto txn = db.beginTransactionAtSnapshot(snapshot);
auto old = txn.get(cf, "key");  // as of the snapshot
```

`Snapshot::seq()` returns its sequence; the destructor releases it. Many transactions can begin at one snapshot.

`beginTransactionAtSeq(seq)` reads at a sequence no snapshot was taken at, for example one read from `readSnapshot()`. A sequence stays readable only while something holds the reclamation floor under it, an open transaction or a snapshot; once a collection has run past it the call throws `ErrorCode::TooOld`. `oldestReadableSeq()` returns the oldest sequence that can still be read.

### Two-Phase Commit

```cpp
auto txn = db.beginTransaction();
txn.put(cf, "k", "v");
txn.prepare("xid-42");   // phase one, durable and invisible
// ... coordinator collects votes ...
txn.commitPrepared();    // or txn.rollbackPrepared()
```

`prepare` runs the same conflict checks as `commit`. The id is a string or byte vector and must not be empty. A prepared transaction keeps its snapshot and its claims until it is resolved. Calling `commitPrepared` or `rollbackPrepared` on a transaction that never prepared throws `ErrorCode::InvalidArgs`.

#### Recovering Prepared Transactions

A prepared transaction that was never resolved, because the process exited or the handle was destroyed, stays in doubt across a restart. After opening, `recoverPrepared()` returns each one with its id, in the `Prepared` state, for the coordinator to resolve.

```cpp
for (auto& prepared : db.recoverPrepared())
{
    std::string xid(prepared.xid.begin(), prepared.xid.end());
    if (coordinatorCommitted(xid))
    {
        prepared.txn.commitPrepared();
    }
    else
    {
        prepared.txn.rollbackPrepared();
    }
}
```

Resolve each recovered transaction once.

### Iterating Over Data

```cpp
auto txn = db.beginTransaction();
auto iter = txn.newIterator(cf);

for (iter.seekToFirst(); iter.valid(); iter.next())
{
    auto [key, value] = iter.keyValue();
}

for (iter.seekToLast(); iter.valid(); iter.prev())
{
    auto key = iter.key();
}

iter.seek("user:");          // first key >= user:
iter.seekForPrev("user:~");  // last key <= user:~
```

| Method | Description |
|--------|-------------|
| `seekToFirst()`, `seekToLast()` | Position at either end |
| `seek(key)` | First key at or after `key` |
| `seekForPrev(key)` | Last key at or before `key` |
| `valid()` | Whether the iterator rests on an entry |
| `next()`, `prev()` | Step |
| `key()`, `value()`, `keyValue()` | Copies of the current entry |
| `ttl()` | The current entry's absolute expiry, `std::nullopt` when it never expires |

A seek that finds nothing leaves the iterator invalid rather than throwing. Destroying or resetting the transaction detaches its iterators, which then report invalid.

#### Range Iterators

`newRangeIterator(cf, lower, upper)` opens only the sstables whose keys can fall in `[lower, upper]`, so a narrow scan costs what its range costs rather than what the whole family costs. The range is a promise about what will be read, not a fence: results outside it are undefined, so stop the scan at `upper` yourself.

```cpp
auto iter = txn.newRangeIterator(cf, "k0020", "k0030");
for (iter.seek("k0020"); iter.valid(); iter.next())
{
    auto key = iter.key();
    if (std::string(key.begin(), key.end()) >= "k0030")
    {
        break;
    }
}
```

### Commit Hooks (Change Data Capture)

A commit hook receives every committed batch for a column family. It can be a `std::function`:

```cpp
cf.setCommitHook(
    [](const std::vector<tidesdb::CommitOp>& ops, std::uint64_t commitSeq)
    {
        for (const auto& op : ops)
        {
            if (!op.isDelete)
            {
                std::cout << commitSeq << " put " << op.key << "\n";
            }
            else if (!op.rangeEnd.empty())
            {
                std::cout << commitSeq << " delete [" << op.key << ", " << op.rangeEnd << ")\n";
            }
            else
            {
                std::cout << commitSeq << " delete " << op.key << "\n";
            }
        }
        return 0;  // non-zero reports a failure
    });

cf.clearCommitHook();
```

or a C function and context pointer, either through `setCommitHook(fn, ctx)` or through `ColumnFamilyConfig::commitHookFn` and `commitHookCtx` at creation.

`CommitOp` fields:

| Field | Type | Description |
|-------|------|-------------|
| `key` | `std::string_view` | The key, or the inclusive lower bound of a range delete |
| `value` | `std::string_view` | The value; empty for every delete |
| `rangeEnd` | `std::string_view` | The exclusive upper bound of a range or prefix delete; empty otherwise |
| `ttl` | `std::time_t` | Absolute expiry as the engine stored it, `-1` when it never expires |
| `isDelete` | `bool` | A point, range or prefix delete |

The views point into engine memory and are valid only during the call. A prefix delete arrives as a range delete whose end is the first key past the prefix. A range delete with no upper bound arrives like a point delete of its lower bound.

The hook runs synchronously on the committing thread after the commit is logged and visible, including after `commitPrepared`. Commits on different threads can run it concurrently, so calls may arrive out of `commitSeq` order. A non-zero return or a thrown exception is logged by the engine but does not undo the commit. A `std::function` hook is owned by the database and kept until it closes, also after it is replaced or cleared. `updateRuntimeConfig` does not change the hook.

## Maintenance

| Call | Description |
|------|-------------|
| `db.flushMemtable()` | Rotate the shared memtable and flush it to sstables, waiting a bounded time for the queue to drain |
| `db.isFlushing()` | Whether the memtable is flushing or rotating |
| `cf.compact()` | Run one forced compaction pass on the family synchronously |
| `cf.compactRange(start, end)` | Compact synchronously every sstable overlapping `[start, end)`; either end may be `std::nullopt`, not both |
| `cf.isCompacting()` | Whether a compaction of the family is in progress |
| `db.syncWal()` | Force the write-ahead log to disk, whatever the sync mode |
| `db.checkpoint()` | Durability barrier: flush the memtable to L1, then force the value log, WAL and manifest to disk |
| `db.backup(dir)` | Write a directly openable copy of the committed state into `dir`, which must be absent or empty |
| `cf.updateRuntimeConfig(config, persist)` | Apply a new configuration to a live family, persisted to the manifest when `persist` is true |
| `tidesdb::raiseOpenFileLimit(n)` | Raise the process's open-file ceiling toward `n` before opening, so the database can keep more sstables open; returns the ceiling in effect, and `0` or less only reports it |

`flushMemtable`, `compact`, `compactRange`, `checkpoint`, `backup`, `renameColumnFamily` and `cloneColumnFamily` can throw `ErrorCode::Locked` when they cannot get the work they need in time; retry them.

```cpp
std::optional<std::string_view> start = "k0005";
cf.compactRange(start, std::nullopt);
```

## Statistics

### Column Family Statistics

```cpp
tidesdb::CfStats stats = cf.getStats();
std::cout << "levels " << stats.numLevels << " keys " << stats.totalKeys
          << " unflushed " << stats.unflushedKeyCount << "\n";
for (int i = 0; i < stats.numLevels; ++i)
{
    std::cout << "L" << i + 1 << " " << stats.levelSizes[i] << " bytes, "
              << stats.levelNumSSTables[i] << " sstables\n";
}
```

| Field | Description |
|-------|-------------|
| `numLevels` | Deepest level holding an sstable |
| `config` | The configuration in effect |
| `levelSizes`, `levelNumSSTables`, `levelKeyCounts`, `levelTombstoneCounts` | Per level, `numLevels` entries; index 0 is L1 |
| `totalKeys` | Keys summed over every sstable |
| `totalDataSize` | The family's key logs on disk |
| `avgKeySize`, `avgValueSize` | Average sizes in bytes |
| `readAmp` | Sstables a worst-case point read may probe |
| `btreeTotalNodes`, `btreeMaxHeight`, `btreeAvgHeight` | Btree shape across the family's sstables |
| `totalTombstones`, `tombstoneRatio` | Tombstones and their share of keys |
| `maxSstDensity`, `maxSstDensityLevel` | Worst per-sstable tombstone density and its level |
| `walBytesWritten`, `flushBytesWritten`, `compactionBytesWritten`, `compactionBytesRead`, `userBytesWritten` | Write amplification inputs |
| `compactionCount` | Compactions the family has run |
| `unflushedKeyCount` | Distinct keys only in the memtables |
| `filterResidentBytes` | Bloom filter memory held outside the block cache |

### Cardinality and Range Statistics

```cpp
std::uint64_t distinct = cf.estimateCardinality();

tidesdb::RangeStats rs = cf.rangeStats("k000", "k100");  // [keyA, keyB)
std::cout << rs.sstablesOverlapping << " runs, " << rs.estimatedKeys
          << (rs.keysExact ? " keys" : " keys (estimated)") << "\n";
```

`rangeStats` counts unflushed keys too.

### Database Statistics

```cpp
tidesdb::DbStats s = db.getDbStats();
std::cout << s.numColumnFamilies << " families, seq " << s.globalSeq << ", "
          << s.txnCommits << " commits, " << s.txnConflicts << " conflicts\n";
```

`DbStats` reports the column family count, immutable memtables awaiting flush, queued compactions, sstable totals, open sstables, the global sequence and oldest snapshot, live transactions and their memory, commit and conflict counters, memtable bytes, flush state, the next column family index and WAL generation, flush and compaction counters and byte totals, WAL and user bytes written, value log size, counts, live and dead bytes and reclaim counters, and write admission counters (`writesThrottled`, `writesBlocked`, `writeStallUs`, `writeStallCeilingHits`). Each field is documented in the header.

### Cache Statistics

```cpp
tidesdb::CacheStats c = db.getCacheStats();
std::cout << c.hits << " hits, " << c.misses << " misses, rate " << c.hitRate << "\n";
```

Fields are `enabled`, `totalEntries`, `totalBytes`, `hits`, `misses`, `hitRate` and `numPartitions`.

### Stall Statistics

Where writers have been made to wait since open, by reason.

```cpp
tidesdb::StallStats stalls = db.getStallStats();
for (auto reason : {tidesdb::StallReason::WalAppend, tidesdb::StallReason::RotateLock,
                    tidesdb::StallReason::RotateWork, tidesdb::StallReason::Admission,
                    tidesdb::StallReason::ManifestCommit})
{
    const auto& s = stalls[reason];
    std::cout << tidesdb::stallReasonName(reason) << " " << s.count << " waits, max "
              << s.maxUs << " us\n";
}
```

Each `StallStat` has `count`, `totalUs` and `maxUs`.

### I/O Statistics

Writes issued by the database, by class.

```cpp
tidesdb::IoStats io = db.getIoStats();
const auto& wal = io[tidesdb::IoClass::Wal];
std::cout << tidesdb::ioClassName(tidesdb::IoClass::Wal) << " " << wal.ops << " writes, "
          << wal.bytes << " bytes\n";
```

Each `IoStat` has `ops`, `bytes`, `totalUs` and `maxUs`; the classes are `SSTable`, `Wal` and `Vlog`.

### Encoding Statistics

`getKlogEncodingStats()` and `getVlogEncodingStats()` break the key logs and the value log down by the encoding chain applied, one `EncodingStats` per distinct chain.

```cpp
for (const auto& e : db.getKlogEncodingStats())
{
    std::cout << e.ids.size() << " stages, " << e.itemCount << " sstables, ratio " << e.ratio()
              << "\n";
}
```

| Field | Description |
|-------|-------------|
| `ids` | Codec ids in the order applied, empty when stored verbatim |
| `logicalBytes` | Size before encoding |
| `storedBytes` | Size on disk |
| `itemCount` | Sstables for the key logs, values for the value log |
| `ratio()` | `logicalBytes / storedBytes`, 0 when nothing is stored |

## Configuration

### Sync Modes

| Mode | Description |
|------|-------------|
| `SyncMode::None` | Leave flushing the WAL to the operating system (default) |
| `SyncMode::Interval` | Sync every `memtableSyncIntervalUs` microseconds |
| `SyncMode::Full` | Sync before every commit returns |

### Compression

`CompressionAlgorithm` is `None`, `Snappy`, `LZ4`, `LZ4Fast` or `Zstd`. `tidesdb::compressionAvailable(algorithm)` reports whether the linked TidesDB was built with it. `encodingPipeline` applies up to `TDB_ENCODING_PIPELINE_MAX` stages in order to key log nodes and separated values; `None` stages are skipped, and a longer pipeline throws `ErrorCode::InvalidArgs`.

```cpp
auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
cfConfig.setCompression(tidesdb::CompressionAlgorithm::Zstd);  // one stage
cfConfig.encodingPipeline = {tidesdb::CompressionAlgorithm::LZ4,
                             tidesdb::CompressionAlgorithm::Zstd};
```

### Log Levels

`LogLevel` is `Trace`, `Info`, `Warn`, `Error` or `None`. With `logToFile` the log goes to a file named `LOG` in the database directory, truncated past `logTruncationAt` bytes when that is non-zero.

## Database Configuration Reference

| Field | Default | Description |
|-------|---------|-------------|
| `dbPath` | | Database directory |
| `numFlushThreads` | 2 | Flush workers |
| `numCompactionThreads` | 2 | Compaction workers |
| `logLevel` | `Info` | Minimum level logged |
| `blockCacheSize` | 64 MiB | Block cache size, 0 disables it |
| `maxOpenSSTables` | 1024 | Open sstable budget, lowered at open to fit the open-file ceiling |
| `logToFile` | false | Log to `LOG` in the database directory |
| `logTruncationAt` | 0 | Truncate the log file past this size, 0 never |
| `memtableWriteBufferSize` | 64 MiB | Memory the shared memtable may use before it rotates |
| `memtableSkipListMaxLevel` | 12 | Skip list height |
| `memtableSkipListProbability` | 0.25 | Skip list level probability |
| `memtableSyncMode` | `None` | WAL durability mode |
| `memtableSyncIntervalUs` | 1000000 | Sync interval for `SyncMode::Interval` |
| `valueSeparationThreshold` | 1024 | Values at or above this size go to the value log |
| `vlogSegmentSize` | 256 MiB | Value log segment size |
| `memtableL0QueueStallThreshold` | 16 | Immutable memtables queued before writes stall, 0 never |
| `memtableIdleFlushSeconds` | 30 | Rotate an idle memtable after this long, 0 never |
| `txnTimeoutSeconds` | 0 | Default transaction timeout, 0 none |

## Column Family Configuration Reference

| Field | Default | Description |
|-------|---------|-------------|
| `levelSizeRatio` | 10 | Size ratio between successive levels |
| `minLevels` | 1 | Depth the tree does not shed below |
| `dividingLevelOffset` | 1 | How far above the largest level the dividing level sits |
| `keepValuesInline` | false | Keep every value in the key log, ignoring `valueSeparationThreshold` |
| `btreeKlogBlockSize` | 4096 | Target btree key log node size, 0 for the btree's choice |
| `encodingPipeline` | empty | Encodings applied in order; empty stores data verbatim |
| `enableBloomFilter` | true | Build bloom filters |
| `bloomFPR` | 0.01 | Bloom filter false positive rate |
| `defaultIsolationLevel` | `ReadCommitted` | Used by `beginTransaction(cf)` |
| `l1FileCountTrigger` | 4 | L1 sstable count that triggers compaction |
| `tombstoneDensityTrigger` | 0.5 | Per-sstable tombstone density that escalates compaction, 0 disables it |
| `tombstoneDensityMinEntries` | 4096 | Sstables with fewer entries are not judged by density |
| `commitHookFn`, `commitHookCtx` | null | Commit hook installed at creation; not persisted |

Every field except the commit hook is persisted with the family and can be changed with `updateRuntimeConfig`.

## Error Handling

Every failure throws `tidesdb::Exception`, a `std::runtime_error` whose message names the operation and carries the library's message and code.

```cpp
try
{
    auto value = txn.get(cf, "key");
}
catch (const tidesdb::Exception& e)
{
    if (e.isNotFound())
    {
        // absent
    }
    else if (e.code() == tidesdb::ErrorCode::NoSpace)
    {
        // retry once space is freed
    }
    else
    {
        std::cerr << e.what() << "\n";
    }
}
```

| Member | Description |
|--------|-------------|
| `code()` | The `ErrorCode` |
| `isNotFound()`, `isConflict()`, `isLocked()` | Shorthands for the codes callers branch on |
| `Exception::errorMessage(int)` | The library's message for a raw code |

`tidesdb::strerror(code)` returns the library's message for an `ErrorCode`.

| ErrorCode | C code | Meaning |
|-----------|--------|---------|
| `Success` | 0 | Success |
| `Memory` | -1 | Memory allocation failed |
| `InvalidArgs` | -2 | Invalid arguments |
| `NotFound` | -3 | Key or resource not found |
| `IO` | -4 | I/O error |
| `Corruption` | -5 | Data corruption detected |
| `Exists` | -6 | Resource already exists |
| `Conflict` | -7 | A conflicting write committed first; retry the transaction |
| `TooLarge` | -8 | A value does not fit the space that has to hold it |
| `MemoryLimit` | -9 | Memory limit exceeded |
| `InvalidDB` | -10 | Invalid database handle, or the database is closing |
| `Unknown` | -11 | Unknown error |
| `Locked` | -12 | Transient contention, nothing was written; retry. Also opening a directory another handle has open. A commit or prepare that returns it behind a backup has aborted its transaction, so the whole transaction is retried, while `commitPrepared` stays prepared |
| `Readonly` | -13 | Read-only database; not returned by any operation in TidesDB 10 |
| `TxnExpired` | -14 | The transaction outlived its timeout and was aborted |
| `NoSpace` | -15 | The device is out of space; retrying succeeds once space is freed |
| `TxnAborted` | -16 | The transaction was aborted with `requestAbort` |
| `TooOld` | -17 | The requested point in time can no longer be reconstructed |
| `RootExecution` | -18 | The process runs as root, which TidesDB refuses on POSIX systems |

## Thread Safety

`TidesDB` and `ColumnFamily` may be used from many threads at once. A `Transaction` and its iterators belong to one thread at a time, with `requestAbort` as the one call another thread may make. A `Snapshot` may be shared by threads beginning transactions at it.

```cpp
std::vector<std::thread> workers;
for (int t = 0; t < 4; ++t)
{
    workers.emplace_back(
        [&db, &cf, t]
        {
            for (int i = 0; i < 100; ++i)
            {
                auto txn = db.beginTransaction();
                txn.put(cf, "t" + std::to_string(t) + "_" + std::to_string(i), "v");
                txn.commit();
            }
        });
}
for (auto& w : workers)
{
    w.join();
}
```

## Testing

```bash
cmake -S . -B build -DCMAKE_PREFIX_PATH="$HOME/tidesdb-10.3.0" -DTIDESDB_CPP_BUILD_TESTS=ON
cmake --build build
cd build && ctest --output-on-failure

# with the address and undefined behaviour sanitizers
cmake -S . -B build-asan -DCMAKE_PREFIX_PATH="$HOME/tidesdb-10.3.0" -DTIDESDB_CPP_WITH_SANITIZER=ON
cmake --build build-asan
cd build-asan && ctest --output-on-failure
```

The tests write their databases under the system temp directory, so set `TMPDIR` to choose where they land.
