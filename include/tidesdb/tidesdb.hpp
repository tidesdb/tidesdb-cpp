/**
 * Copyright (C) TidesDB
 *
 * Original Author: Alex Gaetano Padula
 *
 * Licensed under the Mozilla Public License, v. 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.mozilla.org/en-US/MPL/2.0/
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#ifndef TIDESDB_CPP_HPP
#define TIDESDB_CPP_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

extern "C"
{
#include <tidesdb/db.h>
}

namespace tidesdb
{

/**
 * @brief Compression algorithms supported by TidesDB
 *
 * Every algorithm is always defined, but a backend is only usable when the linked
 * libtidesdb was built with it. Ask @ref compressionAvailable before choosing one.
 */
enum class CompressionAlgorithm
{
    None = TDB_COMPRESS_NONE,
    Snappy = TDB_COMPRESS_SNAPPY,
    LZ4 = TDB_COMPRESS_LZ4,
    Zstd = TDB_COMPRESS_ZSTD,
    LZ4Fast = TDB_COMPRESS_LZ4_FAST
};

/**
 * @brief Write-ahead log sync modes, ordered by what an acknowledged commit survives
 *
 * None does nothing at commit, so a crash of the process can lose commits. Interval
 * and Full hand the record to the operating system before returning, so only a
 * machine crash can take it, and Full also waits for the device. A clean close
 * loses nothing in any mode.
 */
enum class SyncMode
{
    None = TDB_SYNC_NONE,
    Full = TDB_SYNC_FULL,
    Interval = TDB_SYNC_INTERVAL
};

/**
 * @brief Log levels, used as the threshold a message must meet to be emitted
 */
enum class LogLevel
{
    None = TDB_LOG_NONE,
    Trace = TDB_LOG_TRACE,
    Info = TDB_LOG_INFO,
    Warn = TDB_LOG_WARN,
    Error = TDB_LOG_ERROR
};

/**
 * @brief Transaction isolation levels, weakest to strongest
 *
 * ReadUncommitted sees every version. ReadCommitted re-reads the newest committed
 * version on every operation. RepeatableRead freezes the snapshot at begin and
 * validates its reads and scanned ranges at commit. Snapshot freezes the snapshot
 * and claims each written key on a first committer wins basis. Serializable does
 * both checks.
 */
enum class IsolationLevel
{
    ReadUncommitted = TDB_ISOLATION_READ_UNCOMMITTED,
    ReadCommitted = TDB_ISOLATION_READ_COMMITTED,
    RepeatableRead = TDB_ISOLATION_REPEATABLE_READ,
    Snapshot = TDB_ISOLATION_SNAPSHOT,
    Serializable = TDB_ISOLATION_SERIALIZABLE
};

/**
 * @brief Transaction lifecycle state, for two-phase commit coordination
 */
enum class TxnState
{
    Active = TDB_TXN_STATE_ACTIVE,
    Prepared = TDB_TXN_STATE_PREPARED,
    Committed = TDB_TXN_STATE_COMMITTED,
    Aborted = TDB_TXN_STATE_ABORTED
};

/**
 * @brief Error codes from TidesDB operations
 */
enum class ErrorCode
{
    Success = TDB_SUCCESS,
    Memory = TDB_ERR_MEMORY,
    InvalidArgs = TDB_ERR_INVALID_ARGS,
    NotFound = TDB_ERR_NOT_FOUND,
    IO = TDB_ERR_IO,
    Corruption = TDB_ERR_CORRUPTION,
    Exists = TDB_ERR_EXISTS,
    Conflict = TDB_ERR_CONFLICT,
    TooLarge = TDB_ERR_TOO_LARGE,
    MemoryLimit = TDB_ERR_MEMORY_LIMIT,
    InvalidDB = TDB_ERR_INVALID_DB,
    Unknown = TDB_ERR_UNKNOWN,
    Locked = TDB_ERR_LOCKED,
    Readonly = TDB_ERR_READONLY,
    TxnExpired = TDB_ERR_TXN_EXPIRED,
    NoSpace = TDB_ERR_NO_SPACE,
    TxnAborted = TDB_ERR_TXN_ABORTED,
    TooOld = TDB_ERR_TOO_OLD,
    RootExecution = TDB_ERR_ROOT_EXECUTION
};

/**
 * @brief Exception class for TidesDB errors
 *
 * ErrorCode::Locked is transient contention and never data loss. Retry the call that
 * reported it. A commit or prepare that reports it has already ended its transaction,
 * so there the whole transaction is retried.
 */
class Exception : public std::runtime_error
{
   public:
    explicit Exception(ErrorCode code, const std::string& message)
        : std::runtime_error(message), code_(code)
    {
    }

    [[nodiscard]] ErrorCode code() const noexcept
    {
        return code_;
    }

    /**
     * @brief Whether the error reports a missing key or column family
     */
    [[nodiscard]] bool isNotFound() const noexcept
    {
        return code_ == ErrorCode::NotFound;
    }

    /**
     * @brief Whether the error is a first committer wins conflict
     */
    [[nodiscard]] bool isConflict() const noexcept
    {
        return code_ == ErrorCode::Conflict;
    }

    /**
     * @brief Whether the error is transient contention that is retried
     */
    [[nodiscard]] bool isLocked() const noexcept
    {
        return code_ == ErrorCode::Locked;
    }

    /**
     * @brief The library's description of a result code
     * @param code Any TDB_SUCCESS or TDB_ERR_* value
     * @return The description; an unrecognised code describes itself as unknown
     */
    [[nodiscard]] static std::string errorMessage(int code)
    {
        return tidesdb_strerror(code);
    }

   private:
    ErrorCode code_;
};

/**
 * @brief The library's description of an error code
 * @param code The error code
 * @return A static string that is never null and must not be freed
 */
[[nodiscard]] const char* strerror(ErrorCode code) noexcept;

/**
 * @brief Whether the linked libtidesdb can compress and decompress with an algorithm
 * @param algorithm The algorithm to query; CompressionAlgorithm::None is always available
 * @return true if the backend was built into the library
 */
[[nodiscard]] bool compressionAvailable(CompressionAlgorithm algorithm) noexcept;

/**
 * @brief Raise this process's open-file ceiling toward @p desired descriptors
 *
 * Lets a database keep more SSTables open. Call it BEFORE opening the database: the
 * engine lowers maxOpenSSTables at open to fit the ceiling it finds. This is an
 * explicit, opt-in operator action; TidesDB never raises the limit itself. A failed
 * or partial raise is non-fatal.
 *
 * @param desired Target descriptor count; <= 0 just reports the current ceiling
 * @return The open-file ceiling in effect after the attempt
 */
long raiseOpenFileLimit(long desired);

// Forward declarations
class TidesDB;
class Transaction;
class Iterator;

namespace detail
{
struct HookRegistry;
}  // namespace detail

/**
 * @brief Configuration for a column family
 *
 * Every field can be changed at runtime with @ref ColumnFamily::updateRuntimeConfig,
 * since keys are always ordered byte wise (memcmp) and SSTables stay mergeable. The
 * memtable, write-ahead log and their sync settings are database level and live in
 * @ref Config. The defaults below match tidesdb_default_column_family_config.
 */
struct ColumnFamilyConfig
{
    std::size_t levelSizeRatio = 10;  // Target size ratio between successive levels
    int minLevels = 1;                // Depth the tree will not shed below
    int dividingLevelOffset = 1;      // How far above the largest level the dividing level sits
    bool keepValuesInline = false;    // Keep every value in the klog, ignoring
                                      // Config::valueSeparationThreshold
    std::size_t btreeKlogBlockSize = 4096;  // Target btree klog node size (0 = btree default)
    std::vector<CompressionAlgorithm>
        encodingPipeline;  // Encodings applied in order to klog nodes and separated values,
                           // at most TDB_ENCODING_PIPELINE_MAX; empty stores data verbatim
    bool enableBloomFilter = true;
    double bloomFPR = 0.01;
    IsolationLevel defaultIsolationLevel =
        IsolationLevel::ReadCommitted;     // Used by TidesDB::beginTransaction(ColumnFamily&)
    int l1FileCountTrigger = 4;            // L1 SSTable count that triggers compaction
    double tombstoneDensityTrigger = 0.5;  // Per-SSTable tombstone density above which
                                           // compaction escalates (0.0 = disabled)
    std::uint64_t tombstoneDensityMinEntries =
        4096;  // SSTables with fewer entries are not judged by density (0 = no minimum)
    tidesdb_commit_hook_fn commitHookFn = nullptr;  // Optional commit hook callback (runtime-only)
    void* commitHookCtx = nullptr;  // Optional user context for commit hook (runtime-only)

    /**
     * @brief Compress with a single algorithm
     * @param algorithm The algorithm; CompressionAlgorithm::None clears the pipeline
     */
    void setCompression(CompressionAlgorithm algorithm);

    /**
     * @brief Get default column family configuration from TidesDB
     */
    static ColumnFamilyConfig defaultConfig();
};

/**
 * @brief Database configuration
 *
 * A field left at zero is resolved to the library default for the thread counts,
 * blockCacheSize, maxOpenSSTables, vlogSegmentSize, memtableWriteBufferSize and the
 * skip list settings. The defaults below match tidesdb_default_config.
 */
struct Config
{
    std::string dbPath;
    int numFlushThreads = 2;
    int numCompactionThreads = 2;
    LogLevel logLevel = LogLevel::Info;
    std::size_t blockCacheSize = 64 * 1024 * 1024;
    std::size_t maxOpenSSTables = 1024;  // Lowered at open to fit the open-file ceiling
    bool logToFile = false;              // Log to a file named LOG inside dbPath
    std::size_t logTruncationAt = 0;     // Truncate the log file past this size (0 = never)
    std::size_t memtableWriteBufferSize =
        64 * 1024 * 1024;  // Memory the shared memtable may occupy before it rotates
    int memtableSkipListMaxLevel = 12;
    float memtableSkipListProbability = 0.25f;
    SyncMode memtableSyncMode = SyncMode::None;      // Durability mode for the write-ahead log
    std::uint64_t memtableSyncIntervalUs = 1000000;  // fsync interval for SyncMode::Interval
    std::size_t valueSeparationThreshold =
        1024;  // Values at or above this size go to the shared value log
    std::size_t vlogSegmentSize = 256 * 1024 * 1024;  // Value log segment size
    int memtableL0QueueStallThreshold = 16;           // Immutable queue depth at which writes stall
                                                      // (0 = never stall)
    int memtableIdleFlushSeconds = 30;   // Rotate an idle memtable after this long (0 = never)
    std::int64_t txnTimeoutSeconds = 0;  // Expire transactions active this long (0 = never)
};

/**
 * @brief Statistics for a column family
 *
 * The per-level vectors hold numLevels entries, indexed by level - 1.
 */
struct CfStats
{
    int numLevels = 0;
    ColumnFamilyConfig config;
    std::vector<std::size_t> levelSizes;
    std::vector<int> levelNumSSTables;
    std::vector<std::uint64_t> levelKeyCounts;
    std::vector<std::uint64_t> levelTombstoneCounts;
    std::uint64_t totalKeys = 0;      // Distinct keys across every SSTable
    std::uint64_t totalDataSize = 0;  // Sum of this family's key logs on disk
    double avgKeySize = 0.0;
    double avgValueSize = 0.0;
    double readAmp = 0.0;               // SSTables a worst-case get may probe
    std::uint64_t btreeTotalNodes = 0;  // Total btree nodes across all SSTables
    std::uint32_t btreeMaxHeight = 0;   // Maximum tree height across all SSTables
    double btreeAvgHeight = 0.0;        // Average tree height across all SSTables
    std::uint64_t totalTombstones = 0;  // Sum of tombstone counts across all SSTables
    double tombstoneRatio = 0.0;        // totalTombstones / totalKeys (0.0 if totalKeys == 0)
    double maxSstDensity = 0.0;         // Worst per-SSTable tombstone density observed
    int maxSstDensityLevel = 0;  // 1-based level where maxSstDensity was observed (0 if none)
    std::uint64_t walBytesWritten = 0;         // This family's attributed share of the shared WAL
    std::uint64_t flushBytesWritten = 0;       // On-disk bytes this CF's flushes wrote to L1
    std::uint64_t compactionBytesWritten = 0;  // On-disk bytes this CF's compactions wrote
    std::uint64_t compactionBytesRead = 0;     // On-disk bytes this CF's compactions read as input
    std::uint64_t userBytesWritten = 0;        // Logical key+value bytes committed
    std::uint64_t compactionCount = 0;         // Compactions this CF has run
    std::uint64_t unflushedKeyCount = 0;       // Distinct keys still only in the memtables
    std::uint64_t filterResidentBytes = 0;     // Bloom filter routing memory outside the cache
};

/**
 * @brief Database-level statistics
 *
 * The memtable, value log and MVCC clock are shared by every column family, so their
 * figures live here rather than in @ref CfStats.
 */
struct DbStats
{
    int numColumnFamilies = 0;
    int immutableMemtableCount = 0;  // Immutable memtables awaiting flush
    int compactionPendingCount = 0;  // Compaction jobs queued for the worker pool
    int totalSstableCount = 0;
    std::uint64_t totalDataSizeBytes = 0;  // Key log bytes across every CF and level
    int numOpenSstables = 0;
    std::uint64_t globalSeq = 0;       // Current MVCC clock
    std::uint64_t minSnapshotSeq = 0;  // Oldest snapshot a live transaction holds
    int activeTxnCount = 0;            // Live transactions at read committed and above
    std::int64_t txnMemoryBytes = 0;
    std::uint64_t txnCommits = 0;    // Commits since open, phase two included
    std::uint64_t txnConflicts = 0;  // Commits and prepares refused with a conflict
    std::size_t memtableBytes = 0;   // Memory the active memtable occupies
    bool isFlushing = false;
    std::uint32_t nextCfIndex = 0;
    std::uint64_t walGeneration = 0;
    std::uint64_t flushCount = 0;
    std::uint64_t compactionCount = 0;
    std::uint64_t flushBytesWritten = 0;
    std::uint64_t compactionBytesWritten = 0;
    std::uint64_t compactionBytesRead = 0;
    std::uint64_t walBytesWritten = 0;  // Framed WAL bytes, measured at the append
    std::uint64_t userBytesWritten = 0;
    std::uint64_t vlogFileSize = 0;
    std::uint64_t vlogValueCount = 0;
    std::uint64_t vlogUsedBytes = 0;    // Uncompressed length of every indexed value
    std::uint64_t vlogStoredBytes = 0;  // On-disk length of the same values
    std::uint64_t vlogLiveBytes = 0;    // Value log bytes live SSTables still reference
    std::uint64_t vlogSegmentCount = 0;
    std::uint64_t vlogBytesWritten = 0;
    std::uint64_t vlogDeadBytes = 0;  // Space a reclaim could recover
    std::uint64_t vlogReclaimCalls = 0;
    std::uint64_t vlogReclaimPasses = 0;
    std::uint64_t vlogSegmentsRetired = 0;
    std::uint64_t vlogSegmentsDrainable = 0;
    std::uint64_t writesThrottled = 0;  // Commits L0 admission made dwell
    std::uint64_t writesBlocked = 0;    // Commits L0 admission made wait for the flush queue
    std::uint64_t writeStallUs = 0;
    std::uint64_t writeStallCeilingHits = 0;  // Commits admitted only when the wait expired
};

/**
 * @brief Block cache statistics
 */
struct CacheStats
{
    bool enabled = false;
    std::size_t totalEntries = 0;
    std::size_t totalBytes = 0;
    std::uint64_t hits = 0;
    std::uint64_t misses = 0;
    double hitRate = 0.0;
    std::size_t numPartitions = 0;
};

/**
 * @brief What one encoding chain achieved on the data it wrote
 */
struct EncodingStats
{
    std::vector<std::uint8_t> ids;   // Codec ids in the order applied; empty when verbatim
    std::uint64_t logicalBytes = 0;  // Size before encoding
    std::uint64_t storedBytes = 0;   // Size on disk
    std::uint64_t itemCount = 0;     // Values for the value log, SSTables for the key logs

    /**
     * @brief Realised compression ratio, logicalBytes over storedBytes
     * @return The ratio, or 0.0 when nothing was stored
     */
    [[nodiscard]] double ratio() const noexcept
    {
        return storedBytes == 0
                   ? 0.0
                   : static_cast<double>(logicalBytes) / static_cast<double>(storedBytes);
    }
};

/**
 * @brief Places a writer's own thread can be made to wait inside a write
 */
enum class StallReason
{
    WalAppend = TDB_STALL_WAL_APPEND,
    RotateLock = TDB_STALL_ROTATE_LOCK,
    RotateWork = TDB_STALL_ROTATE_WORK,
    Admission = TDB_STALL_ADMISSION,
    ManifestCommit = TDB_STALL_MANIFEST_COMMIT
};

/**
 * @brief How much waiting one stall reason accounted for since the database opened
 */
struct StallStat
{
    std::uint64_t count = 0;    // How many times a thread waited here
    std::uint64_t totalUs = 0;  // Summed wait
    std::uint64_t maxUs = 0;    // Longest single wait
};

/**
 * @brief Every stall reason, indexed by @ref StallReason
 */
struct StallStats
{
    std::array<StallStat, TDB_STALL_COUNT> reasons{};

    [[nodiscard]] const StallStat& operator[](StallReason reason) const
    {
        return reasons.at(static_cast<std::size_t>(reason));
    }
};

/**
 * @brief Kinds of file the engine writes, so device time can be attributed
 */
enum class IoClass
{
    SSTable = TDB_IO_SSTABLE,
    Wal = TDB_IO_WAL,
    Vlog = TDB_IO_VLOG
};

/**
 * @brief What one class of file asked of the device
 */
struct IoStat
{
    std::uint64_t ops = 0;      // Writes issued
    std::uint64_t bytes = 0;    // Bytes written
    std::uint64_t totalUs = 0;  // Summed time inside those writes
    std::uint64_t maxUs = 0;    // Slowest single write
};

/**
 * @brief Every I/O class, indexed by @ref IoClass
 */
struct IoStats
{
    std::array<IoStat, TDB_IO_COUNT> classes{};

    [[nodiscard]] const IoStat& operator[](IoClass cls) const
    {
        return classes.at(static_cast<std::size_t>(cls));
    }
};

/**
 * @brief What a query planner needs to know about a key range
 */
struct RangeStats
{
    std::uint64_t sstablesOverlapping = 0;  // Sorted runs a scan of the range would merge
    std::uint64_t estimatedKeys = 0;        // Live keys in the range
    bool keysExact = false;                 // estimatedKeys was counted rather than estimated
};

/**
 * @brief A stable short name for a stall reason
 */
[[nodiscard]] const char* stallReasonName(StallReason reason) noexcept;

/**
 * @brief A stable short name for an I/O class
 */
[[nodiscard]] const char* ioClassName(IoClass cls) noexcept;

/**
 * @brief One operation in a committed batch, passed to a @ref CommitHook
 *
 * The views point into engine memory and are valid only during the callback.
 */
struct CommitOp
{
    std::string_view key;       // The key, or the inclusive lower bound of a range delete
    std::string_view value;     // Empty for a delete
    std::string_view rangeEnd;  // Exclusive upper bound of a range or prefix delete, else empty
    std::time_t ttl = -1;       // Absolute expiry as a Unix timestamp, -1 when it never expires
    bool isDelete = false;      // A point, range or prefix delete
};

/**
 * @brief A commit hook, called with a column family's whole batch after each commit
 *
 * Return 0 on success. A non-zero return, or an exception, is logged by the engine as
 * a warning and does not undo the commit.
 */
using CommitHook = std::function<int(const std::vector<CommitOp>& ops, std::uint64_t commitSeq)>;

/**
 * @brief Handle to a column family
 *
 * The handle is borrowed from its @ref TidesDB and must not outlive it. Dropping or
 * renaming the column family invalidates handles taken before the call.
 */
class ColumnFamily
{
   public:
    ColumnFamily(const ColumnFamily&) = delete;
    ColumnFamily& operator=(const ColumnFamily&) = delete;
    ColumnFamily(ColumnFamily&& other) noexcept;
    ColumnFamily& operator=(ColumnFamily&& other) noexcept;
    ~ColumnFamily() = default;

    /**
     * @brief The name this handle was looked up by
     */
    [[nodiscard]] const std::string& name() const noexcept
    {
        return name_;
    }

    /**
     * @brief Get statistics for this column family
     */
    [[nodiscard]] CfStats getStats() const;

    /**
     * @brief Estimate the number of distinct keys in this column family
     */
    [[nodiscard]] std::uint64_t estimateCardinality() const;

    /**
     * @brief Describe the key range [keyA, keyB) for a query planner
     *
     * Reports how many sorted runs a scan would merge and how many live keys the range
     * holds, counted exactly for a narrow range and estimated from metadata otherwise.
     * The count includes data not yet flushed.
     *
     * @param keyA Range start, inclusive
     * @param keyB Range end, exclusive
     */
    [[nodiscard]] RangeStats rangeStats(std::string_view keyA, std::string_view keyB) const;

    /**
     * @brief rangeStats overload taking byte vector bounds
     */
    [[nodiscard]] RangeStats rangeStats(const std::vector<std::uint8_t>& keyA,
                                        const std::vector<std::uint8_t>& keyB) const;

    /**
     * @brief Synchronously run one forced compaction pass
     *
     * Throws ErrorCode::Locked at once if a compaction already holds the family; the
     * work asked for is then usually already under way.
     */
    void compact();

    /**
     * @brief Synchronously compact only SSTables overlapping [startKey, endKey)
     *
     * Blocks the calling thread until the merge commits or fails. Pass an empty
     * optional (std::nullopt) for either endpoint to leave that side unbounded.
     * Both endpoints unbounded is rejected with ErrorCode::InvalidArgs - use
     * compact() for a full column-family compaction.
     *
     * @param startKey Start of range (inclusive); std::nullopt = unbounded
     * @param endKey   End of range (exclusive); std::nullopt = unbounded
     */
    void compactRange(const std::optional<std::vector<std::uint8_t>>& startKey,
                      const std::optional<std::vector<std::uint8_t>>& endKey);

    /**
     * @brief compactRange overload taking string_view bounds
     *
     * Pass empty optional for an unbounded endpoint. Empty (but present)
     * string_views are forwarded as zero-length keys, matching the C API.
     */
    void compactRange(const std::optional<std::string_view>& startKey,
                      const std::optional<std::string_view>& endKey);

    /**
     * @brief Check if a compaction operation is in progress
     * @return true if compacting, false otherwise
     */
    [[nodiscard]] bool isCompacting() const;

    /**
     * @brief Set or replace the commit hook for this column family with a C callback
     *
     * The hook fires synchronously on the committing thread after every commit that
     * touches this family, with the family's whole batch, once the commit is logged,
     * applied and visible. Commits on different threads may call it concurrently.
     *
     * @param fn Commit hook callback
     * @param ctx User-provided context passed to the callback
     */
    void setCommitHook(tidesdb_commit_hook_fn fn, void* ctx);

    /**
     * @brief Set or replace the commit hook for this column family
     *
     * Behaves as the C callback overload. The hook belongs to the column family, not to
     * this handle, and the database keeps the callable alive until it closes. An empty
     * function clears the hook.
     *
     * @param hook The callable
     */
    void setCommitHook(CommitHook hook);

    /**
     * @brief Clear (disable) the commit hook for this column family
     */
    void clearCommitHook();

    /**
     * @brief Apply a new configuration at runtime
     *
     * Every field may change. The name is preserved, and the commit hook fields are
     * ignored; use @ref setCommitHook for those.
     *
     * @param config New configuration
     * @param persistToDisk If true, persist the configuration in the manifest; otherwise
     *        it lasts until the database is reopened
     */
    void updateRuntimeConfig(const ColumnFamilyConfig& config, bool persistToDisk = true);

    /**
     * @brief Get the underlying C handle (for internal use)
     */
    [[nodiscard]] tidesdb_column_family_t* handle() const noexcept
    {
        return cf_;
    }

   private:
    friend class TidesDB;
    ColumnFamily(tidesdb_t* db, tidesdb_column_family_t* cf, detail::HookRegistry* hooks,
                 std::string name)
        : db_(db), cf_(cf), hooks_(hooks), name_(std::move(name))
    {
    }

    tidesdb_t* db_ = nullptr;
    tidesdb_column_family_t* cf_ = nullptr;
    detail::HookRegistry* hooks_ = nullptr;
    std::string name_;
};

/**
 * @brief RAII wrapper for an iterator
 *
 * Positioning calls leave the iterator invalid, rather than throwing, when there is no
 * entry there; check valid(). Any call can throw ErrorCode::Locked, which means the
 * position did not move and the step is retried. At RepeatableRead and Serializable an
 * iterator records the interval it covered into its transaction's read set when it is
 * destroyed, so destroy it before committing. An iterator may outlive its transaction,
 * after which it reports invalid.
 */
class Iterator
{
   public:
    Iterator(const Iterator&) = delete;
    Iterator& operator=(const Iterator&) = delete;
    Iterator(Iterator&& other) noexcept;
    Iterator& operator=(Iterator&& other) noexcept;
    ~Iterator();

    /**
     * @brief Seek to the first key
     */
    void seekToFirst();

    /**
     * @brief Seek to the last key
     */
    void seekToLast();

    /**
     * @brief Seek to the first key >= target
     */
    void seek(std::string_view key);

    /**
     * @brief Seek to the first key >= target (byte vector overload)
     */
    void seek(const std::vector<std::uint8_t>& key);

    /**
     * @brief Seek to the last key <= target
     */
    void seekForPrev(std::string_view key);

    /**
     * @brief Seek to the last key <= target (byte vector overload)
     */
    void seekForPrev(const std::vector<std::uint8_t>& key);

    /**
     * @brief Check if iterator is positioned at a valid entry
     */
    [[nodiscard]] bool valid() const;

    /**
     * @brief Move to the next entry
     */
    void next();

    /**
     * @brief Move to the previous entry
     */
    void prev();

    /**
     * @brief Get the current key
     */
    [[nodiscard]] std::vector<std::uint8_t> key() const;

    /**
     * @brief Get the current value
     */
    [[nodiscard]] std::vector<std::uint8_t> value() const;

    /**
     * @brief Get the current key and value in a single call
     * @return Pair of key and value byte vectors
     */
    [[nodiscard]] std::pair<std::vector<std::uint8_t>, std::vector<std::uint8_t>> keyValue() const;

    /**
     * @brief Get the current entry's expiry without another lookup
     * @return Absolute expiry as a Unix timestamp, or std::nullopt if it never expires
     */
    [[nodiscard]] std::optional<std::time_t> ttl() const;

   private:
    friend class Transaction;
    explicit Iterator(tidesdb_iter_t* iter) : iter_(iter)
    {
    }

    tidesdb_iter_t* iter_ = nullptr;
};

/**
 * @brief RAII wrapper for a snapshot, a named point in time that can be read again
 *
 * While it lives the snapshot holds the reclamation floor at its sequence, which keeps
 * the versions it resolves to from being compacted away. Every transaction begun at it
 * must be destroyed first. Release it as soon as the point in time is no longer wanted.
 */
class Snapshot
{
   public:
    Snapshot(const Snapshot&) = delete;
    Snapshot& operator=(const Snapshot&) = delete;
    Snapshot(Snapshot&& other) noexcept;
    Snapshot& operator=(Snapshot&& other) noexcept;
    ~Snapshot();

    /**
     * @brief The sequence the snapshot reads at
     */
    [[nodiscard]] std::uint64_t seq() const noexcept;

    /**
     * @brief Get the underlying C handle (for internal use)
     */
    [[nodiscard]] tidesdb_snapshot_t* handle() const noexcept
    {
        return snapshot_;
    }

   private:
    friend class TidesDB;
    explicit Snapshot(tidesdb_snapshot_t* snapshot) : snapshot_(snapshot)
    {
    }

    tidesdb_snapshot_t* snapshot_ = nullptr;
};

/**
 * @brief Result of @ref Transaction::getLatest
 */
struct LatestValue
{
    std::optional<std::vector<std::uint8_t>> value;  // std::nullopt when the key is absent
    std::uint64_t seq = 0;  // Sequence to pass to Transaction::setWriteBase
};

/**
 * @brief RAII wrapper for a transaction
 *
 * A transaction is used from one thread at a time; requestAbort() is the only call that
 * may come from another thread. Destroying an unresolved transaction rolls it back.
 */
class Transaction
{
   public:
    Transaction(const Transaction&) = delete;
    Transaction& operator=(const Transaction&) = delete;
    Transaction(Transaction&& other) noexcept;
    Transaction& operator=(Transaction&& other) noexcept;
    ~Transaction();

    /**
     * @brief Put a key-value pair
     * @param cf Column family
     * @param key Key bytes
     * @param value Value bytes; may be empty, which stores the key present with no value
     * @param ttl Lifetime in seconds from now; zero or negative never expires
     */
    void put(ColumnFamily& cf, std::string_view key, std::string_view value, std::time_t ttl = 0);

    /**
     * @brief Put a key-value pair (byte vector overload)
     */
    void put(ColumnFamily& cf, const std::vector<std::uint8_t>& key,
             const std::vector<std::uint8_t>& value, std::time_t ttl = 0);

    /**
     * @brief Get a value by key at the transaction snapshot, recording the read
     * @return Value bytes
     * @throws Exception with ErrorCode::NotFound if the key is absent
     */
    [[nodiscard]] std::vector<std::uint8_t> get(ColumnFamily& cf, std::string_view key);

    /**
     * @brief Get a value by key (byte vector overload)
     */
    [[nodiscard]] std::vector<std::uint8_t> get(ColumnFamily& cf,
                                                const std::vector<std::uint8_t>& key);

    /**
     * @brief Get a value without recording the read for conflict detection
     *
     * For existence probes, such as a primary key uniqueness check, that should not
     * make the commit conflict on the key.
     *
     * @throws Exception with ErrorCode::NotFound if the key is absent
     */
    [[nodiscard]] std::vector<std::uint8_t> getNotrack(ColumnFamily& cf, std::string_view key);

    /**
     * @brief Get a value without recording the read (byte vector overload)
     */
    [[nodiscard]] std::vector<std::uint8_t> getNotrack(ColumnFamily& cf,
                                                       const std::vector<std::uint8_t>& key);

    /**
     * @brief Read the newest committed version of a key instead of the snapshot's
     *
     * For a caller that holds its own lock on the key. The transaction's own write is
     * returned as in get(). Below IsolationLevel::Snapshot this is get() with a sequence
     * of 0. An absent key is reported with an empty value rather than thrown, and the
     * sequence is returned for it too. For a key this transaction already wrote, the
     * sequence is the one that write is already checked from.
     *
     * @return The value, if any, and the sequence to pass to setWriteBase()
     */
    [[nodiscard]] LatestValue getLatest(ColumnFamily& cf, std::string_view key);

    /**
     * @brief Read the newest committed version of a key (byte vector overload)
     */
    [[nodiscard]] LatestValue getLatest(ColumnFamily& cf, const std::vector<std::uint8_t>& key);

    /**
     * @brief Check a write of @p key at commit against versions committed after @p base
     *
     * After writing a key from a getLatest() read, the commit validates the write
     * against versions committed after base instead of after the snapshot. Also valid
     * for a key every writer commits together with such a key, such as a row's index
     * entries. The lowest base for a key is kept, it is capped at the first getLatest()
     * of the key, and a rollback to a savepoint drops the bases noted after it. Below
     * IsolationLevel::Snapshot this does nothing.
     *
     * @param base The sequence getLatest() returned
     * @throws Exception with ErrorCode::InvalidArgs for a base above what has committed;
     *         ErrorCode::Memory aborts the transaction
     */
    void setWriteBase(ColumnFamily& cf, std::string_view key, std::uint64_t base);

    /**
     * @brief setWriteBase overload taking a byte vector key
     */
    void setWriteBase(ColumnFamily& cf, const std::vector<std::uint8_t>& key, std::uint64_t base);

    /**
     * @brief Read a visible key's expiry, including pending writes
     * @return Absolute expiry as a Unix timestamp, or std::nullopt if it never expires
     * @throws Exception with ErrorCode::NotFound for a missing, deleted or expired key
     */
    [[nodiscard]] std::optional<std::time_t> getTtl(ColumnFamily& cf, std::string_view key);

    /**
     * @brief Read a visible key's expiry (byte vector overload)
     */
    [[nodiscard]] std::optional<std::time_t> getTtl(ColumnFamily& cf,
                                                    const std::vector<std::uint8_t>& key);

    /**
     * @brief Whether a key exists at the snapshot, without recording the read
     */
    [[nodiscard]] bool contains(ColumnFamily& cf, std::string_view key);

    /**
     * @brief Whether a key exists (byte vector overload)
     */
    [[nodiscard]] bool contains(ColumnFamily& cf, const std::vector<std::uint8_t>& key);

    /**
     * @brief Delete a key
     */
    void del(ColumnFamily& cf, std::string_view key);

    /**
     * @brief Delete a key (byte vector overload)
     */
    void del(ColumnFamily& cf, const std::vector<std::uint8_t>& key);

    /**
     * @brief Single-delete a key
     *
     * Emits a single-delete tombstone, a promise that it supersedes at most one put,
     * so the two can be reaped together at compaction. Use only when the caller
     * guarantees at most one put precedes the delete; otherwise prefer del().
     */
    void singleDelete(ColumnFamily& cf, std::string_view key);

    /**
     * @brief Single-delete a key (byte vector overload)
     */
    void singleDelete(ColumnFamily& cf, const std::vector<std::uint8_t>& key);

    /**
     * @brief Delete every key in [lo, hi) with one entry
     *
     * Deletes keys written before it as well as after it; a write to a key in the range
     * survives when it is newer, buffered later in the same transaction or committed at
     * a later sequence. The covered keys stay on disk until compaction rewrites the
     * range. At IsolationLevel::Snapshot and above the commit conflicts when a key in
     * the range was written after the snapshot. Each bound is at most
     * TDB_MAX_RANGE_BOUND_SIZE bytes.
     *
     * @param lo Inclusive lower bound, must not be empty
     * @param hi Exclusive upper bound, or std::nullopt to run to the end of the family
     */
    void deleteRange(ColumnFamily& cf, std::string_view lo,
                     const std::optional<std::string_view>& hi = std::nullopt);

    /**
     * @brief deleteRange overload taking byte vector bounds
     */
    void deleteRange(ColumnFamily& cf, const std::vector<std::uint8_t>& lo,
                     const std::optional<std::vector<std::uint8_t>>& hi = std::nullopt);

    /**
     * @brief Delete every key that begins with @p prefix with one entry
     *
     * The one-bound form of deleteRange(), with the same semantics. The prefix must not
     * be empty and is at most TDB_MAX_RANGE_BOUND_SIZE bytes.
     */
    void deletePrefix(ColumnFamily& cf, std::string_view prefix);

    /**
     * @brief Delete every key under a prefix (byte vector overload)
     */
    void deletePrefix(ColumnFamily& cf, const std::vector<std::uint8_t>& prefix);

    /**
     * @brief Commit the transaction
     *
     * Throws ErrorCode::Conflict when another transaction committed a conflicting write
     * first. ErrorCode::Locked means a backup held commits past its wait bound; the
     * transaction has then already aborted, as on a conflict, so retry the whole
     * transaction.
     */
    void commit();

    /**
     * @brief Rollback the transaction
     */
    void rollback();

    /**
     * @brief Create a savepoint
     */
    void savepoint(const std::string& name);

    /**
     * @brief Rollback to a savepoint
     */
    void rollbackToSavepoint(const std::string& name);

    /**
     * @brief Release a savepoint without rolling back
     */
    void releaseSavepoint(const std::string& name);

    /**
     * @brief Create a new iterator for a column family
     */
    [[nodiscard]] Iterator newIterator(ColumnFamily& cf);

    /**
     * @brief Create an iterator over the part of a column family a scan will read
     *
     * Leaves out the SSTables whose key range cannot meet [lower, upper], so a narrow
     * scan costs what the band costs. The range is a promise, not a fence: results are
     * defined only inside it, and seeking or stepping past either end may report a key
     * that exists as absent.
     *
     * @param lower Range start, inclusive
     * @param upper Range end; an exclusive end may be passed unchanged
     */
    [[nodiscard]] Iterator newRangeIterator(ColumnFamily& cf, std::string_view lower,
                                            std::string_view upper);

    /**
     * @brief newRangeIterator overload taking byte vector bounds
     */
    [[nodiscard]] Iterator newRangeIterator(ColumnFamily& cf,
                                            const std::vector<std::uint8_t>& lower,
                                            const std::vector<std::uint8_t>& upper);

    /**
     * @brief Reset a transaction for reuse, discarding its buffered state
     *
     * Iterators still open under it are detached.
     *
     * @param isolation New isolation level for the reset transaction
     */
    void reset(IsolationLevel isolation);

    /**
     * @brief Bound how long this transaction may stay active
     *
     * Overrides Config::txnTimeoutSeconds for this transaction. The deadline is measured
     * from this call, so calling it again extends it. The next operation after the
     * deadline aborts the transaction and throws ErrorCode::TxnExpired.
     *
     * @param seconds Seconds from now, or <= 0 to clear any timeout
     */
    void setTimeout(std::int64_t seconds);

    /**
     * @brief Ask the thread running this transaction to abort it
     *
     * The only call that may be made from another thread. It stores a flag; the next
     * operation on the transaction aborts it and throws ErrorCode::TxnAborted. A
     * prepared transaction is not affected.
     */
    void requestAbort() const noexcept;

    /**
     * @brief The sequence ceiling this transaction's reads filter at
     *
     * UINT64_MAX for ReadUncommitted, the current sequence for ReadCommitted, and the
     * sequence frozen at begin for RepeatableRead and stronger.
     */
    [[nodiscard]] std::uint64_t readSnapshot() const noexcept;

    /**
     * @brief The transaction's lifecycle state
     */
    [[nodiscard]] TxnState state() const;

    /**
     * @brief Two-phase commit phase one
     *
     * Runs the same conflict checks as commit() and durably logs the batch under
     * @p xid, leaving the writes invisible until commitPrepared() or
     * rollbackPrepared(). ErrorCode::Locked here, like on commit(), has already aborted
     * the transaction.
     *
     * @param xid Transaction id to record, must not be empty
     */
    void prepare(std::string_view xid);

    /**
     * @brief Two-phase commit phase one (byte vector overload)
     */
    void prepare(const std::vector<std::uint8_t>& xid);

    /**
     * @brief Two-phase commit phase two, committing a prepared transaction
     *
     * A transient failure, ErrorCode::Locked included, leaves the transaction prepared
     * so the coordinator can retry this call.
     */
    void commitPrepared();

    /**
     * @brief Two-phase commit phase two, rolling back a prepared transaction
     */
    void rollbackPrepared();

    /**
     * @brief Get the underlying C handle (for internal use)
     */
    [[nodiscard]] tidesdb_txn_t* handle() const noexcept
    {
        return txn_;
    }

   private:
    friend class TidesDB;
    explicit Transaction(tidesdb_txn_t* txn) : txn_(txn)
    {
    }

    tidesdb_txn_t* txn_ = nullptr;
};

/**
 * @brief A transaction that was prepared before the last shutdown and never resolved
 */
struct PreparedTransaction
{
    std::vector<std::uint8_t> xid;  // The id the coordinator prepared it under
    Transaction txn;                // In the prepared state; resolve it once
};

/**
 * @brief Main TidesDB database class
 *
 * This class provides a C++17 RAII wrapper around the TidesDB C API.
 * It manages the database lifecycle and provides methods for all database operations.
 * TidesDB refuses to open as root and throws ErrorCode::RootExecution.
 */
class TidesDB
{
   public:
    /**
     * @brief Open a TidesDB database
     * @param config Database configuration
     * @throws Exception on failure; ErrorCode::Locked when another handle holds the
     *         directory
     */
    explicit TidesDB(const Config& config);

    TidesDB(const TidesDB&) = delete;
    TidesDB& operator=(const TidesDB&) = delete;
    TidesDB(TidesDB&& other) noexcept;
    TidesDB& operator=(TidesDB&& other) noexcept;

    /**
     * @brief Close the database
     *
     * Every transaction, iterator and snapshot taken from it must be destroyed first.
     */
    ~TidesDB();

    /**
     * @brief Create a new column family
     * @param name Column family name
     * @param config Column family configuration
     */
    void createColumnFamily(const std::string& name, const ColumnFamilyConfig& config);

    /**
     * @brief Drop a column family by name, deleting its data
     * @param name Column family name
     */
    void dropColumnFamily(const std::string& name);

    /**
     * @brief Get a column family by name
     * @param name Column family name
     * @return Column family handle
     */
    [[nodiscard]] ColumnFamily getColumnFamily(const std::string& name);

    /**
     * @brief List all column families
     * @return Vector of column family names
     */
    [[nodiscard]] std::vector<std::string> listColumnFamilies();

    /**
     * @brief Begin a new transaction with default isolation level
     * @return Transaction handle
     */
    [[nodiscard]] Transaction beginTransaction();

    /**
     * @brief Begin a new transaction with specified isolation level
     * @param isolation Isolation level
     * @return Transaction handle
     */
    [[nodiscard]] Transaction beginTransaction(IsolationLevel isolation);

    /**
     * @brief Begin a transaction at a column family's default isolation level
     * @param cf Column family whose ColumnFamilyConfig::defaultIsolationLevel to use
     */
    [[nodiscard]] Transaction beginTransaction(ColumnFamily& cf);

    /**
     * @brief Begin a transaction whose reads resolve as of a snapshot
     * @param snapshot The snapshot, which must outlive the transaction
     */
    [[nodiscard]] Transaction beginTransactionAtSnapshot(const Snapshot& snapshot);

    /**
     * @brief Begin a transaction reading as of an explicit sequence
     *
     * Refuses rather than approximates: once a collection has run past @p seq the call
     * throws ErrorCode::TooOld. A sequence stays readable while a snapshot or an open
     * transaction holds the floor under it.
     *
     * @param seq The sequence to read at
     */
    [[nodiscard]] Transaction beginTransactionAtSeq(std::uint64_t seq);

    /**
     * @brief Take a snapshot of the database as it stands now
     */
    [[nodiscard]] Snapshot createSnapshot();

    /**
     * @brief The oldest sequence beginTransactionAtSeq() still accepts
     *
     * It only rises while the database is open.
     */
    [[nodiscard]] std::uint64_t oldestReadableSeq() const noexcept;

    /**
     * @brief List transactions prepared before the last shutdown and never resolved
     *
     * Resolve each with Transaction::commitPrepared() or Transaction::rollbackPrepared().
     * The set is fixed when the database opens, so calling this again before reopening
     * lists the same transactions, including ones already resolved. Resolve each once.
     */
    [[nodiscard]] std::vector<PreparedTransaction> recoverPrepared();

    /**
     * @brief Rename a column family
     *
     * The whole shared memtable is flushed first. Throws ErrorCode::Locked if the family
     * stayed under compaction for the whole quiesce window.
     *
     * @param oldName Current name of the column family
     * @param newName New name for the column family
     */
    void renameColumnFamily(const std::string& oldName, const std::string& newName);

    /**
     * @brief Clone a column family into a point-in-time copy
     * @param srcName Source column family name
     * @param dstName Destination column family name
     */
    void cloneColumnFamily(const std::string& srcName, const std::string& dstName);

    /**
     * @brief Rotate the shared memtable and flush it to SSTables
     *
     * Waits a bounded time for the immutable queue to drain and throws ErrorCode::Locked
     * if it has not. The memtable is shared, so this flushes every column family.
     */
    void flushMemtable();

    /**
     * @brief Check if the memtable is flushing or rotating
     */
    [[nodiscard]] bool isFlushing() const;

    /**
     * @brief Force an fsync of the write-ahead log
     *
     * Useful for explicit durability control under SyncMode::None or
     * SyncMode::Interval.
     */
    void syncWal();

    /**
     * @brief Write a directly openable copy of the committed database state
     * @param dir Backup directory (must be empty or non-existent)
     */
    void backup(const std::string& dir);

    /**
     * @brief Establish a durability barrier in the live database
     *
     * Flushes the memtable to L1, then forces the value log, write-ahead log and
     * manifest to disk regardless of the configured sync mode.
     */
    void checkpoint();

    /**
     * @brief Get database-level statistics
     */
    [[nodiscard]] DbStats getDbStats();

    /**
     * @brief Get block cache statistics
     */
    [[nodiscard]] CacheStats getCacheStats();

    /**
     * @brief Where writers have been made to wait since the database opened
     */
    [[nodiscard]] StallStats getStallStats();

    /**
     * @brief What each class of file asked of the device since the database opened
     */
    [[nodiscard]] IoStats getIoStats();

    /**
     * @brief What each encoding chain achieved on the key logs, one entry per chain
     */
    [[nodiscard]] std::vector<EncodingStats> getKlogEncodingStats();

    /**
     * @brief What each encoding chain achieved on the separated values
     */
    [[nodiscard]] std::vector<EncodingStats> getVlogEncodingStats();

    /**
     * @brief Get default database configuration
     * @return Default Config struct
     */
    static Config defaultConfig();

    /**
     * @brief Get the underlying C handle (for internal use)
     */
    [[nodiscard]] tidesdb_t* handle() const noexcept
    {
        return db_;
    }

   private:
    tidesdb_t* db_ = nullptr;
    std::unique_ptr<detail::HookRegistry> hooks_;
};

}  // namespace tidesdb

#endif  // TIDESDB_CPP_HPP
