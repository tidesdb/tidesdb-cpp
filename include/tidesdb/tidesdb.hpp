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

#include <cstddef>
#include <cstdint>
#include <ctime>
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
 */
enum class CompressionAlgorithm
{
    None = TDB_COMPRESS_NONE,
#ifndef __sun
    Snappy = TDB_COMPRESS_SNAPPY,
#endif
    LZ4 = TDB_COMPRESS_LZ4,
    Zstd = TDB_COMPRESS_ZSTD,
    LZ4Fast = TDB_COMPRESS_LZ4_FAST
};

/**
 * @brief Sync modes for durability control
 */
enum class SyncMode
{
    None = TDB_SYNC_NONE,
    Full = TDB_SYNC_FULL,
    Interval = TDB_SYNC_INTERVAL
};

/**
 * @brief Log levels for database logging
 */
enum class LogLevel
{
    Debug = TDB_LOG_DEBUG,
    Info = TDB_LOG_INFO,
    Warn = TDB_LOG_WARN,
    Error = TDB_LOG_ERROR,
    Fatal = TDB_LOG_FATAL,
    None = TDB_LOG_NONE
};

/**
 * @brief Transaction isolation levels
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
    Busy = TDB_ERR_BUSY,
    Precondition = TDB_ERR_PRECONDITION
};

/**
 * @brief Exception class for TidesDB errors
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

    [[nodiscard]] static std::string errorMessage(int code)
    {
        switch (code)
        {
            case TDB_SUCCESS:
                return "success";
            case TDB_ERR_MEMORY:
                return "memory allocation failed";
            case TDB_ERR_INVALID_ARGS:
                return "invalid arguments";
            case TDB_ERR_NOT_FOUND:
                return "not found";
            case TDB_ERR_IO:
                return "I/O error";
            case TDB_ERR_CORRUPTION:
                return "data corruption";
            case TDB_ERR_EXISTS:
                return "already exists";
            case TDB_ERR_CONFLICT:
                return "transaction conflict";
            case TDB_ERR_TOO_LARGE:
                return "key or value too large";
            case TDB_ERR_MEMORY_LIMIT:
                return "memory limit exceeded";
            case TDB_ERR_INVALID_DB:
                return "invalid database handle";
            case TDB_ERR_LOCKED:
                return "database is locked";
            case TDB_ERR_READONLY:
                return "database is read-only";
            case TDB_ERR_BUSY:
                return "database is busy";
            case TDB_ERR_PRECONDITION:
                return "precondition failed";
            default:
                return "unknown error";
        }
    }

   private:
    ErrorCode code_;
};

/**
 * @brief Raise this process's open-file ceiling toward @p desired descriptors
 *
 * Lets a database keep more SSTables open. Must be called BEFORE opening the
 * database -- the engine sizes its open-SSTable cap to fit the ceiling at open
 * time. This is an explicit, opt-in operator action; TidesDB never raises the
 * limit itself. A failed or partial raise is non-fatal.
 *
 * @param desired Target descriptor count; <= 0 just reports the current ceiling
 * @return The open-file ceiling in effect after the attempt
 */
long raiseOpenFileLimit(long desired);

// Forward declarations
class TidesDB;
class Transaction;
class Iterator;

/**
 * @brief Configuration for a column family
 */
struct ColumnFamilyConfig
{
    std::size_t writeBufferSize = 64 * 1024 * 1024;
    std::size_t levelSizeRatio = 10;
    int minLevels = 5;
    int dividingLevelOffset = 2;
    std::size_t klogValueThreshold = 512;
    CompressionAlgorithm compressionAlgorithm = CompressionAlgorithm::LZ4;
    bool enableBloomFilter = true;
    double bloomFPR = 0.01;
    bool enableBlockIndexes = true;
    int indexSampleRatio = 1;
    int blockIndexPrefixLen = 16;
    SyncMode syncMode = SyncMode::Interval;
    std::uint64_t syncIntervalUs = 128000;
    int skipListMaxLevel = 12;
    float skipListProbability = 0.25f;
    IsolationLevel defaultIsolationLevel = IsolationLevel::ReadCommitted;
    std::uint64_t minDiskSpace = 100 * 1024 * 1024;
    int l1FileCountTrigger = 4;
    int l0QueueStallThreshold = 20;
    double tombstoneDensityTrigger = 0.0;  // Per-SSTable tombstone density above which
                                           // compaction priority escalates (0.0 = disabled)
    std::uint64_t tombstoneDensityMinEntries =
        1024;               // SSTables with fewer entries are ignored by the density trigger
    bool useBtree = false;  // Use B+tree format for klog (default: false = block-based)
    tidesdb_commit_hook_fn commitHookFn = nullptr;  // Optional commit hook callback (runtime-only)
    void* commitHookCtx = nullptr;  // Optional user context for commit hook (runtime-only)

    /**
     * @brief Get default column family configuration from TidesDB
     */
    static ColumnFamilyConfig defaultConfig();
};

/**
 * @brief Database configuration
 */
struct Config
{
    std::string dbPath;
    int numFlushThreads = 2;
    int numCompactionThreads = 2;
    LogLevel logLevel = LogLevel::Info;
    std::size_t blockCacheSize = 64 * 1024 * 1024;
    std::size_t maxOpenSSTables = 256;
    bool logToFile = false;
    std::size_t logTruncationAt = 24 * 1024 * 1024;
    std::size_t maxMemoryUsage = 0;  // Global memory limit in bytes (0 = auto)
    bool unifiedMemtable = false;    // Enable unified memtable mode (default: per-CF memtables)
    std::size_t unifiedMemtableWriteBufferSize =
        0;                                         // Unified memtable write buffer size (0 = auto)
    int unifiedMemtableSkipListMaxLevel = 0;       // Skip list max level (0 = default 12)
    float unifiedMemtableSkipListProbability = 0;  // Skip list probability (0 = default 0.25)
    SyncMode unifiedMemtableSyncMode = SyncMode::None;  // Sync mode for unified WAL
    std::uint64_t unifiedMemtableSyncIntervalUs = 0;    // Sync interval for unified WAL
    int maxConcurrentFlushes =
        0;  // Global cap on in-flight memtable flushes across all CFs (0 = library default)
    bool finishCompactionsOnClose =
        false;  // false = cancel in-flight compactions at their next checkpoint for a fast
                // shutdown (no data loss); true = let them run to completion before close returns
};

/**
 * @brief Statistics for a column family
 */
struct Stats
{
    int numLevels = 0;
    std::size_t memtableSize = 0;
    std::vector<std::size_t> levelSizes;
    std::vector<int> levelNumSSTables;
    std::optional<ColumnFamilyConfig> config;
    std::uint64_t totalKeys = 0;
    std::uint64_t totalDataSize = 0;
    double avgKeySize = 0.0;
    double avgValueSize = 0.0;
    std::vector<std::uint64_t> levelKeyCounts;
    double readAmp = 0.0;
    double hitRate = 0.0;
    bool useBtree = false;              // Whether column family uses B+tree format
    std::uint64_t btreeTotalNodes = 0;  // Total B+tree nodes across all SSTables
    std::uint32_t btreeMaxHeight = 0;   // Maximum tree height across all SSTables
    double btreeAvgHeight = 0.0;        // Average tree height across all SSTables
    std::uint64_t totalTombstones = 0;  // Sum of tombstone counts across all SSTables
    double tombstoneRatio = 0.0;        // total_tombstones / total_keys (0.0 if total_keys == 0)
    std::vector<std::uint64_t>
        levelTombstoneCounts;    // Per-level tombstone counts (parallels levelKeyCounts)
    double maxSstDensity = 0.0;  // Worst per-SSTable tombstone density observed (0.0 to 1.0)
    int maxSstDensityLevel = 0;  // 1-based level where maxSstDensity was observed (0 if none)
    // Write-amplification counters (lifetime since open, on-disk framed bytes). Divide the
    // write totals by userBytesWritten for this CF's write amplification. walBytesWritten is
    // zero in unified memtable mode (the shared WAL volume is reported db-wide in
    // DbStats::uwalBytesWritten). The *Count fields count output SSTables.
    std::uint64_t walBytesWritten = 0;         // Framed bytes appended to this CF's WAL
    std::uint64_t flushBytesWritten = 0;       // On-disk bytes this CF's flushes wrote to L0
    std::uint64_t compactionBytesWritten = 0;  // On-disk bytes this CF's compactions wrote
    std::uint64_t compactionBytesRead = 0;     // On-disk bytes this CF's compactions read as input
    std::uint64_t userBytesWritten = 0;        // Logical key+value bytes committed (WA denominator)
    std::uint64_t flushCount = 0;              // Flushed SSTables produced by this CF
    std::uint64_t compactionCount = 0;         // Compaction output SSTables produced by this CF
};

/**
 * @brief Database-level statistics
 */
struct DbStats
{
    int numColumnFamilies = 0;
    std::uint64_t totalMemory = 0;
    std::uint64_t availableMemory = 0;
    std::size_t resolvedMemoryLimit = 0;
    int memoryPressureLevel = 0;
    int flushPendingCount = 0;
    std::int64_t totalMemtableBytes = 0;
    int totalImmutableCount = 0;
    int totalSstableCount = 0;
    std::uint64_t totalDataSizeBytes = 0;
    int numOpenSstables = 0;
    std::uint64_t globalSeq = 0;
    std::int64_t txnMemoryBytes = 0;
    std::size_t compactionQueueSize = 0;
    std::size_t flushQueueSize = 0;
    bool unifiedMemtableEnabled = false;
    std::int64_t unifiedMemtableBytes = 0;
    int unifiedImmutableCount = 0;
    bool unifiedIsFlushing = false;
    std::uint32_t unifiedNextCfIndex = 0;
    std::uint64_t unifiedWalGeneration = 0;
    // Write-amplification counters (lifetime since open, on-disk framed bytes). uwalBytesWritten
    // is the shared unified WAL volume (zero when unified mode is off); the remaining fields are
    // summed across all column families. db-wide WA = (uwal + wal + flush + compaction) / user
    // bytes. The *Count fields count output SSTables, not logical runs.
    std::uint64_t uwalBytesWritten = 0;        // Framed bytes appended to the shared unified WAL
    std::uint64_t walBytesWritten = 0;         // Per-CF WAL bytes summed across all CFs
    std::uint64_t flushBytesWritten = 0;       // Flush output bytes summed across all CFs
    std::uint64_t compactionBytesWritten = 0;  // Compaction output bytes summed across all CFs
    std::uint64_t compactionBytesRead = 0;     // Compaction input bytes summed across all CFs
    std::uint64_t userBytesWritten = 0;        // Logical committed bytes summed across all CFs
    std::uint64_t flushCount = 0;              // Flushed SSTables summed across all CFs
    std::uint64_t compactionCount = 0;         // Compaction output SSTables summed across all CFs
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
 * @brief RAII wrapper for a column family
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
     * @brief Get statistics for this column family
     */
    [[nodiscard]] Stats getStats() const;

    /**
     * @brief Manually trigger compaction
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
     * @brief Manually trigger memtable flush
     */
    void flushMemtable();

    /**
     * @brief Force an immediate fsync of the active write-ahead log
     *
     * Useful for explicit durability control when using SyncMode::None or
     * SyncMode::Interval. Thread-safe.
     */
    void syncWal();

    /**
     * @brief Check if a flush operation is in progress
     * @return true if flushing, false otherwise
     */
    [[nodiscard]] bool isFlushing() const;

    /**
     * @brief Check if a compaction operation is in progress
     * @return true if compacting, false otherwise
     */
    [[nodiscard]] bool isCompacting() const;

    /**
     * @brief Set or replace the commit hook for this column family
     * @param fn Commit hook callback
     * @param ctx User-provided context passed to the callback
     */
    void setCommitHook(tidesdb_commit_hook_fn fn, void* ctx);

    /**
     * @brief Clear (disable) the commit hook for this column family
     */
    void clearCommitHook();

    /**
     * @brief Update runtime-safe configuration settings
     * @param config New configuration (only runtime-safe fields are applied)
     * @param persistToDisk If true, save changes to config.ini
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
    explicit ColumnFamily(tidesdb_column_family_t* cf) : cf_(cf)
    {
    }

    tidesdb_column_family_t* cf_ = nullptr;
};

/**
 * @brief RAII wrapper for an iterator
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
     * @brief Seek to the last key <= target
     */
    void seekForPrev(std::string_view key);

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

   private:
    friend class Transaction;
    explicit Iterator(tidesdb_iter_t* iter) : iter_(iter)
    {
    }

    tidesdb_iter_t* iter_ = nullptr;
};

/**
 * @brief RAII wrapper for a transaction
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
     * @param value Value bytes
     * @param ttl Unix timestamp for expiration, or -1 for no expiration
     */
    void put(ColumnFamily& cf, std::string_view key, std::string_view value, std::time_t ttl = -1);

    /**
     * @brief Put a key-value pair (byte vector overload)
     */
    void put(ColumnFamily& cf, const std::vector<std::uint8_t>& key,
             const std::vector<std::uint8_t>& value, std::time_t ttl = -1);

    /**
     * @brief Get a value by key
     * @return Value bytes, or empty vector if not found
     */
    [[nodiscard]] std::vector<std::uint8_t> get(ColumnFamily& cf, std::string_view key);

    /**
     * @brief Get a value by key (byte vector overload)
     */
    [[nodiscard]] std::vector<std::uint8_t> get(ColumnFamily& cf,
                                                const std::vector<std::uint8_t>& key);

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
     * Emits a single-delete tombstone. When a single-delete meets exactly one
     * prior put for the same key during compaction, both records are dropped.
     * Use only when the caller guarantees at most one put precedes the delete;
     * otherwise prefer del(). See tidesdb_txn_single_delete (TDB v9.1.0).
     */
    void singleDelete(ColumnFamily& cf, std::string_view key);

    /**
     * @brief Single-delete a key (byte vector overload)
     */
    void singleDelete(ColumnFamily& cf, const std::vector<std::uint8_t>& key);

    /**
     * @brief Commit the transaction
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
     * @brief Reset a committed or aborted transaction for reuse
     * @param isolation New isolation level for the reset transaction
     */
    void reset(IsolationLevel isolation);

   private:
    friend class TidesDB;
    explicit Transaction(tidesdb_txn_t* txn) : txn_(txn)
    {
    }

    tidesdb_txn_t* txn_ = nullptr;
};

/**
 * @brief Main TidesDB database class
 *
 * This class provides a C++17 RAII wrapper around the TidesDB C API.
 * It manages the database lifecycle and provides methods for all database operations.
 */
class TidesDB
{
   public:
    /**
     * @brief Open a TidesDB database
     * @param config Database configuration
     * @throws Exception on failure
     */
    explicit TidesDB(const Config& config);

    TidesDB(const TidesDB&) = delete;
    TidesDB& operator=(const TidesDB&) = delete;
    TidesDB(TidesDB&& other) noexcept;
    TidesDB& operator=(TidesDB&& other) noexcept;

    /**
     * @brief Close the database
     */
    ~TidesDB();

    /**
     * @brief Create a new column family
     * @param name Column family name
     * @param config Column family configuration
     */
    void createColumnFamily(const std::string& name, const ColumnFamilyConfig& config);

    /**
     * @brief Drop a column family by name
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
     * @brief Get database-level statistics
     * @return Aggregate statistics across the entire database instance
     */
    [[nodiscard]] DbStats getDbStats();

    /**
     * @brief Get block cache statistics
     * @return Cache statistics
     */
    [[nodiscard]] CacheStats getCacheStats();

    /**
     * @brief Rename a column family
     * @param oldName Current name of the column family
     * @param newName New name for the column family
     */
    void renameColumnFamily(const std::string& oldName, const std::string& newName);

    /**
     * @brief Clone a column family
     * @param srcName Source column family name
     * @param dstName Destination column family name
     */
    void cloneColumnFamily(const std::string& srcName, const std::string& dstName);

    /**
     * @brief Create a backup of the database
     * @param dir Backup directory (must be empty or non-existent)
     */
    void backup(const std::string& dir);

    /**
     * @brief Create a lightweight checkpoint of the database using hard links
     * @param dir Checkpoint directory (must be empty or non-existent)
     */
    void checkpoint(const std::string& dir);

    /**
     * @brief Get default database configuration
     * @return Default Config struct
     */
    static Config defaultConfig();

   private:
    tidesdb_t* db_ = nullptr;
};

}  // namespace tidesdb

#endif  // TIDESDB_CPP_HPP
