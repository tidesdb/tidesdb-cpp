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
 * @brief One operation in a committed batch, passed to a @ref CommitHook
 *
 * The views point into engine memory and are valid only during the callback.
 */
struct CommitOp
{
    std::string_view key;
    std::string_view value;  // Empty for a delete
    std::time_t ttl = -1;    // Absolute expiry as a Unix timestamp, -1 when it never expires
    bool isDelete = false;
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
