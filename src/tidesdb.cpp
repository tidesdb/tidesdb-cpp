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
#include "tidesdb/tidesdb.hpp"

#include <algorithm>
#include <mutex>
#include <utility>

namespace tidesdb
{

namespace detail
{

// Commit hooks installed through std::function are owned here so the engine's context
// pointer stays valid; they are released only after the database closes.
struct HookRegistry
{
    std::mutex mutex;
    std::vector<std::unique_ptr<CommitHook>> hooks;
};

}  // namespace detail

namespace
{

void checkResult(int result, const std::string& context)
{
    if (result != TDB_SUCCESS)
    {
        throw Exception(static_cast<ErrorCode>(result),
                        context + ": " + Exception::errorMessage(result) +
                            " (code: " + std::to_string(result) + ")");
    }
}

const uint8_t* bytes(std::string_view data)
{
    return reinterpret_cast<const uint8_t*>(data.data());
}

// Copy a buffer the library allocated into a vector and free it.
std::vector<std::uint8_t> takeBuffer(uint8_t* data, size_t size)
{
    std::vector<std::uint8_t> out;
    if (data != nullptr)
    {
        out.assign(data, data + size);
        tidesdb_free(data);
    }
    return out;
}

std::optional<std::time_t> ttlFromC(std::time_t ttl)
{
    if (ttl < 0)
    {
        return std::nullopt;
    }
    return ttl;
}

tidesdb_column_family_config_t toCConfig(const ColumnFamilyConfig& config)
{
    tidesdb_column_family_config_t cConfig = tidesdb_default_column_family_config();
    cConfig.level_size_ratio = config.levelSizeRatio;
    cConfig.min_levels = config.minLevels;
    cConfig.dividing_level_offset = config.dividingLevelOffset;
    cConfig.keep_values_inline = config.keepValuesInline ? 1 : 0;
    cConfig.btree_klog_block_size = config.btreeKlogBlockSize;

    std::size_t count = 0;
    for (CompressionAlgorithm algorithm : config.encodingPipeline)
    {
        if (algorithm == CompressionAlgorithm::None)
        {
            continue;
        }
        if (count == TDB_ENCODING_PIPELINE_MAX)
        {
            throw Exception(ErrorCode::InvalidArgs, "encoding pipeline has more than " +
                                                        std::to_string(TDB_ENCODING_PIPELINE_MAX) +
                                                        " stages");
        }
        cConfig.encoding_pipeline[count++] = static_cast<uint8_t>(algorithm);
    }
    cConfig.encoding_count = static_cast<uint8_t>(count);

    cConfig.enable_bloom_filter = config.enableBloomFilter ? 1 : 0;
    cConfig.bloom_fpr = config.bloomFPR;
    cConfig.default_isolation_level =
        static_cast<tidesdb_isolation_level_t>(config.defaultIsolationLevel);
    cConfig.l1_file_count_trigger = config.l1FileCountTrigger;
    cConfig.tombstone_density_trigger = config.tombstoneDensityTrigger;
    cConfig.tombstone_density_min_entries = config.tombstoneDensityMinEntries;
    cConfig.commit_hook_fn = config.commitHookFn;
    cConfig.commit_hook_ctx = config.commitHookCtx;
    return cConfig;
}

ColumnFamilyConfig fromCConfig(const tidesdb_column_family_config_t& cConfig)
{
    ColumnFamilyConfig config;
    config.levelSizeRatio = cConfig.level_size_ratio;
    config.minLevels = cConfig.min_levels;
    config.dividingLevelOffset = cConfig.dividing_level_offset;
    config.keepValuesInline = cConfig.keep_values_inline != 0;
    config.btreeKlogBlockSize = cConfig.btree_klog_block_size;
    const std::size_t count =
        std::min<std::size_t>(cConfig.encoding_count, TDB_ENCODING_PIPELINE_MAX);
    for (std::size_t i = 0; i < count; ++i)
    {
        config.encodingPipeline.push_back(
            static_cast<CompressionAlgorithm>(cConfig.encoding_pipeline[i]));
    }
    config.enableBloomFilter = cConfig.enable_bloom_filter != 0;
    config.bloomFPR = cConfig.bloom_fpr;
    config.defaultIsolationLevel = static_cast<IsolationLevel>(cConfig.default_isolation_level);
    config.l1FileCountTrigger = cConfig.l1_file_count_trigger;
    config.tombstoneDensityTrigger = cConfig.tombstone_density_trigger;
    config.tombstoneDensityMinEntries = cConfig.tombstone_density_min_entries;
    config.commitHookFn = cConfig.commit_hook_fn;
    config.commitHookCtx = cConfig.commit_hook_ctx;
    return config;
}

int commitHookTrampoline(const tidesdb_commit_op_t* ops, int numOps, uint64_t commitSeq, void* ctx)
{
    auto* hook = static_cast<CommitHook*>(ctx);
    try
    {
        std::vector<CommitOp> batch;
        batch.reserve(numOps > 0 ? static_cast<std::size_t>(numOps) : 0);
        for (int i = 0; i < numOps; ++i)
        {
            CommitOp op;
            op.key = std::string_view(reinterpret_cast<const char*>(ops[i].key), ops[i].key_size);
            if (ops[i].value != nullptr)
            {
                op.value = std::string_view(reinterpret_cast<const char*>(ops[i].value),
                                            ops[i].value_size);
            }
            op.ttl = ops[i].ttl;
            op.isDelete = ops[i].is_delete != 0;
            batch.push_back(op);
        }
        return (*hook)(batch, commitSeq);
    }
    catch (...)
    {
        return -1;
    }
}

}  // anonymous namespace

const char* strerror(ErrorCode code) noexcept
{
    return tidesdb_strerror(static_cast<int>(code));
}

bool compressionAvailable(CompressionAlgorithm algorithm) noexcept
{
    return tidesdb_compression_available(static_cast<tidesdb_compression_algorithm_t>(algorithm)) !=
           0;
}

long raiseOpenFileLimit(long desired)
{
    return tidesdb_raise_open_file_limit(desired);
}

void ColumnFamilyConfig::setCompression(CompressionAlgorithm algorithm)
{
    encodingPipeline.clear();
    if (algorithm != CompressionAlgorithm::None)
    {
        encodingPipeline.push_back(algorithm);
    }
}

ColumnFamilyConfig ColumnFamilyConfig::defaultConfig()
{
    return fromCConfig(tidesdb_default_column_family_config());
}

ColumnFamily::ColumnFamily(ColumnFamily&& other) noexcept
    : db_(other.db_), cf_(other.cf_), hooks_(other.hooks_), name_(std::move(other.name_))
{
    other.db_ = nullptr;
    other.cf_ = nullptr;
    other.hooks_ = nullptr;
}

ColumnFamily& ColumnFamily::operator=(ColumnFamily&& other) noexcept
{
    if (this != &other)
    {
        db_ = other.db_;
        cf_ = other.cf_;
        hooks_ = other.hooks_;
        name_ = std::move(other.name_);
        other.db_ = nullptr;
        other.cf_ = nullptr;
        other.hooks_ = nullptr;
    }
    return *this;
}

void ColumnFamily::compact()
{
    int result = tidesdb_compact(db_, cf_);
    checkResult(result, "failed to compact column family");
}

void ColumnFamily::compactRange(const std::optional<std::vector<std::uint8_t>>& startKey,
                                const std::optional<std::vector<std::uint8_t>>& endKey)
{
    const uint8_t* startPtr = nullptr;
    size_t startSize = 0;
    if (startKey.has_value())
    {
        startSize = startKey->size();
        startPtr = startSize > 0 ? startKey->data() : nullptr;
    }

    const uint8_t* endPtr = nullptr;
    size_t endSize = 0;
    if (endKey.has_value())
    {
        endSize = endKey->size();
        endPtr = endSize > 0 ? endKey->data() : nullptr;
    }

    int result = tidesdb_compact_range(db_, cf_, startPtr, startSize, endPtr, endSize);
    checkResult(result, "failed to compact range");
}

void ColumnFamily::compactRange(const std::optional<std::string_view>& startKey,
                                const std::optional<std::string_view>& endKey)
{
    const uint8_t* startPtr = nullptr;
    size_t startSize = 0;
    if (startKey.has_value())
    {
        startSize = startKey->size();
        startPtr = startSize > 0 ? bytes(*startKey) : nullptr;
    }

    const uint8_t* endPtr = nullptr;
    size_t endSize = 0;
    if (endKey.has_value())
    {
        endSize = endKey->size();
        endPtr = endSize > 0 ? bytes(*endKey) : nullptr;
    }

    int result = tidesdb_compact_range(db_, cf_, startPtr, startSize, endPtr, endSize);
    checkResult(result, "failed to compact range");
}

bool ColumnFamily::isCompacting() const
{
    return tidesdb_is_compacting(cf_) != 0;
}

void ColumnFamily::setCommitHook(tidesdb_commit_hook_fn fn, void* ctx)
{
    int result = tidesdb_cf_set_commit_hook(db_, cf_, fn, ctx);
    checkResult(result, "failed to set commit hook");
}

void ColumnFamily::setCommitHook(CommitHook hook)
{
    if (!hook)
    {
        clearCommitHook();
        return;
    }
    if (hooks_ == nullptr)
    {
        throw Exception(ErrorCode::InvalidArgs, "failed to set commit hook: invalid handle");
    }

    auto owned = std::make_unique<CommitHook>(std::move(hook));
    // hold the lock across the swap so a hook the engine can still call is never released
    std::lock_guard<std::mutex> lock(hooks_->mutex);
    int result = tidesdb_cf_set_commit_hook(db_, cf_, commitHookTrampoline, owned.get());
    checkResult(result, "failed to set commit hook");
    hooks_->hooks.push_back(std::move(owned));
}

void ColumnFamily::clearCommitHook()
{
    int result = tidesdb_cf_set_commit_hook(db_, cf_, nullptr, nullptr);
    checkResult(result, "failed to clear commit hook");
}

void ColumnFamily::updateRuntimeConfig(const ColumnFamilyConfig& config, bool persistToDisk)
{
    tidesdb_column_family_config_t cConfig = toCConfig(config);
    int result = tidesdb_cf_update_runtime_config(db_, cf_, &cConfig, persistToDisk ? 1 : 0);
    checkResult(result, "failed to update runtime config");
}

Iterator::Iterator(Iterator&& other) noexcept : iter_(other.iter_)
{
    other.iter_ = nullptr;
}

Iterator& Iterator::operator=(Iterator&& other) noexcept
{
    if (this != &other)
    {
        if (iter_ != nullptr)
        {
            tidesdb_iter_free(iter_);
        }
        iter_ = other.iter_;
        other.iter_ = nullptr;
    }
    return *this;
}

Iterator::~Iterator()
{
    if (iter_ != nullptr)
    {
        tidesdb_iter_free(iter_);
        iter_ = nullptr;
    }
}

namespace
{

// A positioning call that finds no entry leaves the iterator invalid rather than failing.
void checkPosition(int result, const std::string& context)
{
    if (result != TDB_ERR_NOT_FOUND)
    {
        checkResult(result, context);
    }
}

}  // anonymous namespace

void Iterator::seekToFirst()
{
    checkPosition(tidesdb_iter_seek_to_first(iter_), "failed to seek to first");
}

void Iterator::seekToLast()
{
    checkPosition(tidesdb_iter_seek_to_last(iter_), "failed to seek to last");
}

void Iterator::seek(std::string_view key)
{
    checkPosition(tidesdb_iter_seek(iter_, bytes(key), key.size()), "failed to seek");
}

void Iterator::seek(const std::vector<std::uint8_t>& key)
{
    checkPosition(tidesdb_iter_seek(iter_, key.data(), key.size()), "failed to seek");
}

void Iterator::seekForPrev(std::string_view key)
{
    checkPosition(tidesdb_iter_seek_for_prev(iter_, bytes(key), key.size()),
                  "failed to seek for prev");
}

void Iterator::seekForPrev(const std::vector<std::uint8_t>& key)
{
    checkPosition(tidesdb_iter_seek_for_prev(iter_, key.data(), key.size()),
                  "failed to seek for prev");
}

bool Iterator::valid() const
{
    return tidesdb_iter_valid(iter_) != 0;
}

void Iterator::next()
{
    checkPosition(tidesdb_iter_next(iter_), "failed to move to next");
}

void Iterator::prev()
{
    checkPosition(tidesdb_iter_prev(iter_), "failed to move to prev");
}

std::vector<std::uint8_t> Iterator::key() const
{
    uint8_t* keyData = nullptr;
    size_t keySize = 0;

    int result = tidesdb_iter_key(iter_, &keyData, &keySize);
    checkResult(result, "failed to get key");
    return takeBuffer(keyData, keySize);
}

std::vector<std::uint8_t> Iterator::value() const
{
    uint8_t* valueData = nullptr;
    size_t valueSize = 0;

    int result = tidesdb_iter_value(iter_, &valueData, &valueSize);
    checkResult(result, "failed to get value");
    return takeBuffer(valueData, valueSize);
}

std::pair<std::vector<std::uint8_t>, std::vector<std::uint8_t>> Iterator::keyValue() const
{
    uint8_t* keyData = nullptr;
    size_t keySize = 0;
    uint8_t* valueData = nullptr;
    size_t valueSize = 0;

    int result = tidesdb_iter_key_value(iter_, &keyData, &keySize, &valueData, &valueSize);
    checkResult(result, "failed to get key-value");

    auto key = takeBuffer(keyData, keySize);
    auto value = takeBuffer(valueData, valueSize);
    return {std::move(key), std::move(value)};
}

std::optional<std::time_t> Iterator::ttl() const
{
    std::time_t ttl = -1;
    int result = tidesdb_iter_ttl(iter_, &ttl);
    checkResult(result, "failed to get ttl");
    return ttlFromC(ttl);
}

Snapshot::Snapshot(Snapshot&& other) noexcept : snapshot_(other.snapshot_)
{
    other.snapshot_ = nullptr;
}

Snapshot& Snapshot::operator=(Snapshot&& other) noexcept
{
    if (this != &other)
    {
        tidesdb_snapshot_release(snapshot_);
        snapshot_ = other.snapshot_;
        other.snapshot_ = nullptr;
    }
    return *this;
}

Snapshot::~Snapshot()
{
    tidesdb_snapshot_release(snapshot_);
    snapshot_ = nullptr;
}

std::uint64_t Snapshot::seq() const noexcept
{
    return tidesdb_snapshot_seq(snapshot_);
}

Transaction::Transaction(Transaction&& other) noexcept : txn_(other.txn_)
{
    other.txn_ = nullptr;
}

Transaction& Transaction::operator=(Transaction&& other) noexcept
{
    if (this != &other)
    {
        if (txn_ != nullptr)
        {
            tidesdb_txn_free(txn_);
        }
        txn_ = other.txn_;
        other.txn_ = nullptr;
    }
    return *this;
}

Transaction::~Transaction()
{
    if (txn_ != nullptr)
    {
        tidesdb_txn_free(txn_);
        txn_ = nullptr;
    }
}

namespace
{

std::string_view view(const std::vector<std::uint8_t>& data)
{
    return std::string_view(reinterpret_cast<const char*>(data.data()), data.size());
}

}  // anonymous namespace

void Transaction::put(ColumnFamily& cf, std::string_view key, std::string_view value,
                      std::time_t ttl)
{
    int result =
        tidesdb_txn_put(txn_, cf.handle(), bytes(key), key.size(), bytes(value), value.size(), ttl);
    checkResult(result, "failed to put key-value pair");
}

void Transaction::put(ColumnFamily& cf, const std::vector<std::uint8_t>& key,
                      const std::vector<std::uint8_t>& value, std::time_t ttl)
{
    put(cf, view(key), view(value), ttl);
}

std::vector<std::uint8_t> Transaction::get(ColumnFamily& cf, std::string_view key)
{
    uint8_t* valueData = nullptr;
    size_t valueSize = 0;

    int result = tidesdb_txn_get(txn_, cf.handle(), bytes(key), key.size(), &valueData, &valueSize);
    checkResult(result, "failed to get value");
    return takeBuffer(valueData, valueSize);
}

std::vector<std::uint8_t> Transaction::get(ColumnFamily& cf, const std::vector<std::uint8_t>& key)
{
    return get(cf, view(key));
}

std::vector<std::uint8_t> Transaction::getNotrack(ColumnFamily& cf, std::string_view key)
{
    uint8_t* valueData = nullptr;
    size_t valueSize = 0;

    int result =
        tidesdb_txn_get_notrack(txn_, cf.handle(), bytes(key), key.size(), &valueData, &valueSize);
    checkResult(result, "failed to get value without tracking");
    return takeBuffer(valueData, valueSize);
}

std::vector<std::uint8_t> Transaction::getNotrack(ColumnFamily& cf,
                                                  const std::vector<std::uint8_t>& key)
{
    return getNotrack(cf, view(key));
}

LatestValue Transaction::getLatest(ColumnFamily& cf, std::string_view key)
{
    uint8_t* valueData = nullptr;
    size_t valueSize = 0;
    std::uint64_t seq = 0;

    int result = tidesdb_txn_get_latest(txn_, cf.handle(), bytes(key), key.size(), &valueData,
                                        &valueSize, &seq);
    LatestValue latest;
    latest.seq = seq;
    if (result == TDB_ERR_NOT_FOUND)
    {
        return latest;
    }
    checkResult(result, "failed to get latest value");
    latest.value = takeBuffer(valueData, valueSize);
    return latest;
}

LatestValue Transaction::getLatest(ColumnFamily& cf, const std::vector<std::uint8_t>& key)
{
    return getLatest(cf, view(key));
}

void Transaction::setWriteBase(ColumnFamily& cf, std::string_view key, std::uint64_t base)
{
    int result = tidesdb_txn_set_write_base(txn_, cf.handle(), bytes(key), key.size(), base);
    checkResult(result, "failed to set write base");
}

void Transaction::setWriteBase(ColumnFamily& cf, const std::vector<std::uint8_t>& key,
                               std::uint64_t base)
{
    setWriteBase(cf, view(key), base);
}

std::optional<std::time_t> Transaction::getTtl(ColumnFamily& cf, std::string_view key)
{
    std::time_t ttl = -1;
    int result = tidesdb_txn_get_ttl(txn_, cf.handle(), bytes(key), key.size(), &ttl);
    checkResult(result, "failed to get ttl");
    return ttlFromC(ttl);
}

std::optional<std::time_t> Transaction::getTtl(ColumnFamily& cf,
                                               const std::vector<std::uint8_t>& key)
{
    return getTtl(cf, view(key));
}

bool Transaction::contains(ColumnFamily& cf, std::string_view key)
{
    int result = tidesdb_txn_contains(txn_, cf.handle(), bytes(key), key.size());
    if (result == TDB_ERR_NOT_FOUND)
    {
        return false;
    }
    checkResult(result, "failed to check key");
    return true;
}

bool Transaction::contains(ColumnFamily& cf, const std::vector<std::uint8_t>& key)
{
    return contains(cf, view(key));
}

void Transaction::del(ColumnFamily& cf, std::string_view key)
{
    int result = tidesdb_txn_delete(txn_, cf.handle(), bytes(key), key.size());
    checkResult(result, "failed to delete key");
}

void Transaction::del(ColumnFamily& cf, const std::vector<std::uint8_t>& key)
{
    del(cf, view(key));
}

void Transaction::singleDelete(ColumnFamily& cf, std::string_view key)
{
    int result = tidesdb_txn_single_delete(txn_, cf.handle(), bytes(key), key.size());
    checkResult(result, "failed to single-delete key");
}

void Transaction::singleDelete(ColumnFamily& cf, const std::vector<std::uint8_t>& key)
{
    singleDelete(cf, view(key));
}

void Transaction::deleteRange(ColumnFamily& cf, std::string_view lo,
                              const std::optional<std::string_view>& hi)
{
    const uint8_t* hiPtr = hi.has_value() ? bytes(*hi) : nullptr;
    const size_t hiSize = hi.has_value() ? hi->size() : 0;
    int result = tidesdb_txn_delete_range(txn_, cf.handle(), bytes(lo), lo.size(), hiPtr, hiSize);
    checkResult(result, "failed to delete range");
}

void Transaction::deleteRange(ColumnFamily& cf, const std::vector<std::uint8_t>& lo,
                              const std::optional<std::vector<std::uint8_t>>& hi)
{
    std::optional<std::string_view> hiView;
    if (hi.has_value())
    {
        hiView = view(*hi);
    }
    deleteRange(cf, view(lo), hiView);
}

void Transaction::deletePrefix(ColumnFamily& cf, std::string_view prefix)
{
    int result = tidesdb_txn_delete_prefix(txn_, cf.handle(), bytes(prefix), prefix.size());
    checkResult(result, "failed to delete prefix");
}

void Transaction::deletePrefix(ColumnFamily& cf, const std::vector<std::uint8_t>& prefix)
{
    deletePrefix(cf, view(prefix));
}

void Transaction::commit()
{
    int result = tidesdb_txn_commit(txn_);
    checkResult(result, "failed to commit transaction");
}

void Transaction::rollback()
{
    int result = tidesdb_txn_rollback(txn_);
    checkResult(result, "failed to rollback transaction");
}

void Transaction::savepoint(const std::string& name)
{
    int result = tidesdb_txn_savepoint(txn_, name.c_str());
    checkResult(result, "failed to create savepoint");
}

void Transaction::rollbackToSavepoint(const std::string& name)
{
    int result = tidesdb_txn_rollback_to_savepoint(txn_, name.c_str());
    checkResult(result, "failed to rollback to savepoint");
}

void Transaction::releaseSavepoint(const std::string& name)
{
    int result = tidesdb_txn_release_savepoint(txn_, name.c_str());
    checkResult(result, "failed to release savepoint");
}

Iterator Transaction::newIterator(ColumnFamily& cf)
{
    tidesdb_iter_t* iter = nullptr;
    int result = tidesdb_iter_new(txn_, cf.handle(), &iter);
    checkResult(result, "failed to create iterator");
    return Iterator(iter);
}

Iterator Transaction::newRangeIterator(ColumnFamily& cf, std::string_view lower,
                                       std::string_view upper)
{
    tidesdb_iter_t* iter = nullptr;
    int result = tidesdb_iter_new_range(txn_, cf.handle(), bytes(lower), lower.size(), bytes(upper),
                                        upper.size(), &iter);
    checkResult(result, "failed to create range iterator");
    return Iterator(iter);
}

Iterator Transaction::newRangeIterator(ColumnFamily& cf, const std::vector<std::uint8_t>& lower,
                                       const std::vector<std::uint8_t>& upper)
{
    return newRangeIterator(cf, view(lower), view(upper));
}

void Transaction::reset(IsolationLevel isolation)
{
    int result = tidesdb_txn_reset(txn_, static_cast<tidesdb_isolation_level_t>(isolation));
    checkResult(result, "failed to reset transaction");
}

void Transaction::setTimeout(std::int64_t seconds)
{
    int result = tidesdb_txn_set_timeout(txn_, seconds);
    checkResult(result, "failed to set transaction timeout");
}

void Transaction::requestAbort() const noexcept
{
    tidesdb_txn_request_abort(txn_);
}

std::uint64_t Transaction::readSnapshot() const noexcept
{
    return tidesdb_txn_read_snapshot(txn_);
}

TxnState Transaction::state() const
{
    tidesdb_txn_state_t cState = TDB_TXN_STATE_ACTIVE;
    int result = tidesdb_txn_state(txn_, &cState);
    checkResult(result, "failed to get transaction state");
    return static_cast<TxnState>(cState);
}

void Transaction::prepare(std::string_view xid)
{
    int result = tidesdb_txn_prepare(txn_, bytes(xid), xid.size());
    checkResult(result, "failed to prepare transaction");
}

void Transaction::prepare(const std::vector<std::uint8_t>& xid)
{
    prepare(view(xid));
}

void Transaction::commitPrepared()
{
    int result = tidesdb_txn_commit_prepared(txn_);
    checkResult(result, "failed to commit prepared transaction");
}

void Transaction::rollbackPrepared()
{
    int result = tidesdb_txn_rollback_prepared(txn_);
    checkResult(result, "failed to rollback prepared transaction");
}

TidesDB::TidesDB(const Config& config) : hooks_(std::make_unique<detail::HookRegistry>())
{
    tidesdb_config_t cConfig = tidesdb_default_config();
    cConfig.db_path = const_cast<char*>(config.dbPath.c_str());
    cConfig.num_flush_threads = config.numFlushThreads;
    cConfig.num_compaction_threads = config.numCompactionThreads;
    cConfig.log_level = static_cast<tidesdb_log_level_t>(config.logLevel);
    cConfig.block_cache_size = config.blockCacheSize;
    cConfig.max_open_sstables = config.maxOpenSSTables;
    cConfig.log_to_file = config.logToFile ? 1 : 0;
    cConfig.log_truncation_at = config.logTruncationAt;
    cConfig.memtable_write_buffer_size = config.memtableWriteBufferSize;
    cConfig.memtable_skip_list_max_level = config.memtableSkipListMaxLevel;
    cConfig.memtable_skip_list_probability = config.memtableSkipListProbability;
    cConfig.memtable_sync_mode = static_cast<int>(config.memtableSyncMode);
    cConfig.memtable_sync_interval_us = config.memtableSyncIntervalUs;
    cConfig.value_separation_threshold = config.valueSeparationThreshold;
    cConfig.vlog_segment_size = config.vlogSegmentSize;
    cConfig.memtable_l0_queue_stall_threshold = config.memtableL0QueueStallThreshold;
    cConfig.memtable_idle_flush_seconds = config.memtableIdleFlushSeconds;
    cConfig.txn_timeout_seconds = config.txnTimeoutSeconds;

    int result = tidesdb_open(&cConfig, &db_);
    checkResult(result, "failed to open database");
}

TidesDB::TidesDB(TidesDB&& other) noexcept : db_(other.db_), hooks_(std::move(other.hooks_))
{
    other.db_ = nullptr;
}

TidesDB& TidesDB::operator=(TidesDB&& other) noexcept
{
    if (this != &other)
    {
        if (db_ != nullptr)
        {
            tidesdb_close(db_);
        }
        db_ = other.db_;
        hooks_ = std::move(other.hooks_);
        other.db_ = nullptr;
    }
    return *this;
}

TidesDB::~TidesDB()
{
    // close before the hook registry is released, so no commit can reach a freed hook
    if (db_ != nullptr)
    {
        tidesdb_close(db_);
        db_ = nullptr;
    }
}

void TidesDB::createColumnFamily(const std::string& name, const ColumnFamilyConfig& config)
{
    tidesdb_column_family_config_t cConfig = toCConfig(config);
    int result = tidesdb_create_column_family(db_, name.c_str(), &cConfig);
    checkResult(result, "failed to create column family");
}

void TidesDB::dropColumnFamily(const std::string& name)
{
    int result = tidesdb_drop_column_family(db_, name.c_str());
    checkResult(result, "failed to drop column family");
}

ColumnFamily TidesDB::getColumnFamily(const std::string& name)
{
    tidesdb_column_family_t* cf = tidesdb_get_column_family(db_, name.c_str());
    if (cf == nullptr)
    {
        throw Exception(ErrorCode::NotFound, "column family not found: " + name);
    }
    return ColumnFamily(db_, cf, hooks_.get(), name);
}

std::vector<std::string> TidesDB::listColumnFamilies()
{
    char** names = nullptr;
    int count = 0;

    int result = tidesdb_list_column_families(db_, &names, &count);
    checkResult(result, "failed to list column families");

    std::vector<std::string> cfNames;
    cfNames.reserve(count);

    for (int i = 0; i < count; ++i)
    {
        cfNames.emplace_back(names[i]);
        tidesdb_free(names[i]);
    }
    tidesdb_free(names);

    return cfNames;
}

Transaction TidesDB::beginTransaction()
{
    tidesdb_txn_t* txn = nullptr;
    int result = tidesdb_txn_begin(db_, &txn);
    checkResult(result, "failed to begin transaction");
    return Transaction(txn);
}

Transaction TidesDB::beginTransaction(IsolationLevel isolation)
{
    tidesdb_txn_t* txn = nullptr;
    int result = tidesdb_txn_begin_with_isolation(
        db_, static_cast<tidesdb_isolation_level_t>(isolation), &txn);
    checkResult(result, "failed to begin transaction with isolation");
    return Transaction(txn);
}

Transaction TidesDB::beginTransaction(ColumnFamily& cf)
{
    tidesdb_txn_t* txn = nullptr;
    int result = tidesdb_txn_begin_cf(db_, cf.handle(), &txn);
    checkResult(result, "failed to begin transaction for column family");
    return Transaction(txn);
}

Transaction TidesDB::beginTransactionAtSnapshot(const Snapshot& snapshot)
{
    tidesdb_txn_t* txn = nullptr;
    int result = tidesdb_txn_begin_at_snapshot(db_, snapshot.handle(), &txn);
    checkResult(result, "failed to begin transaction at snapshot");
    return Transaction(txn);
}

Transaction TidesDB::beginTransactionAtSeq(std::uint64_t seq)
{
    tidesdb_txn_t* txn = nullptr;
    int result = tidesdb_txn_begin_at_seq(db_, seq, &txn);
    checkResult(result, "failed to begin transaction at sequence");
    return Transaction(txn);
}

Snapshot TidesDB::createSnapshot()
{
    tidesdb_snapshot_t* snapshot = nullptr;
    int result = tidesdb_snapshot_create(db_, &snapshot);
    checkResult(result, "failed to create snapshot");
    return Snapshot(snapshot);
}

std::uint64_t TidesDB::oldestReadableSeq() const noexcept
{
    return tidesdb_oldest_readable_seq(db_);
}

std::vector<PreparedTransaction> TidesDB::recoverPrepared()
{
    int count = 0;
    int result = tidesdb_recover_prepared(db_, nullptr, 0, &count);
    checkResult(result, "failed to count prepared transactions");

    std::vector<PreparedTransaction> prepared;
    if (count <= 0)
    {
        return prepared;
    }

    // the set is fixed when the database opens, so the count cannot change between calls
    std::vector<tidesdb_prepared_txn_t> cPrepared(static_cast<std::size_t>(count));
    int filled = 0;
    result = tidesdb_recover_prepared(db_, cPrepared.data(), count, &filled);
    checkResult(result, "failed to recover prepared transactions");

    filled = std::clamp(filled, 0, count);
    prepared.reserve(static_cast<std::size_t>(filled));
    for (int i = 0; i < filled; ++i)
    {
        const tidesdb_prepared_txn_t& entry = cPrepared[static_cast<std::size_t>(i)];
        if (entry.txn == nullptr)
        {
            continue;
        }
        // the xid is borrowed from the database, so copy it out
        std::vector<std::uint8_t> xid;
        if (entry.xid != nullptr)
        {
            xid.assign(entry.xid, entry.xid + entry.xid_size);
        }
        prepared.push_back(PreparedTransaction{std::move(xid), Transaction(entry.txn)});
    }
    return prepared;
}

void TidesDB::renameColumnFamily(const std::string& oldName, const std::string& newName)
{
    int result = tidesdb_rename_column_family(db_, oldName.c_str(), newName.c_str());
    checkResult(result, "failed to rename column family");
}

void TidesDB::cloneColumnFamily(const std::string& srcName, const std::string& dstName)
{
    int result = tidesdb_clone_column_family(db_, srcName.c_str(), dstName.c_str());
    checkResult(result, "failed to clone column family");
}

void TidesDB::flushMemtable()
{
    int result = tidesdb_flush_memtable(db_);
    checkResult(result, "failed to flush memtable");
}

bool TidesDB::isFlushing() const
{
    return tidesdb_is_flushing(db_) != 0;
}

void TidesDB::syncWal()
{
    int result = tidesdb_sync_wal(db_);
    checkResult(result, "failed to sync WAL");
}

void TidesDB::backup(const std::string& dir)
{
    int result = tidesdb_backup(db_, dir.c_str());
    checkResult(result, "failed to create backup");
}

void TidesDB::checkpoint()
{
    int result = tidesdb_checkpoint(db_);
    checkResult(result, "failed to create checkpoint");
}

Config TidesDB::defaultConfig()
{
    tidesdb_config_t cConfig = tidesdb_default_config();

    Config config;
    config.dbPath = cConfig.db_path ? cConfig.db_path : "";
    config.numFlushThreads = cConfig.num_flush_threads;
    config.numCompactionThreads = cConfig.num_compaction_threads;
    config.logLevel = static_cast<LogLevel>(cConfig.log_level);
    config.blockCacheSize = cConfig.block_cache_size;
    config.maxOpenSSTables = cConfig.max_open_sstables;
    config.logToFile = cConfig.log_to_file != 0;
    config.logTruncationAt = cConfig.log_truncation_at;
    config.memtableWriteBufferSize = cConfig.memtable_write_buffer_size;
    config.memtableSkipListMaxLevel = cConfig.memtable_skip_list_max_level;
    config.memtableSkipListProbability = cConfig.memtable_skip_list_probability;
    config.memtableSyncMode = static_cast<SyncMode>(cConfig.memtable_sync_mode);
    config.memtableSyncIntervalUs = cConfig.memtable_sync_interval_us;
    config.valueSeparationThreshold = cConfig.value_separation_threshold;
    config.vlogSegmentSize = cConfig.vlog_segment_size;
    config.memtableL0QueueStallThreshold = cConfig.memtable_l0_queue_stall_threshold;
    config.memtableIdleFlushSeconds = cConfig.memtable_idle_flush_seconds;
    config.txnTimeoutSeconds = cConfig.txn_timeout_seconds;
    return config;
}

}  // namespace tidesdb
