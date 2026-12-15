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

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <limits>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace
{

// The engine stamps expiries from a clock it caches once a second, so an expiry can trail the
// caller's own clock by up to that much.
constexpr std::time_t kClockSlack = 2;

std::string str(const std::vector<std::uint8_t>& bytes)
{
    return std::string(bytes.begin(), bytes.end());
}

// Run fn, retrying while the engine reports transient contention.
template <typename Fn>
void retryLocked(Fn&& fn)
{
    for (int attempt = 0;; ++attempt)
    {
        try
        {
            fn();
            return;
        }
        catch (const tidesdb::Exception& e)
        {
            if (!e.isLocked() || attempt > 100)
            {
                throw;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
}

}  // namespace

class TidesDBTest : public ::testing::Test
{
   protected:
    void SetUp() override
    {
        // temp_directory_path honours TMPDIR, so test data lands where the caller points it
        const auto* info = ::testing::UnitTest::GetInstance()->current_test_info();
        testRoot_ = fs::temp_directory_path() / "tidesdb_cpp_tests" / info->name();
        fs::remove_all(testRoot_);
        fs::create_directories(testRoot_);
        testDbPath_ = (testRoot_ / "db").string();
    }

    void TearDown() override
    {
        fs::remove_all(testRoot_);
    }

    tidesdb::Config getConfig() const
    {
        tidesdb::Config config;
        config.dbPath = testDbPath_;
        config.numFlushThreads = 2;
        config.numCompactionThreads = 2;
        config.logLevel = tidesdb::LogLevel::Warn;
        config.blockCacheSize = 64 * 1024 * 1024;
        config.maxOpenSSTables = 256;
        return config;
    }

    // Put count keys named prefix0000.. with matching values in one transaction.
    static void putKeys(tidesdb::TidesDB& db, tidesdb::ColumnFamily& cf, const std::string& prefix,
                        int count)
    {
        auto txn = db.beginTransaction();
        for (int i = 0; i < count; ++i)
        {
            char key[64];
            std::snprintf(key, sizeof(key), "%s%04d", prefix.c_str(), i);
            txn.put(cf, key, std::string("value_") + key);
        }
        txn.commit();
    }

    fs::path testRoot_;
    std::string testDbPath_;
};

TEST_F(TidesDBTest, OpenClose)
{
    tidesdb::TidesDB db(getConfig());
    ASSERT_NE(db.handle(), nullptr);
}

TEST_F(TidesDBTest, SecondOpenOfSameDirectoryIsLocked)
{
    tidesdb::TidesDB db(getConfig());
    try
    {
        tidesdb::TidesDB second(getConfig());
        FAIL() << "second open of the same directory succeeded";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::Locked);
        EXPECT_TRUE(e.isLocked());
    }
}

TEST_F(TidesDBTest, MoveDatabase)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    tidesdb::TidesDB moved(std::move(db));
    {
        auto txn = moved.beginTransaction();
        txn.put(cf, "key", "value");
        txn.commit();
    }
    auto txn = moved.beginTransaction();
    EXPECT_EQ(str(txn.get(cf, "key")), "value");
}

TEST_F(TidesDBTest, CreateDropColumnFamily)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    cfConfig.setCompression(tidesdb::CompressionAlgorithm::LZ4);

    db.createColumnFamily("test_cf", cfConfig);
    EXPECT_EQ(db.getColumnFamily("test_cf").name(), "test_cf");

    try
    {
        db.createColumnFamily("test_cf", cfConfig);
        FAIL() << "duplicate column family was created";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::Exists);
    }

    db.dropColumnFamily("test_cf");
    EXPECT_THROW((void)db.getColumnFamily("test_cf"), tidesdb::Exception);

    try
    {
        db.dropColumnFamily("test_cf");
        FAIL() << "dropping a missing column family succeeded";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::NotFound);
    }
}

TEST_F(TidesDBTest, ListColumnFamilies)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();

    std::vector<std::string> cfNames = {"cf1", "cf2", "cf3"};
    for (const auto& name : cfNames)
    {
        db.createColumnFamily(name, cfConfig);
    }

    auto list = db.listColumnFamilies();
    ASSERT_EQ(list.size(), cfNames.size());

    for (const auto& expectedName : cfNames)
    {
        bool found = false;
        for (const auto& name : list)
        {
            if (name == expectedName)
            {
                found = true;
                break;
            }
        }
        ASSERT_TRUE(found) << "Expected column family " << expectedName << " not found";
    }
}

TEST_F(TidesDBTest, ListColumnFamiliesEmpty)
{
    tidesdb::TidesDB db(getConfig());
    EXPECT_TRUE(db.listColumnFamilies().empty());
}

TEST_F(TidesDBTest, TransactionPutGetDelete)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "key", "value");
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        ASSERT_EQ(str(txn.get(cf, "key")), "value");
    }

    {
        auto txn = db.beginTransaction();
        txn.del(cf, "key");
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        try
        {
            (void)txn.get(cf, "key");
            FAIL() << "deleted key was found";
        }
        catch (const tidesdb::Exception& e)
        {
            EXPECT_EQ(e.code(), tidesdb::ErrorCode::NotFound);
            EXPECT_TRUE(e.isNotFound());
        }
    }
}

TEST_F(TidesDBTest, EmptyValueIsPresent)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "empty", "");
        txn.commit();
    }

    auto txn = db.beginTransaction();
    EXPECT_TRUE(txn.get(cf, "empty").empty());
    EXPECT_TRUE(txn.contains(cf, "empty"));
}

TEST_F(TidesDBTest, TransactionSingleDelete)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "sd_key", "sd_value");
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        txn.singleDelete(cf, "sd_key");
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        EXPECT_THROW((void)txn.get(cf, "sd_key"), tidesdb::Exception);
    }

    // byte vector overload
    std::vector<std::uint8_t> key{'b', 'y', 't', 'e', 'k', 'e', 'y'};
    std::vector<std::uint8_t> value{'v', 'a', 'l'};

    {
        auto txn = db.beginTransaction();
        txn.put(cf, key, value);
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        txn.singleDelete(cf, key);
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        EXPECT_THROW((void)txn.get(cf, key), tidesdb::Exception);
    }
}

TEST_F(TidesDBTest, TransactionWithTTL)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");

    // the ttl is a lifetime in seconds from now
    {
        auto txn = db.beginTransaction();
        txn.put(cf, "temp_key", "temp_value", 1);
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        ASSERT_EQ(str(txn.get(cf, "temp_key")), "temp_value");
    }

    std::this_thread::sleep_for(std::chrono::seconds(3));

    {
        auto txn = db.beginTransaction();
        EXPECT_THROW((void)txn.get(cf, "temp_key"), tidesdb::Exception);
    }
}

TEST_F(TidesDBTest, GetTtl)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    const std::time_t before = std::time(nullptr);
    {
        auto txn = db.beginTransaction();
        txn.put(cf, "forever", "v");
        txn.put(cf, "expiring", "v", 3600);
        txn.commit();
    }
    const std::time_t after = std::time(nullptr);

    auto txn = db.beginTransaction();
    EXPECT_FALSE(txn.getTtl(cf, "forever").has_value());

    auto expiry = txn.getTtl(cf, "expiring");
    ASSERT_TRUE(expiry.has_value());
    EXPECT_GE(*expiry, before + 3600 - kClockSlack);
    EXPECT_LE(*expiry, after + 3600 + kClockSlack);

    // the byte vector overload and a pending write of the same transaction
    std::vector<std::uint8_t> key{'p', 'e', 'n', 'd'};
    txn.put(cf, key, std::vector<std::uint8_t>{'x'}, 60);
    auto pending = txn.getTtl(cf, key);
    ASSERT_TRUE(pending.has_value());
    EXPECT_GE(*pending, before + 60 - kClockSlack);

    try
    {
        (void)txn.getTtl(cf, "missing");
        FAIL() << "ttl of a missing key was returned";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::NotFound);
    }
}

TEST_F(TidesDBTest, MultiOperationTransaction)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "key1", "value1");
        txn.put(cf, "key2", "value2");
        txn.put(cf, "key3", "value3");
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        for (int i = 1; i <= 3; ++i)
        {
            std::string key = "key" + std::to_string(i);
            std::string expectedValue = "value" + std::to_string(i);
            ASSERT_EQ(str(txn.get(cf, key)), expectedValue);
        }
    }
}

TEST_F(TidesDBTest, MultiColumnFamilyTransaction)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("users", tidesdb::ColumnFamilyConfig::defaultConfig());
    db.createColumnFamily("orders", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto users = db.getColumnFamily("users");
    auto orders = db.getColumnFamily("orders");

    {
        auto txn = db.beginTransaction();
        txn.put(users, "u1", "alice");
        txn.put(orders, "o1", "u1");
        txn.commit();
    }

    auto txn = db.beginTransaction();
    EXPECT_EQ(str(txn.get(users, "u1")), "alice");
    EXPECT_EQ(str(txn.get(orders, "o1")), "u1");
    EXPECT_FALSE(txn.contains(users, "o1"));
}

TEST_F(TidesDBTest, TransactionRollback)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "rollback_key", "rollback_value");
        txn.rollback();
    }

    {
        auto txn = db.beginTransaction();
        EXPECT_THROW((void)txn.get(cf, "rollback_key"), tidesdb::Exception);
    }
}

TEST_F(TidesDBTest, Savepoints)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "key1", "value1");
        txn.savepoint("sp1");
        txn.put(cf, "key2", "value2");
        txn.rollbackToSavepoint("sp1");
        txn.put(cf, "key3", "value3");
        txn.savepoint("sp2");
        txn.releaseSavepoint("sp2");
        try
        {
            txn.rollbackToSavepoint("sp2");
            FAIL() << "rolled back to a released savepoint";
        }
        catch (const tidesdb::Exception& e)
        {
            EXPECT_EQ(e.code(), tidesdb::ErrorCode::NotFound);
        }
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        ASSERT_EQ(str(txn.get(cf, "key1")), "value1");
        EXPECT_THROW((void)txn.get(cf, "key2"), tidesdb::Exception);
        ASSERT_EQ(str(txn.get(cf, "key3")), "value3");
    }
}

TEST_F(TidesDBTest, IsolationLevels)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");

    std::vector<std::pair<std::string, tidesdb::IsolationLevel>> isolationLevels = {
        {"read_uncommitted", tidesdb::IsolationLevel::ReadUncommitted},
        {"read_committed", tidesdb::IsolationLevel::ReadCommitted},
        {"repeatable_read", tidesdb::IsolationLevel::RepeatableRead},
        {"snapshot", tidesdb::IsolationLevel::Snapshot},
        {"serializable", tidesdb::IsolationLevel::Serializable}};

    for (const auto& [name, level] : isolationLevels)
    {
        auto txn = db.beginTransaction(level);
        std::string key = "key_" + name;
        std::string value = "value_" + name;
        txn.put(cf, key, value);
        txn.commit();
    }

    auto txn = db.beginTransaction();
    for (const auto& entry : isolationLevels)
    {
        EXPECT_EQ(str(txn.get(cf, "key_" + entry.first)), "value_" + entry.first);
    }
}

TEST_F(TidesDBTest, ReadSnapshotByIsolation)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");
    putKeys(db, cf, "k", 3);

    auto uncommitted = db.beginTransaction(tidesdb::IsolationLevel::ReadUncommitted);
    EXPECT_EQ(uncommitted.readSnapshot(), std::numeric_limits<std::uint64_t>::max());

    auto repeatable = db.beginTransaction(tidesdb::IsolationLevel::RepeatableRead);
    const std::uint64_t frozen = repeatable.readSnapshot();
    EXPECT_GT(frozen, 0u);
    putKeys(db, cf, "later", 1);
    EXPECT_EQ(repeatable.readSnapshot(), frozen);
}

TEST_F(TidesDBTest, SnapshotIsolationConflict)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    auto first = db.beginTransaction(tidesdb::IsolationLevel::Snapshot);
    {
        auto second = db.beginTransaction(tidesdb::IsolationLevel::Snapshot);
        second.put(cf, "hot", "second");
        second.commit();
    }
    first.put(cf, "hot", "first");
    try
    {
        first.commit();
        FAIL() << "a write under a key committed after the snapshot did not conflict";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::Conflict);
        EXPECT_TRUE(e.isConflict());
    }

    auto txn = db.beginTransaction();
    EXPECT_EQ(str(txn.get(cf, "hot")), "second");
}

TEST_F(TidesDBTest, GetLatestReadsNewestCommitted)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "row", "v1");
        txn.commit();
    }

    auto reader = db.beginTransaction(tidesdb::IsolationLevel::Snapshot);
    {
        auto writer = db.beginTransaction();
        writer.put(cf, "row", "v2");
        writer.commit();
    }

    // the snapshot read stays at v1, the latest read sees v2
    EXPECT_EQ(str(reader.get(cf, "row")), "v1");
    auto latest = reader.getLatest(cf, "row");
    ASSERT_TRUE(latest.value.has_value());
    EXPECT_EQ(str(*latest.value), "v2");
    EXPECT_GT(latest.seq, 0u);

    // an absent key reports no value
    auto absent = reader.getLatest(cf, std::vector<std::uint8_t>{'n', 'o', 'n', 'e'});
    EXPECT_FALSE(absent.value.has_value());

    // the transaction's own write is returned
    reader.put(cf, "own", "mine");
    auto own = reader.getLatest(cf, "own");
    ASSERT_TRUE(own.value.has_value());
    EXPECT_EQ(str(*own.value), "mine");
}

TEST_F(TidesDBTest, SetWriteBaseExcusesConflict)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "row", "v1");
        txn.commit();
    }

    // without a write base the same interleaving conflicts
    {
        auto txn = db.beginTransaction(tidesdb::IsolationLevel::Snapshot);
        {
            auto writer = db.beginTransaction();
            writer.put(cf, "row", "v2");
            writer.commit();
        }
        txn.put(cf, "row", "unbased");
        EXPECT_THROW(txn.commit(), tidesdb::Exception);
    }

    auto txn = db.beginTransaction(tidesdb::IsolationLevel::Snapshot);
    {
        auto writer = db.beginTransaction();
        writer.put(cf, "row", "v3");
        writer.commit();
    }
    auto latest = txn.getLatest(cf, "row");
    ASSERT_TRUE(latest.value.has_value());
    EXPECT_EQ(str(*latest.value), "v3");

    txn.put(cf, "row", "v4");
    txn.setWriteBase(cf, "row", latest.seq);
    EXPECT_NO_THROW(txn.commit());

    auto check = db.beginTransaction();
    EXPECT_EQ(str(check.get(cf, "row")), "v4");
}

TEST_F(TidesDBTest, SetWriteBaseStillConflictsAfterLaterCommit)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "row", "v1");
        txn.commit();
    }

    auto txn = db.beginTransaction(tidesdb::IsolationLevel::Snapshot);
    {
        auto writer = db.beginTransaction();
        writer.put(cf, "row", "v2");
        writer.commit();
    }
    auto latest = txn.getLatest(cf, "row");

    // a commit later than the base must still be caught
    {
        auto writer = db.beginTransaction();
        writer.put(cf, "row", "v3");
        writer.commit();
    }

    txn.put(cf, std::vector<std::uint8_t>{'r', 'o', 'w'}, std::vector<std::uint8_t>{'x'});
    txn.setWriteBase(cf, std::vector<std::uint8_t>{'r', 'o', 'w'}, latest.seq);
    try
    {
        txn.commit();
        FAIL() << "a commit after the write base was excused";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::Conflict);
    }

    auto check = db.beginTransaction();
    EXPECT_EQ(str(check.get(cf, "row")), "v3");
}

TEST_F(TidesDBTest, SetWriteBaseAboveCommittedIsInvalid)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");
    putKeys(db, cf, "k", 1);

    auto txn = db.beginTransaction(tidesdb::IsolationLevel::Snapshot);
    auto latest = txn.getLatest(cf, "k0000");
    ASSERT_TRUE(latest.value.has_value());

    const std::uint64_t committed = db.getDbStats().globalSeq;
    txn.put(cf, "k0000", "x");
    try
    {
        txn.setWriteBase(cf, "k0000", committed + 1000);
        FAIL() << "a write base above what has committed was accepted";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::InvalidArgs);
    }
}

TEST_F(TidesDBTest, GetNotrackAndContains)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");
    putKeys(db, cf, "k", 2);

    auto txn = db.beginTransaction(tidesdb::IsolationLevel::Serializable);
    EXPECT_EQ(str(txn.getNotrack(cf, "k0000")), "value_k0000");
    std::vector<std::uint8_t> key{'k', '0', '0', '0', '1'};
    EXPECT_EQ(str(txn.getNotrack(cf, key)), "value_k0001");
    EXPECT_THROW((void)txn.getNotrack(cf, "missing"), tidesdb::Exception);

    EXPECT_TRUE(txn.contains(cf, "k0000"));
    EXPECT_TRUE(txn.contains(cf, key));
    EXPECT_FALSE(txn.contains(cf, "missing"));

    // an untracked read does not make the commit conflict on the key
    {
        auto writer = db.beginTransaction();
        writer.put(cf, "k0000", "changed");
        writer.commit();
    }
    txn.put(cf, "other", "x");
    EXPECT_NO_THROW(txn.commit());
}

TEST_F(TidesDBTest, DeleteRange)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        for (const char* key : {"a", "b", "c", "d", "e", "f"})
        {
            txn.put(cf, key, "v");
        }
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        txn.deleteRange(cf, "b", std::string_view("d"));
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        EXPECT_TRUE(txn.contains(cf, "a"));
        EXPECT_FALSE(txn.contains(cf, "b"));
        EXPECT_FALSE(txn.contains(cf, "c"));
        EXPECT_TRUE(txn.contains(cf, "d"));
    }

    // an open upper bound runs to the end of the family
    {
        auto txn = db.beginTransaction();
        txn.deleteRange(cf, std::vector<std::uint8_t>{'e'});
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        EXPECT_TRUE(txn.contains(cf, "d"));
        EXPECT_FALSE(txn.contains(cf, "e"));
        EXPECT_FALSE(txn.contains(cf, "f"));
    }

    // a write buffered after the range delete survives it
    {
        auto txn = db.beginTransaction();
        txn.deleteRange(cf, "a", std::string_view("z"));
        txn.put(cf, "a", "again");
        txn.commit();
    }

    auto txn = db.beginTransaction();
    EXPECT_EQ(str(txn.get(cf, "a")), "again");
    EXPECT_FALSE(txn.contains(cf, "d"));

    try
    {
        txn.deleteRange(cf, "");
        FAIL() << "an empty lower bound was accepted";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::InvalidArgs);
    }
}

TEST_F(TidesDBTest, DeletePrefix)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");
    putKeys(db, cf, "user:", 5);
    putKeys(db, cf, "order:", 5);

    {
        auto txn = db.beginTransaction();
        txn.deletePrefix(cf, "user:");
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        EXPECT_FALSE(txn.contains(cf, "user:0000"));
        EXPECT_FALSE(txn.contains(cf, "user:0004"));
        EXPECT_TRUE(txn.contains(cf, "order:0000"));
    }

    {
        auto txn = db.beginTransaction();
        txn.deletePrefix(cf, std::vector<std::uint8_t>{'o', 'r', 'd'});
        txn.commit();
    }

    auto txn = db.beginTransaction();
    EXPECT_FALSE(txn.contains(cf, "order:0000"));
    EXPECT_THROW(txn.deletePrefix(cf, ""), tidesdb::Exception);
}

TEST_F(TidesDBTest, IteratorForward)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        for (int i = 0; i < 10; ++i)
        {
            std::string key = "key" + std::to_string(i);
            std::string value = "value" + std::to_string(i);
            txn.put(cf, key, value);
        }
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        auto iter = txn.newIterator(cf);

        iter.seekToFirst();

        int count = 0;
        std::string previous;
        while (iter.valid())
        {
            auto key = str(iter.key());
            auto value = iter.value();

            ASSERT_FALSE(key.empty());
            ASSERT_FALSE(value.empty());
            ASSERT_LT(previous, key);
            previous = key;

            ++count;
            iter.next();
        }

        ASSERT_EQ(count, 10);
    }
}

TEST_F(TidesDBTest, IteratorBackward)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        for (int i = 0; i < 10; ++i)
        {
            std::string key = "key" + std::to_string(i);
            std::string value = "value" + std::to_string(i);
            txn.put(cf, key, value);
        }
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        auto iter = txn.newIterator(cf);

        iter.seekToLast();

        int count = 0;
        std::string previous = "~";
        while (iter.valid())
        {
            auto key = str(iter.key());
            ASSERT_GT(previous, key);
            previous = key;

            ++count;
            iter.prev();
        }

        ASSERT_EQ(count, 10);
    }
}

TEST_F(TidesDBTest, IteratorSeek)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        for (int i = 0; i < 10; ++i)
        {
            std::string key = "key" + std::to_string(i);
            std::string value = "value" + std::to_string(i);
            txn.put(cf, key, value);
        }
        txn.commit();
    }

    auto txn = db.beginTransaction();
    auto iter = txn.newIterator(cf);

    iter.seek("key5");
    ASSERT_TRUE(iter.valid());
    ASSERT_EQ(str(iter.key()), "key5");

    iter.seek(std::vector<std::uint8_t>{'k', 'e', 'y', '4', '5'});
    ASSERT_TRUE(iter.valid());
    ASSERT_EQ(str(iter.key()), "key5");

    iter.seekForPrev("key45");
    ASSERT_TRUE(iter.valid());
    ASSERT_EQ(str(iter.key()), "key4");

    iter.seekForPrev(std::vector<std::uint8_t>{'k', 'e', 'y', '9', '9'});
    ASSERT_TRUE(iter.valid());
    ASSERT_EQ(str(iter.key()), "key9");

    // seeking past either end leaves the iterator invalid rather than throwing
    EXPECT_NO_THROW(iter.seek("zzz"));
    EXPECT_FALSE(iter.valid());
    EXPECT_NO_THROW(iter.seekForPrev("a"));
    EXPECT_FALSE(iter.valid());
}

TEST_F(TidesDBTest, IteratorEmptyColumnFamily)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    auto txn = db.beginTransaction();
    auto iter = txn.newIterator(cf);
    EXPECT_NO_THROW(iter.seekToFirst());
    EXPECT_FALSE(iter.valid());
    EXPECT_NO_THROW(iter.seekToLast());
    EXPECT_FALSE(iter.valid());
}

TEST_F(TidesDBTest, IteratorKeyValue)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);
    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "alpha", "one");
        txn.put(cf, "beta", "two");
        txn.put(cf, "gamma", "three");
        txn.commit();
    }

    auto txn = db.beginTransaction();
    auto iter = txn.newIterator(cf);
    iter.seekToFirst();

    std::vector<std::pair<std::string, std::string>> results;
    while (iter.valid())
    {
        auto [key, value] = iter.keyValue();
        results.emplace_back(str(key), str(value));
        iter.next();
    }

    ASSERT_EQ(results.size(), 3u);
    EXPECT_EQ(results[0], std::make_pair(std::string("alpha"), std::string("one")));
    EXPECT_EQ(results[1], std::make_pair(std::string("beta"), std::string("two")));
    EXPECT_EQ(results[2], std::make_pair(std::string("gamma"), std::string("three")));
}

TEST_F(TidesDBTest, IteratorTtl)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    const std::time_t before = std::time(nullptr);
    {
        auto txn = db.beginTransaction();
        txn.put(cf, "a", "forever");
        txn.put(cf, "b", "expiring", 3600);
        txn.commit();
    }

    auto txn = db.beginTransaction();
    auto iter = txn.newIterator(cf);
    iter.seekToFirst();
    ASSERT_TRUE(iter.valid());
    EXPECT_FALSE(iter.ttl().has_value());

    iter.next();
    ASSERT_TRUE(iter.valid());
    auto expiry = iter.ttl();
    ASSERT_TRUE(expiry.has_value());
    EXPECT_GE(*expiry, before + 3600 - kClockSlack);

    iter.next();
    EXPECT_FALSE(iter.valid());
    EXPECT_THROW((void)iter.ttl(), tidesdb::Exception);
}

TEST_F(TidesDBTest, RangeIterator)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");
    putKeys(db, cf, "k", 100);
    retryLocked([&] { db.flushMemtable(); });
    putKeys(db, cf, "m", 10);

    auto txn = db.beginTransaction();
    auto iter = txn.newRangeIterator(cf, "k0020", "k0030");
    iter.seek("k0020");
    int count = 0;
    while (iter.valid())
    {
        auto key = str(iter.key());
        if (key >= "k0030")
        {
            break;
        }
        EXPECT_GE(key, "k0020");
        ++count;
        iter.next();
    }
    EXPECT_EQ(count, 10);

    std::vector<std::uint8_t> lower{'m'};
    std::vector<std::uint8_t> upper{'n'};
    auto byteIter = txn.newRangeIterator(cf, lower, upper);
    byteIter.seek(lower);
    ASSERT_TRUE(byteIter.valid());
    EXPECT_EQ(str(byteIter.key()), "m0000");
}

TEST_F(TidesDBTest, IteratorOutlivesTransaction)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");
    putKeys(db, cf, "k", 3);

    std::optional<tidesdb::Iterator> iter;
    {
        auto txn = db.beginTransaction();
        iter.emplace(txn.newIterator(cf));
        iter->seekToFirst();
        ASSERT_TRUE(iter->valid());
    }
    // freeing the transaction detaches the iterator
    EXPECT_FALSE(iter->valid());
}

TEST_F(TidesDBTest, GetStats)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    cfConfig.levelSizeRatio = 12;
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");
    putKeys(db, cf, "key", 50);

    auto stats = cf.getStats();
    ASSERT_GE(stats.numLevels, 0);
    EXPECT_EQ(stats.levelSizes.size(), static_cast<std::size_t>(stats.numLevels));
    EXPECT_EQ(stats.levelNumSSTables.size(), static_cast<std::size_t>(stats.numLevels));
    EXPECT_EQ(stats.levelKeyCounts.size(), static_cast<std::size_t>(stats.numLevels));
    EXPECT_EQ(stats.levelTombstoneCounts.size(), static_cast<std::size_t>(stats.numLevels));
    EXPECT_EQ(stats.config.levelSizeRatio, 12u);
    EXPECT_EQ(stats.unflushedKeyCount, 50u);
    EXPECT_GT(stats.userBytesWritten, 0u);

    retryLocked([&] { db.flushMemtable(); });
    auto flushed = cf.getStats();
    EXPECT_EQ(flushed.totalKeys + flushed.unflushedKeyCount, 50u);
}

TEST_F(TidesDBTest, CacheStats)
{
    tidesdb::TidesDB db(getConfig());

    auto stats = db.getCacheStats();
    EXPECT_TRUE(stats.enabled);
    EXPECT_GE(stats.hitRate, 0.0);
}

TEST_F(TidesDBTest, EstimateCardinality)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");
    putKeys(db, cf, "k", 200);
    retryLocked([&] { db.flushMemtable(); });

    EXPECT_GT(cf.estimateCardinality(), 0u);
}

TEST_F(TidesDBTest, RangeStats)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");
    putKeys(db, cf, "k", 100);

    // memtable aware, so unflushed keys count
    auto stats = cf.rangeStats("k0000", "k0050");
    EXPECT_EQ(stats.estimatedKeys, 50u);
    EXPECT_TRUE(stats.keysExact);

    retryLocked([&] { db.flushMemtable(); });
    auto flushed = cf.rangeStats(std::vector<std::uint8_t>{'k'}, std::vector<std::uint8_t>{'l'});
    EXPECT_GE(flushed.sstablesOverlapping, 1u);
    EXPECT_GT(flushed.estimatedKeys, 0u);

    auto empty = cf.rangeStats("x", "y");
    EXPECT_EQ(empty.estimatedKeys, 0u);
}

TEST_F(TidesDBTest, StallAndIoStats)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");
    putKeys(db, cf, "k", 100);
    retryLocked([&] { db.flushMemtable(); });

    auto stall = db.getStallStats();
    EXPECT_EQ(stall.reasons.size(), static_cast<std::size_t>(TDB_STALL_COUNT));
    EXPECT_GE(stall[tidesdb::StallReason::WalAppend].totalUs,
              stall[tidesdb::StallReason::WalAppend].maxUs);

    auto io = db.getIoStats();
    EXPECT_EQ(io.classes.size(), static_cast<std::size_t>(TDB_IO_COUNT));
    EXPECT_GT(io[tidesdb::IoClass::SSTable].bytes, 0u);
    EXPECT_GT(io[tidesdb::IoClass::SSTable].ops, 0u);

    EXPECT_STRNE(tidesdb::stallReasonName(tidesdb::StallReason::WalAppend), "unknown");
    EXPECT_STRNE(tidesdb::stallReasonName(tidesdb::StallReason::ManifestCommit), "unknown");
    EXPECT_STRNE(tidesdb::ioClassName(tidesdb::IoClass::Wal), "unknown");
    EXPECT_STRNE(tidesdb::ioClassName(tidesdb::IoClass::Vlog), "unknown");
}

TEST_F(TidesDBTest, EncodingStats)
{
    auto config = getConfig();
    config.valueSeparationThreshold = 64;
    tidesdb::TidesDB db(config);

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    if (tidesdb::compressionAvailable(tidesdb::CompressionAlgorithm::LZ4))
    {
        cfConfig.setCompression(tidesdb::CompressionAlgorithm::LZ4);
    }
    db.createColumnFamily("test_cf", cfConfig);
    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        for (int i = 0; i < 100; ++i)
        {
            txn.put(cf, "key" + std::to_string(i), std::string(256, 'v'));
        }
        txn.commit();
    }
    retryLocked([&] { db.flushMemtable(); });

    auto klog = db.getKlogEncodingStats();
    ASSERT_FALSE(klog.empty());
    std::uint64_t tables = 0;
    for (const auto& entry : klog)
    {
        tables += entry.itemCount;
        EXPECT_GT(entry.storedBytes, 0u);
        EXPECT_GT(entry.ratio(), 0.0);
    }
    EXPECT_GT(tables, 0u);

    auto vlog = db.getVlogEncodingStats();
    ASSERT_FALSE(vlog.empty());
    std::uint64_t values = 0;
    for (const auto& entry : vlog)
    {
        values += entry.itemCount;
    }
    EXPECT_EQ(values, 100u);
}

TEST_F(TidesDBTest, Compaction)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");

    for (int batch = 0; batch < 3; ++batch)
    {
        putKeys(db, cf, "batch" + std::to_string(batch) + "_", 20);
        retryLocked([&] { db.flushMemtable(); });
    }

    retryLocked([&] { cf.compact(); });

    auto txn = db.beginTransaction();
    EXPECT_EQ(str(txn.get(cf, "batch1_0005")), "value_batch1_0005");
}

TEST_F(TidesDBTest, FlushMemtable)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");
    putKeys(db, cf, "key", 10);

    retryLocked([&] { db.flushMemtable(); });

    auto stats = cf.getStats();
    EXPECT_EQ(stats.unflushedKeyCount, 0u);
    EXPECT_EQ(stats.totalKeys, 10u);
}

TEST_F(TidesDBTest, NonExistentColumnFamily)
{
    tidesdb::TidesDB db(getConfig());

    try
    {
        (void)db.getColumnFamily("nonexistent");
        FAIL() << "a missing column family was returned";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::NotFound);
    }
}

TEST_F(TidesDBTest, SyncModes)
{
    std::vector<tidesdb::SyncMode> modes = {tidesdb::SyncMode::None, tidesdb::SyncMode::Full,
                                            tidesdb::SyncMode::Interval};

    for (auto mode : modes)
    {
        fs::remove_all(testDbPath_);
        auto config = getConfig();
        config.memtableSyncMode = mode;
        config.memtableSyncIntervalUs = 10000;

        tidesdb::TidesDB db(config);
        db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
        auto cf = db.getColumnFamily("test_cf");

        auto txn = db.beginTransaction();
        txn.put(cf, "key", "value");
        txn.commit();
    }
}

TEST_F(TidesDBTest, CompressionAlgorithms)
{
    tidesdb::TidesDB db(getConfig());

    EXPECT_TRUE(tidesdb::compressionAvailable(tidesdb::CompressionAlgorithm::None));

    std::vector<std::pair<std::string, tidesdb::CompressionAlgorithm>> algorithms = {
        {"none", tidesdb::CompressionAlgorithm::None},
        {"snappy", tidesdb::CompressionAlgorithm::Snappy},
        {"lz4", tidesdb::CompressionAlgorithm::LZ4},
        {"lz4_fast", tidesdb::CompressionAlgorithm::LZ4Fast},
        {"zstd", tidesdb::CompressionAlgorithm::Zstd}};

    for (const auto& [name, algorithm] : algorithms)
    {
        if (!tidesdb::compressionAvailable(algorithm))
        {
            continue;
        }
        auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
        cfConfig.setCompression(algorithm);
        db.createColumnFamily("cf_" + name, cfConfig);

        auto cf = db.getColumnFamily("cf_" + name);
        auto stats = cf.getStats();
        if (algorithm == tidesdb::CompressionAlgorithm::None)
        {
            EXPECT_TRUE(stats.config.encodingPipeline.empty());
        }
        else
        {
            ASSERT_EQ(stats.config.encodingPipeline.size(), 1u);
            EXPECT_EQ(stats.config.encodingPipeline[0], algorithm);
        }

        {
            auto txn = db.beginTransaction();
            txn.put(cf, "key", std::string(512, 'c'));
            txn.commit();
        }
    }

    retryLocked([&] { db.flushMemtable(); });
    for (const auto& [name, algorithm] : algorithms)
    {
        if (!tidesdb::compressionAvailable(algorithm))
        {
            continue;
        }
        auto cf = db.getColumnFamily("cf_" + name);
        auto txn = db.beginTransaction();
        EXPECT_EQ(str(txn.get(cf, "key")), std::string(512, 'c'));
    }
}

TEST_F(TidesDBTest, EncodingPipeline)
{
    tidesdb::TidesDB db(getConfig());

    std::vector<tidesdb::CompressionAlgorithm> pipeline;
    for (auto algorithm : {tidesdb::CompressionAlgorithm::LZ4, tidesdb::CompressionAlgorithm::Zstd})
    {
        if (tidesdb::compressionAvailable(algorithm))
        {
            pipeline.push_back(algorithm);
        }
    }

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    cfConfig.encodingPipeline = pipeline;
    // a None stage is skipped rather than recorded
    cfConfig.encodingPipeline.push_back(tidesdb::CompressionAlgorithm::None);
    db.createColumnFamily("test_cf", cfConfig);
    auto cf = db.getColumnFamily("test_cf");
    EXPECT_EQ(cf.getStats().config.encodingPipeline, pipeline);

    auto tooLong = tidesdb::ColumnFamilyConfig::defaultConfig();
    tooLong.encodingPipeline.assign(TDB_ENCODING_PIPELINE_MAX + 1,
                                    tidesdb::CompressionAlgorithm::LZ4);
    try
    {
        db.createColumnFamily("too_long", tooLong);
        FAIL() << "an over-long pipeline was accepted";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::InvalidArgs);
    }
}

TEST_F(TidesDBTest, ByteVectorOperations)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");

    std::vector<std::uint8_t> key = {0x01, 0x02, 0x03, 0x00, 0x04};
    std::vector<std::uint8_t> value = {0xFF, 0xFE, 0x00, 0xFD};

    {
        auto txn = db.beginTransaction();
        txn.put(cf, key, value);
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        ASSERT_EQ(txn.get(cf, key), value);
    }

    {
        auto txn = db.beginTransaction();
        txn.del(cf, key);
        txn.commit();
    }

    {
        auto txn = db.beginTransaction();
        EXPECT_THROW((void)txn.get(cf, key), tidesdb::Exception);
    }
}

TEST_F(TidesDBTest, RenameColumnFamily)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("old_name", cfConfig);

    {
        auto cf = db.getColumnFamily("old_name");
        auto txn = db.beginTransaction();
        txn.put(cf, "key", "value");
        txn.commit();
    }

    retryLocked([&] { db.renameColumnFamily("old_name", "new_name"); });

    EXPECT_THROW((void)db.getColumnFamily("old_name"), tidesdb::Exception);

    auto cf = db.getColumnFamily("new_name");
    auto txn = db.beginTransaction();
    ASSERT_EQ(str(txn.get(cf, "key")), "value");
}

TEST_F(TidesDBTest, IsFlushingAndCompacting)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");

    // nothing is queued on a fresh database
    EXPECT_FALSE(db.isFlushing());
    EXPECT_FALSE(cf.isCompacting());
}

TEST_F(TidesDBTest, Backup)
{
    const std::string backupDir = (testRoot_ / "backup").string();
    {
        tidesdb::TidesDB db(getConfig());

        auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
        db.createColumnFamily("test_cf", cfConfig);

        auto cf = db.getColumnFamily("test_cf");
        putKeys(db, cf, "backup_key", 10);

        retryLocked([&] { db.backup(backupDir); });
        ASSERT_TRUE(fs::exists(backupDir));

        // a second backup into the now non-empty directory is refused
        EXPECT_THROW(db.backup(backupDir), tidesdb::Exception);
    }

    auto config = getConfig();
    config.dbPath = backupDir;
    tidesdb::TidesDB restored(config);
    auto cf = restored.getColumnFamily("test_cf");
    auto txn = restored.beginTransaction();
    EXPECT_EQ(str(txn.get(cf, "backup_key0007")), "value_backup_key0007");
}

TEST_F(TidesDBTest, Checkpoint)
{
    {
        tidesdb::TidesDB db(getConfig());
        db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
        auto cf = db.getColumnFamily("test_cf");
        putKeys(db, cf, "ckpt", 10);

        retryLocked([&] { db.checkpoint(); });

        // the checkpoint flushed the memtable to L1
        auto stats = cf.getStats();
        EXPECT_EQ(stats.unflushedKeyCount, 0u);
        EXPECT_EQ(stats.totalKeys, 10u);
    }

    tidesdb::TidesDB db(getConfig());
    auto cf = db.getColumnFamily("test_cf");
    auto txn = db.beginTransaction();
    EXPECT_EQ(str(txn.get(cf, "ckpt0003")), "value_ckpt0003");
}

TEST_F(TidesDBTest, ReopenKeepsData)
{
    {
        tidesdb::TidesDB db(getConfig());
        db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
        auto cf = db.getColumnFamily("test_cf");
        putKeys(db, cf, "k", 5);
    }

    tidesdb::TidesDB db(getConfig());
    auto cf = db.getColumnFamily("test_cf");
    auto txn = db.beginTransaction();
    EXPECT_EQ(str(txn.get(cf, "k0004")), "value_k0004");
}

TEST_F(TidesDBTest, UpdateRuntimeConfig)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);

    auto cf = db.getColumnFamily("test_cf");

    auto newConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    newConfig.l1FileCountTrigger = 8;
    newConfig.bloomFPR = 0.001;
    newConfig.keepValuesInline = true;
    newConfig.defaultIsolationLevel = tidesdb::IsolationLevel::Snapshot;

    retryLocked([&] { cf.updateRuntimeConfig(newConfig, true); });

    auto stats = cf.getStats();
    EXPECT_EQ(stats.config.l1FileCountTrigger, 8);
    EXPECT_DOUBLE_EQ(stats.config.bloomFPR, 0.001);
    EXPECT_TRUE(stats.config.keepValuesInline);
    EXPECT_EQ(stats.config.defaultIsolationLevel, tidesdb::IsolationLevel::Snapshot);
}

TEST_F(TidesDBTest, RuntimeConfigPersists)
{
    {
        tidesdb::TidesDB db(getConfig());
        db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
        auto cf = db.getColumnFamily("test_cf");
        auto newConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
        newConfig.l1FileCountTrigger = 9;
        retryLocked([&] { cf.updateRuntimeConfig(newConfig, true); });
    }

    tidesdb::TidesDB db(getConfig());
    EXPECT_EQ(db.getColumnFamily("test_cf").getStats().config.l1FileCountTrigger, 9);
}

TEST_F(TidesDBTest, DefaultConfig)
{
    auto config = tidesdb::TidesDB::defaultConfig();
    EXPECT_TRUE(config.dbPath.empty());
    EXPECT_GT(config.numFlushThreads, 0);
    EXPECT_GT(config.numCompactionThreads, 0);
    EXPECT_GT(config.blockCacheSize, 0u);

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    EXPECT_GT(cfConfig.levelSizeRatio, 0u);
    EXPECT_TRUE(cfConfig.enableBloomFilter);
    EXPECT_EQ(cfConfig.commitHookFn, nullptr);
}

TEST_F(TidesDBTest, StructDefaultsMatchLibrary)
{
    const tidesdb::Config fromLibrary = tidesdb::TidesDB::defaultConfig();
    const tidesdb::Config constructed;
    EXPECT_EQ(constructed.numFlushThreads, fromLibrary.numFlushThreads);
    EXPECT_EQ(constructed.numCompactionThreads, fromLibrary.numCompactionThreads);
    EXPECT_EQ(constructed.logLevel, fromLibrary.logLevel);
    EXPECT_EQ(constructed.blockCacheSize, fromLibrary.blockCacheSize);
    EXPECT_EQ(constructed.maxOpenSSTables, fromLibrary.maxOpenSSTables);
    EXPECT_EQ(constructed.logToFile, fromLibrary.logToFile);
    EXPECT_EQ(constructed.logTruncationAt, fromLibrary.logTruncationAt);
    EXPECT_EQ(constructed.memtableWriteBufferSize, fromLibrary.memtableWriteBufferSize);
    EXPECT_EQ(constructed.memtableSkipListMaxLevel, fromLibrary.memtableSkipListMaxLevel);
    EXPECT_FLOAT_EQ(constructed.memtableSkipListProbability,
                    fromLibrary.memtableSkipListProbability);
    EXPECT_EQ(constructed.memtableSyncMode, fromLibrary.memtableSyncMode);
    EXPECT_EQ(constructed.memtableSyncIntervalUs, fromLibrary.memtableSyncIntervalUs);
    EXPECT_EQ(constructed.valueSeparationThreshold, fromLibrary.valueSeparationThreshold);
    EXPECT_EQ(constructed.vlogSegmentSize, fromLibrary.vlogSegmentSize);
    EXPECT_EQ(constructed.memtableL0QueueStallThreshold, fromLibrary.memtableL0QueueStallThreshold);
    EXPECT_EQ(constructed.memtableIdleFlushSeconds, fromLibrary.memtableIdleFlushSeconds);
    EXPECT_EQ(constructed.txnTimeoutSeconds, fromLibrary.txnTimeoutSeconds);

    const tidesdb::ColumnFamilyConfig cfFromLibrary = tidesdb::ColumnFamilyConfig::defaultConfig();
    const tidesdb::ColumnFamilyConfig cfConstructed;
    EXPECT_EQ(cfConstructed.levelSizeRatio, cfFromLibrary.levelSizeRatio);
    EXPECT_EQ(cfConstructed.minLevels, cfFromLibrary.minLevels);
    EXPECT_EQ(cfConstructed.dividingLevelOffset, cfFromLibrary.dividingLevelOffset);
    EXPECT_EQ(cfConstructed.keepValuesInline, cfFromLibrary.keepValuesInline);
    EXPECT_EQ(cfConstructed.btreeKlogBlockSize, cfFromLibrary.btreeKlogBlockSize);
    EXPECT_EQ(cfConstructed.encodingPipeline, cfFromLibrary.encodingPipeline);
    EXPECT_EQ(cfConstructed.enableBloomFilter, cfFromLibrary.enableBloomFilter);
    EXPECT_DOUBLE_EQ(cfConstructed.bloomFPR, cfFromLibrary.bloomFPR);
    EXPECT_EQ(cfConstructed.defaultIsolationLevel, cfFromLibrary.defaultIsolationLevel);
    EXPECT_EQ(cfConstructed.l1FileCountTrigger, cfFromLibrary.l1FileCountTrigger);
    EXPECT_DOUBLE_EQ(cfConstructed.tombstoneDensityTrigger, cfFromLibrary.tombstoneDensityTrigger);
    EXPECT_EQ(cfConstructed.tombstoneDensityMinEntries, cfFromLibrary.tombstoneDensityMinEntries);
}

TEST_F(TidesDBTest, DatabaseConfigFields)
{
    auto config = getConfig();
    config.memtableWriteBufferSize = 1024 * 1024;
    config.memtableSkipListMaxLevel = 8;
    config.memtableSkipListProbability = 0.5f;
    config.valueSeparationThreshold = 256;
    config.vlogSegmentSize = 16 * 1024 * 1024;
    config.memtableL0QueueStallThreshold = 8;
    config.memtableIdleFlushSeconds = 0;
    config.logToFile = true;
    config.logTruncationAt = 1024 * 1024;

    tidesdb::TidesDB db(config);
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");
    {
        auto txn = db.beginTransaction();
        txn.put(cf, "small", "v");
        txn.put(cf, "large", std::string(1024, 'L'));
        txn.commit();
    }
    retryLocked([&] { db.flushMemtable(); });

    auto txn = db.beginTransaction();
    EXPECT_EQ(str(txn.get(cf, "large")), std::string(1024, 'L'));
    EXPECT_TRUE(fs::exists(fs::path(testDbPath_) / "LOG"));

    // a value at the threshold is separated into the value log
    EXPECT_GE(db.getDbStats().vlogValueCount, 1u);
}

TEST_F(TidesDBTest, KeepValuesInline)
{
    auto config = getConfig();
    config.valueSeparationThreshold = 64;
    tidesdb::TidesDB db(config);

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    cfConfig.keepValuesInline = true;
    db.createColumnFamily("inline_cf", cfConfig);
    auto cf = db.getColumnFamily("inline_cf");
    {
        auto txn = db.beginTransaction();
        txn.put(cf, "large", std::string(1024, 'L'));
        txn.commit();
    }
    retryLocked([&] { db.flushMemtable(); });

    EXPECT_EQ(db.getDbStats().vlogValueCount, 0u);
    auto txn = db.beginTransaction();
    EXPECT_EQ(str(txn.get(cf, "large")), std::string(1024, 'L'));
}

TEST_F(TidesDBTest, CloneColumnFamily)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("source_cf", cfConfig);

    auto sourceCf = db.getColumnFamily("source_cf");
    putKeys(db, sourceCf, "key", 10);

    retryLocked([&] { db.cloneColumnFamily("source_cf", "cloned_cf"); });

    auto clonedCf = db.getColumnFamily("cloned_cf");

    {
        auto txn = db.beginTransaction();
        for (int i = 0; i < 10; ++i)
        {
            char key[16];
            std::snprintf(key, sizeof(key), "key%04d", i);
            ASSERT_EQ(str(txn.get(clonedCf, key)), std::string("value_") + key);
        }
    }

    // later writes to the source do not reach the point-in-time copy
    {
        auto txn = db.beginTransaction();
        txn.put(sourceCf, "new_key", "new_value");
        txn.commit();
    }

    auto txn = db.beginTransaction();
    EXPECT_TRUE(txn.contains(sourceCf, "new_key"));
    EXPECT_FALSE(txn.contains(clonedCf, "new_key"));
}

TEST_F(TidesDBTest, CloneColumnFamilyErrors)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("existing_cf", cfConfig);
    db.createColumnFamily("another_cf", cfConfig);

    EXPECT_THROW(db.cloneColumnFamily("nonexistent", "new_cf"), tidesdb::Exception);
    EXPECT_THROW(db.cloneColumnFamily("existing_cf", "another_cf"), tidesdb::Exception);
}

TEST_F(TidesDBTest, TransactionReset)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);
    auto cf = db.getColumnFamily("test_cf");

    auto txn = db.beginTransaction();
    txn.put(cf, "key1", "value1");
    txn.commit();

    txn.reset(tidesdb::IsolationLevel::ReadCommitted);
    txn.put(cf, "key2", "value2");
    txn.commit();

    auto readTxn = db.beginTransaction();
    EXPECT_EQ(str(readTxn.get(cf, "key1")), "value1");
    EXPECT_EQ(str(readTxn.get(cf, "key2")), "value2");
}

TEST_F(TidesDBTest, TransactionResetWithDifferentIsolation)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);
    auto cf = db.getColumnFamily("test_cf");

    auto txn = db.beginTransaction(tidesdb::IsolationLevel::ReadCommitted);
    txn.put(cf, "key1", "value1");
    txn.commit();

    txn.reset(tidesdb::IsolationLevel::ReadUncommitted);
    EXPECT_EQ(txn.readSnapshot(), std::numeric_limits<std::uint64_t>::max());
    txn.put(cf, "key2", "value2");
    txn.commit();

    auto readTxn = db.beginTransaction();
    EXPECT_EQ(str(readTxn.get(cf, "key2")), "value2");
}

TEST_F(TidesDBTest, TransactionResetAfterRollback)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);
    auto cf = db.getColumnFamily("test_cf");

    auto txn = db.beginTransaction();
    txn.put(cf, "rolled_back", "value");
    txn.rollback();

    txn.reset(tidesdb::IsolationLevel::ReadCommitted);
    txn.put(cf, "after_reset", "value");
    txn.commit();

    auto readTxn = db.beginTransaction();
    EXPECT_THROW((void)readTxn.get(cf, "rolled_back"), tidesdb::Exception);
    EXPECT_EQ(str(readTxn.get(cf, "after_reset")), "value");
}

TEST_F(TidesDBTest, IsolationOutsideEnumIsInvalid)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    for (int level : {99, -1})
    {
        try
        {
            (void)db.beginTransaction(static_cast<tidesdb::IsolationLevel>(level));
            FAIL() << "isolation " << level << " was accepted";
        }
        catch (const tidesdb::Exception& e)
        {
            EXPECT_EQ(e.code(), tidesdb::ErrorCode::InvalidArgs);
        }
    }

    auto txn = db.beginTransaction();
    txn.put(cf, "key", "value");
    try
    {
        txn.reset(static_cast<tidesdb::IsolationLevel>(99));
        FAIL() << "reset to isolation 99 was accepted";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::InvalidArgs);
    }
    EXPECT_EQ(txn.state(), tidesdb::TxnState::Active);
    txn.commit();

    auto check = db.beginTransaction();
    EXPECT_EQ(str(check.get(cf, "key")), "value");
}

TEST_F(TidesDBTest, BeginTransactionUsesColumnFamilyIsolation)
{
    tidesdb::TidesDB db(getConfig());
    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    cfConfig.defaultIsolationLevel = tidesdb::IsolationLevel::ReadUncommitted;
    db.createColumnFamily("test_cf", cfConfig);
    auto cf = db.getColumnFamily("test_cf");

    auto txn = db.beginTransaction(cf);
    EXPECT_EQ(txn.readSnapshot(), std::numeric_limits<std::uint64_t>::max());
    txn.put(cf, "key", "value");
    txn.commit();
}

TEST_F(TidesDBTest, SnapshotReadsPointInTime)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "key", "v1");
        txn.commit();
    }

    auto snapshot = db.createSnapshot();
    EXPECT_GT(snapshot.seq(), 0u);

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "key", "v2");
        txn.put(cf, "later", "x");
        txn.commit();
    }
    retryLocked([&] { db.flushMemtable(); });

    {
        auto txn = db.beginTransactionAtSnapshot(snapshot);
        EXPECT_EQ(str(txn.get(cf, "key")), "v1");
        EXPECT_FALSE(txn.contains(cf, "later"));
    }

    auto txn = db.beginTransaction();
    EXPECT_EQ(str(txn.get(cf, "key")), "v2");
}

TEST_F(TidesDBTest, BeginTransactionAtSeq)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "key", "v1");
        txn.commit();
    }

    // an open repeatable read transaction holds the floor under its sequence
    auto holder = db.beginTransaction(tidesdb::IsolationLevel::RepeatableRead);
    const std::uint64_t seq = holder.readSnapshot();

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "key", "v2");
        txn.commit();
    }

    EXPECT_LE(db.oldestReadableSeq(), seq);

    auto atSeq = db.beginTransactionAtSeq(seq);
    EXPECT_EQ(str(atSeq.get(cf, "key")), "v1");
}

TEST_F(TidesDBTest, TransactionTimeout)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    auto txn = db.beginTransaction();
    txn.setTimeout(1);
    txn.put(cf, "key", "value");
    // the engine checks a cached clock second, so wait for it to pass the deadline
    std::this_thread::sleep_for(std::chrono::seconds(3));
    try
    {
        txn.put(cf, "key2", "value");
        FAIL() << "an expired transaction accepted a write";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::TxnExpired);
    }

    // clearing the timeout keeps a transaction alive
    auto kept = db.beginTransaction();
    kept.setTimeout(1);
    kept.setTimeout(0);
    std::this_thread::sleep_for(std::chrono::seconds(2));
    EXPECT_NO_THROW(kept.put(cf, "key3", "value"));
    EXPECT_NO_THROW(kept.commit());
}

TEST_F(TidesDBTest, DatabaseTransactionTimeout)
{
    auto config = getConfig();
    config.txnTimeoutSeconds = 1;
    tidesdb::TidesDB db(config);
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    auto txn = db.beginTransaction();
    txn.put(cf, "key", "value");
    std::this_thread::sleep_for(std::chrono::seconds(3));
    try
    {
        txn.commit();
        FAIL() << "an expired transaction committed";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::TxnExpired);
    }
}

TEST_F(TidesDBTest, RequestAbortFromAnotherThread)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    auto txn = db.beginTransaction();
    txn.put(cf, "key", "value");

    std::thread aborter([&txn] { txn.requestAbort(); });
    aborter.join();

    try
    {
        txn.commit();
        FAIL() << "an aborted transaction committed";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::TxnAborted);
    }

    auto check = db.beginTransaction();
    EXPECT_FALSE(check.contains(cf, "key"));
}

TEST_F(TidesDBTest, TransactionState)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    auto committed = db.beginTransaction();
    EXPECT_EQ(committed.state(), tidesdb::TxnState::Active);
    committed.put(cf, "key", "value");
    committed.commit();
    EXPECT_EQ(committed.state(), tidesdb::TxnState::Committed);

    auto aborted = db.beginTransaction();
    aborted.put(cf, "key", "value");
    aborted.rollback();
    EXPECT_EQ(aborted.state(), tidesdb::TxnState::Aborted);
}

TEST_F(TidesDBTest, TwoPhaseCommit)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    auto txn = db.beginTransaction();
    txn.put(cf, "committed", "value");
    txn.prepare("xid-commit");
    EXPECT_EQ(txn.state(), tidesdb::TxnState::Prepared);

    {
        auto reader = db.beginTransaction();
        EXPECT_FALSE(reader.contains(cf, "committed"));
    }

    txn.commitPrepared();
    EXPECT_EQ(txn.state(), tidesdb::TxnState::Committed);

    auto rolledBack = db.beginTransaction();
    rolledBack.put(cf, "rolled_back", "value");
    rolledBack.prepare(std::vector<std::uint8_t>{'x', 'i', 'd', 0x00, 0x01});
    rolledBack.rollbackPrepared();
    EXPECT_EQ(rolledBack.state(), tidesdb::TxnState::Aborted);

    auto reader = db.beginTransaction();
    EXPECT_TRUE(reader.contains(cf, "committed"));
    EXPECT_FALSE(reader.contains(cf, "rolled_back"));

    // phase two is only valid on a prepared transaction
    auto notPrepared = db.beginTransaction();
    try
    {
        notPrepared.commitPrepared();
        FAIL() << "phase two ran on a transaction that never prepared";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::InvalidArgs);
    }
}

TEST_F(TidesDBTest, RecoverPreparedAfterReopen)
{
    const std::string xid = "in-doubt";
    {
        tidesdb::TidesDB db(getConfig());
        db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
        auto cf = db.getColumnFamily("test_cf");
        EXPECT_TRUE(db.recoverPrepared().empty());

        auto txn = db.beginTransaction();
        txn.put(cf, "pending", "value");
        txn.prepare(xid);
        // the handle is released without a decision, leaving the transaction in doubt
    }

    {
        tidesdb::TidesDB db(getConfig());
        auto cf = db.getColumnFamily("test_cf");
        auto prepared = db.recoverPrepared();
        ASSERT_EQ(prepared.size(), 1u);
        EXPECT_EQ(str(prepared[0].xid), xid);
        EXPECT_EQ(prepared[0].txn.state(), tidesdb::TxnState::Prepared);

        {
            auto reader = db.beginTransaction();
            EXPECT_FALSE(reader.contains(cf, "pending"));
        }

        prepared[0].txn.commitPrepared();

        auto reader = db.beginTransaction();
        EXPECT_EQ(str(reader.get(cf, "pending")), "value");
    }

    tidesdb::TidesDB db(getConfig());
    EXPECT_TRUE(db.recoverPrepared().empty());
}

TEST_F(TidesDBTest, SyncWal)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("test_cf", cfConfig);
    auto cf = db.getColumnFamily("test_cf");

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "sync_key", "sync_value");
        txn.commit();
    }

    ASSERT_NO_THROW(db.syncWal());

    auto txn = db.beginTransaction();
    EXPECT_EQ(str(txn.get(cf, "sync_key")), "sync_value");
}

TEST_F(TidesDBTest, SyncWalWithIntervalMode)
{
    auto config = getConfig();
    config.memtableSyncMode = tidesdb::SyncMode::Interval;
    config.memtableSyncIntervalUs = 100000;
    tidesdb::TidesDB db(config);

    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");
    putKeys(db, cf, "k", 5);

    ASSERT_NO_THROW(db.syncWal());
}

TEST_F(TidesDBTest, GetDbStats)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    db.createColumnFamily("cf1", cfConfig);
    db.createColumnFamily("cf2", cfConfig);
    auto cf1 = db.getColumnFamily("cf1");
    putKeys(db, cf1, "key", 10);

    auto stats = db.getDbStats();
    EXPECT_EQ(stats.numColumnFamilies, 2);
    EXPECT_GT(stats.globalSeq, 0u);
    EXPECT_GE(stats.txnCommits, 1u);
    EXPECT_GT(stats.memtableBytes, 0u);
    EXPECT_GT(stats.userBytesWritten, 0u);
    EXPECT_GT(stats.walBytesWritten, 0u);
    EXPECT_EQ(stats.txnConflicts, 0u);

    retryLocked([&] { db.flushMemtable(); });
    auto flushed = db.getDbStats();
    EXPECT_GT(flushed.totalSstableCount, 0);
    EXPECT_GT(flushed.flushCount, 0u);
    EXPECT_GT(flushed.flushBytesWritten, 0u);
}

TEST_F(TidesDBTest, GetDbStatsEmpty)
{
    tidesdb::TidesDB db(getConfig());

    auto stats = db.getDbStats();
    EXPECT_EQ(stats.numColumnFamilies, 0);
    EXPECT_EQ(stats.totalSstableCount, 0);
    EXPECT_EQ(stats.activeTxnCount, 0);
}

TEST_F(TidesDBTest, DbStatsCountConflicts)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    auto loser = db.beginTransaction(tidesdb::IsolationLevel::Snapshot);
    {
        auto winner = db.beginTransaction();
        winner.put(cf, "k", "w");
        winner.commit();
    }
    loser.put(cf, "k", "l");
    EXPECT_THROW(loser.commit(), tidesdb::Exception);

    EXPECT_EQ(db.getDbStats().txnConflicts, 1u);
}

TEST_F(TidesDBTest, WriteAmplificationStats)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");
    putKeys(db, cf, "key", 100);
    retryLocked([&] { db.flushMemtable(); });

    auto stats = cf.getStats();
    EXPECT_GT(stats.userBytesWritten, 0u);
    EXPECT_GT(stats.walBytesWritten, 0u);
    EXPECT_GT(stats.flushBytesWritten, 0u);
    EXPECT_GT(stats.totalDataSize, 0u);
}

namespace
{

struct HookState
{
    std::mutex mutex;
    std::vector<std::string> keys;
    std::vector<std::string> values;
    std::vector<bool> deletes;
    std::vector<std::uint64_t> seqs;
    std::atomic<int> calls{0};
};

int recordingHook(const tidesdb_commit_op_t* ops, int numOps, uint64_t commitSeq, void* ctx)
{
    auto* state = static_cast<HookState*>(ctx);
    std::lock_guard<std::mutex> lock(state->mutex);
    for (int i = 0; i < numOps; ++i)
    {
        state->keys.emplace_back(reinterpret_cast<const char*>(ops[i].key), ops[i].key_size);
        state->values.emplace_back(ops[i].value ? reinterpret_cast<const char*>(ops[i].value) : "",
                                   ops[i].value_size);
        state->deletes.push_back(ops[i].is_delete != 0);
    }
    state->seqs.push_back(commitSeq);
    state->calls++;
    return 0;
}

}  // namespace

TEST_F(TidesDBTest, CommitHookBasic)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    HookState state;
    cf.setCommitHook(recordingHook, &state);

    {
        auto txn = db.beginTransaction();
        txn.put(cf, "k1", "v1");
        txn.put(cf, "k2", "v2");
        txn.commit();
    }

    EXPECT_EQ(state.calls.load(), 1);
    ASSERT_EQ(state.keys.size(), 2u);
    EXPECT_EQ(state.values[0] + state.values[1], "v1v2");
}

TEST_F(TidesDBTest, CommitHookClear)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    HookState state;
    cf.setCommitHook(recordingHook, &state);
    putKeys(db, cf, "a", 1);
    cf.clearCommitHook();
    putKeys(db, cf, "b", 1);

    EXPECT_EQ(state.calls.load(), 1);
}

TEST_F(TidesDBTest, CommitHookDeleteOps)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");
    putKeys(db, cf, "k", 1);

    HookState state;
    cf.setCommitHook(recordingHook, &state);
    {
        auto txn = db.beginTransaction();
        txn.del(cf, "k0000");
        txn.commit();
    }

    ASSERT_EQ(state.deletes.size(), 1u);
    EXPECT_TRUE(state.deletes[0]);
    EXPECT_EQ(state.keys[0], "k0000");
}

TEST_F(TidesDBTest, CommitHookRangeDeletes)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    struct Seen
    {
        std::string key;
        std::string value;
        std::string rangeEnd;
        bool isDelete;
    };
    std::vector<Seen> seen;
    cf.setCommitHook(
        [&](const std::vector<tidesdb::CommitOp>& ops, std::uint64_t)
        {
            for (const auto& op : ops)
            {
                seen.push_back({std::string(op.key), std::string(op.value),
                                std::string(op.rangeEnd), op.isDelete});
            }
            return 0;
        });

    {
        auto txn = db.beginTransaction();
        txn.deleteRange(cf, "b", std::string_view("d"));
        txn.commit();
    }
    {
        auto txn = db.beginTransaction();
        txn.deletePrefix(cf, "user:");
        txn.commit();
    }
    {
        auto txn = db.beginTransaction();
        txn.put(cf, "k", "v");
        txn.del(cf, "gone");
        txn.commit();
    }

    ASSERT_EQ(seen.size(), 4u);
    EXPECT_EQ(seen[0].key, "b");
    EXPECT_EQ(seen[0].rangeEnd, "d");
    EXPECT_TRUE(seen[0].value.empty());
    EXPECT_TRUE(seen[0].isDelete);

    EXPECT_EQ(seen[1].key, "user:");
    EXPECT_EQ(seen[1].rangeEnd, "user;");
    EXPECT_TRUE(seen[1].isDelete);

    for (std::size_t i = 2; i < seen.size(); ++i)
    {
        EXPECT_TRUE(seen[i].rangeEnd.empty());
        if (seen[i].key == "k")
        {
            EXPECT_EQ(seen[i].value, "v");
            EXPECT_FALSE(seen[i].isDelete);
        }
        else
        {
            EXPECT_EQ(seen[i].key, "gone");
            EXPECT_TRUE(seen[i].isDelete);
        }
    }
}

TEST_F(TidesDBTest, CommitHookMonotonicSeq)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    HookState state;
    cf.setCommitHook(recordingHook, &state);
    for (int i = 0; i < 5; ++i)
    {
        putKeys(db, cf, "k" + std::to_string(i), 1);
    }

    ASSERT_EQ(state.seqs.size(), 5u);
    for (std::size_t i = 1; i < state.seqs.size(); ++i)
    {
        EXPECT_GT(state.seqs[i], state.seqs[i - 1]);
    }
}

TEST_F(TidesDBTest, CommitHookViaConfig)
{
    tidesdb::TidesDB db(getConfig());

    HookState state;
    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    cfConfig.commitHookFn = recordingHook;
    cfConfig.commitHookCtx = &state;
    db.createColumnFamily("test_cf", cfConfig);
    auto cf = db.getColumnFamily("test_cf");

    putKeys(db, cf, "k", 3);
    EXPECT_EQ(state.calls.load(), 1);
    EXPECT_EQ(state.keys.size(), 3u);
}

TEST_F(TidesDBTest, CommitHookFunction)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    db.createColumnFamily("other_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");
    auto other = db.getColumnFamily("other_cf");

    std::vector<tidesdb::CommitOp> seen;
    std::vector<std::string> keys;
    std::uint64_t lastSeq = 0;
    cf.setCommitHook(
        [&](const std::vector<tidesdb::CommitOp>& ops, std::uint64_t commitSeq)
        {
            for (const auto& op : ops)
            {
                keys.emplace_back(op.key);
                seen.push_back(op);
            }
            lastSeq = commitSeq;
            return 0;
        });

    const std::time_t before = std::time(nullptr);
    {
        auto txn = db.beginTransaction();
        txn.put(cf, "put", "value", 3600);
        txn.del(cf, "gone");
        txn.put(other, "elsewhere", "x");
        txn.commit();
    }

    ASSERT_EQ(seen.size(), 2u);
    EXPECT_GT(lastSeq, 0u);
    for (std::size_t i = 0; i < seen.size(); ++i)
    {
        if (keys[i] == "put")
        {
            EXPECT_FALSE(seen[i].isDelete);
            EXPECT_GE(seen[i].ttl, before + 3600 - kClockSlack);
        }
        else
        {
            EXPECT_EQ(keys[i], "gone");
            EXPECT_TRUE(seen[i].isDelete);
        }
    }

    // an empty function clears the hook
    cf.setCommitHook(tidesdb::CommitHook{});
    putKeys(db, cf, "after", 1);
    EXPECT_EQ(keys.size(), 2u);
}

TEST_F(TidesDBTest, CommitHookFailureDoesNotUndoCommit)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    int calls = 0;
    cf.setCommitHook(
        [&](const std::vector<tidesdb::CommitOp>&, std::uint64_t) -> int
        {
            ++calls;
            throw std::runtime_error("hook failed");
        });

    EXPECT_NO_THROW(putKeys(db, cf, "k", 1));
    EXPECT_EQ(calls, 1);

    // replacing a hook keeps working, and the replaced one is not called again
    int replaced = 0;
    cf.setCommitHook(
        [&](const std::vector<tidesdb::CommitOp>&, std::uint64_t)
        {
            ++replaced;
            return 1;
        });
    EXPECT_NO_THROW(putKeys(db, cf, "m", 1));
    EXPECT_EQ(calls, 1);
    EXPECT_EQ(replaced, 1);

    auto txn = db.beginTransaction();
    EXPECT_TRUE(txn.contains(cf, "k0000"));
    EXPECT_TRUE(txn.contains(cf, "m0000"));
}

TEST_F(TidesDBTest, TombstoneCfConfigRoundTrip)
{
    tidesdb::TidesDB db(getConfig());

    auto cfConfig = tidesdb::ColumnFamilyConfig::defaultConfig();
    cfConfig.tombstoneDensityTrigger = 0.25;
    cfConfig.tombstoneDensityMinEntries = 128;
    db.createColumnFamily("test_cf", cfConfig);

    auto stats = db.getColumnFamily("test_cf").getStats();
    EXPECT_DOUBLE_EQ(stats.config.tombstoneDensityTrigger, 0.25);
    EXPECT_EQ(stats.config.tombstoneDensityMinEntries, 128u);
}

TEST_F(TidesDBTest, TombstoneStatsAfterDeletes)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    putKeys(db, cf, "k", 20);
    retryLocked([&] { db.flushMemtable(); });
    {
        auto txn = db.beginTransaction();
        for (int i = 0; i < 10; ++i)
        {
            char key[16];
            std::snprintf(key, sizeof(key), "k%04d", i);
            txn.del(cf, key);
        }
        txn.commit();
    }
    retryLocked([&] { db.flushMemtable(); });

    auto stats = cf.getStats();
    EXPECT_GT(stats.totalTombstones, 0u);
    EXPECT_GT(stats.tombstoneRatio, 0.0);
    std::uint64_t perLevel = 0;
    for (auto count : stats.levelTombstoneCounts)
    {
        perLevel += count;
    }
    EXPECT_EQ(perLevel, stats.totalTombstones);
}

TEST_F(TidesDBTest, CompactRange)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    for (int batch = 0; batch < 3; ++batch)
    {
        putKeys(db, cf, "k", 20);
        retryLocked([&] { db.flushMemtable(); });
    }

    std::vector<std::uint8_t> start{'k', '0', '0', '0', '5'};
    std::vector<std::uint8_t> end{'k', '0', '0', '1', '5'};
    retryLocked([&] { cf.compactRange(start, end); });
    retryLocked([&]
                { cf.compactRange(std::nullopt, std::optional<std::vector<std::uint8_t>>(end)); });

    try
    {
        cf.compactRange(std::optional<std::vector<std::uint8_t>>{},
                        std::optional<std::vector<std::uint8_t>>{});
        FAIL() << "a compaction with both ends unbounded was accepted";
    }
    catch (const tidesdb::Exception& e)
    {
        EXPECT_EQ(e.code(), tidesdb::ErrorCode::InvalidArgs);
    }

    auto txn = db.beginTransaction();
    EXPECT_EQ(str(txn.get(cf, "k0010")), "value_k0010");
}

TEST_F(TidesDBTest, CompactRangeStringViewOverload)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    for (int batch = 0; batch < 2; ++batch)
    {
        putKeys(db, cf, "k", 10);
        retryLocked([&] { db.flushMemtable(); });
    }

    retryLocked(
        [&]
        {
            cf.compactRange(std::optional<std::string_view>("k0000"),
                            std::optional<std::string_view>("k0005"));
        });
    retryLocked([&] { cf.compactRange(std::optional<std::string_view>("k0005"), std::nullopt); });

    auto txn = db.beginTransaction();
    EXPECT_EQ(str(txn.get(cf, "k0007")), "value_k0007");
}

TEST_F(TidesDBTest, RaiseOpenFileLimit)
{
    const long current = tidesdb::raiseOpenFileLimit(0);
    EXPECT_GT(current, 0);
    // asking for what is already in effect leaves it there
    EXPECT_GE(tidesdb::raiseOpenFileLimit(current), current);
}

TEST_F(TidesDBTest, ErrorCodesMatchLibrary)
{
    const std::vector<std::pair<tidesdb::ErrorCode, int>> codes = {
        {tidesdb::ErrorCode::Success, TDB_SUCCESS},
        {tidesdb::ErrorCode::Memory, TDB_ERR_MEMORY},
        {tidesdb::ErrorCode::InvalidArgs, TDB_ERR_INVALID_ARGS},
        {tidesdb::ErrorCode::NotFound, TDB_ERR_NOT_FOUND},
        {tidesdb::ErrorCode::IO, TDB_ERR_IO},
        {tidesdb::ErrorCode::Corruption, TDB_ERR_CORRUPTION},
        {tidesdb::ErrorCode::Exists, TDB_ERR_EXISTS},
        {tidesdb::ErrorCode::Conflict, TDB_ERR_CONFLICT},
        {tidesdb::ErrorCode::TooLarge, TDB_ERR_TOO_LARGE},
        {tidesdb::ErrorCode::MemoryLimit, TDB_ERR_MEMORY_LIMIT},
        {tidesdb::ErrorCode::InvalidDB, TDB_ERR_INVALID_DB},
        {tidesdb::ErrorCode::Unknown, TDB_ERR_UNKNOWN},
        {tidesdb::ErrorCode::Locked, TDB_ERR_LOCKED},
        {tidesdb::ErrorCode::Readonly, TDB_ERR_READONLY},
        {tidesdb::ErrorCode::TxnExpired, TDB_ERR_TXN_EXPIRED},
        {tidesdb::ErrorCode::NoSpace, TDB_ERR_NO_SPACE},
        {tidesdb::ErrorCode::TxnAborted, TDB_ERR_TXN_ABORTED},
        {tidesdb::ErrorCode::TooOld, TDB_ERR_TOO_OLD},
        {tidesdb::ErrorCode::RootExecution, TDB_ERR_ROOT_EXECUTION}};

    // every code from success through root execution, with nothing skipped
    ASSERT_EQ(codes.size(), static_cast<std::size_t>(1 - TDB_ERR_ROOT_EXECUTION));
    for (std::size_t i = 0; i < codes.size(); ++i)
    {
        EXPECT_EQ(static_cast<int>(codes[i].first), codes[i].second);
        EXPECT_EQ(codes[i].second, -static_cast<int>(i));
        EXPECT_STREQ(tidesdb::strerror(codes[i].first), tidesdb_strerror(codes[i].second));
        EXPECT_EQ(tidesdb::Exception::errorMessage(codes[i].second),
                  std::string(tidesdb_strerror(codes[i].second)));
    }
    EXPECT_STRNE(tidesdb::strerror(tidesdb::ErrorCode::RootExecution),
                 tidesdb::strerror(tidesdb::ErrorCode::Unknown));
}

TEST_F(TidesDBTest, ExceptionMessageCarriesCode)
{
    tidesdb::TidesDB db(getConfig());
    try
    {
        db.dropColumnFamily("missing");
        FAIL() << "dropping a missing column family succeeded";
    }
    catch (const tidesdb::Exception& e)
    {
        const std::string message = e.what();
        EXPECT_NE(message.find("failed to drop column family"), std::string::npos);
        EXPECT_NE(message.find(tidesdb_strerror(TDB_ERR_NOT_FOUND)), std::string::npos);
        EXPECT_FALSE(e.isConflict());
        EXPECT_FALSE(e.isLocked());
    }
}

TEST_F(TidesDBTest, ConcurrentWriters)
{
    tidesdb::TidesDB db(getConfig());
    db.createColumnFamily("test_cf", tidesdb::ColumnFamilyConfig::defaultConfig());
    auto cf = db.getColumnFamily("test_cf");

    constexpr int kThreads = 4;
    constexpr int kKeys = 50;
    std::vector<std::thread> threads;
    std::atomic<int> failures{0};
    for (int t = 0; t < kThreads; ++t)
    {
        threads.emplace_back(
            [&, t]
            {
                try
                {
                    for (int i = 0; i < kKeys; ++i)
                    {
                        auto txn = db.beginTransaction();
                        txn.put(cf, "t" + std::to_string(t) + "_" + std::to_string(i), "v");
                        txn.commit();
                    }
                }
                catch (...)
                {
                    failures++;
                }
            });
    }
    for (auto& thread : threads)
    {
        thread.join();
    }
    EXPECT_EQ(failures.load(), 0);

    auto txn = db.beginTransaction();
    auto iter = txn.newIterator(cf);
    iter.seekToFirst();
    int count = 0;
    while (iter.valid())
    {
        ++count;
        iter.next();
    }
    EXPECT_EQ(count, kThreads * kKeys);
}
