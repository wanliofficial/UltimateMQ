// Standalone harness for Kafka::PartitionLog (no gtest in this environment).
// Exercises append/read/truncate/deleteBefore/reopen/rollback/torn-tail/
// index-rebuild behaviour and exit(1) on the first failure.
#include "KafkaLog.h"
#include "KafkaWire.h"

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <string>
#include <sys/stat.h>
#include <unistd.h>
#include <vector>

using namespace Kafka;

static int g_failures = 0;

#define CHECK(cond)                                                          \
    do {                                                                     \
        if (!(cond)) {                                                       \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                    \
        }                                                                    \
    } while (0)

#define CHECK_EQ(a, b)                                                       \
    do {                                                                     \
        long long va = (long long)(a), vb = (long long)(b);                  \
        if (va != vb) {                                                      \
            std::fprintf(stderr, "FAIL %s:%d: %s=%lld != %s=%lld\n", __FILE__, \
                         __LINE__, #a, va, #b, vb);                          \
            ++g_failures;                                                    \
        }                                                                    \
    } while (0)

static std::string g_root = "/tmp/opencode/logtest";

static Record makeRecord(int64_t offset, const std::string& payload) {
    Record record;
    record.offset = offset;
    record.timestamp = 1700000000000LL + offset * 10;
    record.value = std::vector<uint8_t>(payload.begin(), payload.end());
    return record;
}

static void cleanRoot() {
    std::string cmd = "rm -rf " + g_root;
    if (std::system(cmd.c_str()) != 0) { /* ignore */ }
}

static void testAppendRead() {
    cleanRoot();
    PartitionLog log;
    std::string error;
    auto status = log.open(g_root, "t1", 0, 0, 0, 1024 * 1024, &error);
    CHECK(status == PartitionLog::Status::OK);

    for (int i = 0; i < 100; ++i) {
        Record record = makeRecord(i, "payload-" + std::to_string(i));
        status = log.append(record, &error);
        CHECK(status == PartitionLog::Status::OK);
    }
    CHECK_EQ(log.nextOffset(), 100);
    CHECK_EQ(log.lastOffset(), 99);

    std::vector<Record> out;
    status = log.read(0, 100, 1 << 20, out, &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK_EQ(out.size(), 100);
    for (size_t i = 0; i < out.size(); ++i) {
        CHECK_EQ(out[i].offset, (long long)i);
        std::string expected = "payload-" + std::to_string(i);
        CHECK(out[i].value.has_value());
        CHECK(std::string(out[i].value->begin(), out[i].value->end()) == expected);
    }

    // Partial read from the middle.
    out.clear();
    status = log.read(40, 50, 1 << 20, out, &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK_EQ(out.size(), 10);
    CHECK_EQ(out.front().offset, 40);
    CHECK_EQ(out.back().offset, 49);
}

static void testReopen() {
    cleanRoot();
    std::string error;
    {
        PartitionLog log;
        auto status = log.open(g_root, "t2", 0, 0, 0, 1024 * 1024, &error);
        CHECK(status == PartitionLog::Status::OK);
        for (int i = 0; i < 64; ++i) {
            Record record = makeRecord(i, "v" + std::to_string(i));
            CHECK(log.append(record, &error) == PartitionLog::Status::OK);
        }
        CHECK(log.sync(&error) == PartitionLog::Status::OK);
    }
    {
        PartitionLog log;
        auto status = log.open(g_root, "t2", 0, 0, 64, 1024 * 1024, &error);
        CHECK(status == PartitionLog::Status::OK);
        CHECK_EQ(log.nextOffset(), 64);
        std::vector<Record> out;
        status = log.read(0, 64, 1 << 20, out, &error);
        CHECK(status == PartitionLog::Status::OK);
        CHECK_EQ(out.size(), 64);
        CHECK_EQ(out[37].offset, 37);
        CHECK(std::string(out[37].value->begin(), out[37].value->end()) == "v37");
    }
}

static void testSegments() {
    cleanRoot();
    std::string error;
    PartitionLog log;
    // Tiny segments so each holds a handful of records.
    auto status = log.open(g_root, "t3", 0, 0, 0, 1024, &error);
    CHECK(status == PartitionLog::Status::OK);
    for (int i = 0; i < 200; ++i) {
        Record record = makeRecord(i, std::string(400, 'x'));
        CHECK(log.append(record, &error) == PartitionLog::Status::OK);
    }
    CHECK_EQ(log.nextOffset(), 200);
    std::vector<Record> out;
    status = log.read(0, 200, 1 << 20, out, &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK_EQ(out.size(), 200);
    for (size_t i = 0; i < out.size(); ++i) {
        CHECK_EQ(out[i].offset, (long long)i);
        CHECK_EQ(out[i].value->size(), 400);
    }
}

static void testTruncateTo() {
    cleanRoot();
    std::string error;
    PartitionLog log;
    auto status = log.open(g_root, "t4", 0, 0, 0, 512, &error);
    CHECK(status == PartitionLog::Status::OK);
    for (int i = 0; i < 150; ++i) {
        CHECK(log.append(makeRecord(i, std::string(200, 'y')), &error) == PartitionLog::Status::OK);
    }
    CHECK_EQ(log.nextOffset(), 150);
    status = log.truncateTo(60, &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK_EQ(log.nextOffset(), 60);
    std::vector<Record> out;
    status = log.read(0, 1000, 1 << 20, out, &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK_EQ(out.size(), 60);
    CHECK_EQ(out.back().offset, 59);

    // The log must be appendable again at the truncated end.
    status = log.append(makeRecord(60, "after-truncate"), &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK_EQ(log.nextOffset(), 61);
    out.clear();
    status = log.read(59, 61, 1 << 20, out, &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK_EQ(out.size(), 2);
    CHECK(std::string(out[1].value->begin(), out[1].value->end()) == "after-truncate");

    // Reopen and confirm the truncation stuck.
    {
        PartitionLog reopened;
        status = reopened.open(g_root, "t4", 0, 0, 61, 512, &error);
        CHECK(status == PartitionLog::Status::OK);
        out.clear();
        status = reopened.read(0, 61, 1 << 20, out, &error);
        CHECK(status == PartitionLog::Status::OK);
        CHECK_EQ(out.size(), 61);
    }
}

static void testDeleteBefore() {
    cleanRoot();
    std::string error;
    PartitionLog log;
    auto status = log.open(g_root, "t5", 0, 0, 0, 512, &error);
    CHECK(status == PartitionLog::Status::OK);
    for (int i = 0; i < 200; ++i) {
        CHECK(log.append(makeRecord(i, std::string(200, 'z')), &error) == PartitionLog::Status::OK);
    }
    status = log.deleteBefore(120, &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK(log.logStartOffset() >= 100);  // whole segments dropped
    CHECK(log.logStartOffset() <= 120);
    std::vector<Record> out;
    status = log.read(0, 200, 1 << 20, out, &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK_EQ(out.front().offset, log.logStartOffset());
    CHECK_EQ(out.back().offset, 199);
    CHECK(out.size() == 200u - static_cast<size_t>(log.logStartOffset()));
}

static void testMidSegmentDelete() {
    cleanRoot();
    std::string error;
    PartitionLog log;
    // One large segment, so the delete has to roll a new segment mid-file.
    auto status = log.open(g_root, "t5b", 0, 0, 0, 64 * 1024 * 1024, &error);
    CHECK(status == PartitionLog::Status::OK);
    for (int i = 0; i < 3000; ++i) {
        CHECK(log.append(makeRecord(i, std::string(600, 'q')), &error) == PartitionLog::Status::OK);
    }
    const int64_t sizeBefore = log.bytes();
    status = log.deleteBefore(2900, &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK_EQ(log.logStartOffset(), 2900);
    CHECK_EQ(log.nextOffset(), 3000);
    // The dead prefix must actually be reclaimed from disk.
    CHECK(log.bytes() * 4 < sizeBefore);
    std::vector<Record> out;
    status = log.read(0, 3000, 1 << 22, out, &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK_EQ(out.size(), 100);
    CHECK_EQ(out.front().offset, 2900);
    CHECK_EQ(out.back().offset, 2999);
    // Surviving records stay intact across a reopen.
    {
        PartitionLog reopened;
        status = reopened.open(g_root, "t5b", 0, 2900, 3000, 64 * 1024 * 1024, &error);
        CHECK(status == PartitionLog::Status::OK);
        out.clear();
        status = reopened.read(2900, 3000, 1 << 22, out, &error);
        CHECK(status == PartitionLog::Status::OK);
        CHECK_EQ(out.size(), 100);
        CHECK_EQ(out.front().offset, 2900);
    }
    // Deleting everything keeps an empty, appendable log at the new start.
    status = log.deleteBefore(3000, &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK_EQ(log.logStartOffset(), 3000);
    CHECK_EQ(log.nextOffset(), 3000);
    CHECK(log.append(makeRecord(3000, "fresh"), &error) == PartitionLog::Status::OK);
}

static void testRollback() {
    cleanRoot();
    std::string error;
    PartitionLog log;
    auto status = log.open(g_root, "t6", 0, 0, 0, 1024 * 1024, &error);
    CHECK(status == PartitionLog::Status::OK);
    for (int i = 0; i < 50; ++i) {
        CHECK(log.append(makeRecord(i, "r" + std::to_string(i)), &error) == PartitionLog::Status::OK);
    }
    auto checkpoint = log.checkpoint();
    for (int i = 50; i < 80; ++i) {
        CHECK(log.append(makeRecord(i, "txn" + std::to_string(i)), &error) == PartitionLog::Status::OK);
    }
    log.rollback(checkpoint, 50);
    CHECK_EQ(log.nextOffset(), 50);
    std::vector<Record> out;
    status = log.read(0, 1000, 1 << 20, out, &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK_EQ(out.size(), 50);
    // Rolled-back log still appends cleanly.
    CHECK(log.append(makeRecord(50, "next"), &error) == PartitionLog::Status::OK);
}

static void testTornTail() {
    cleanRoot();
    std::string error;
    int64_t committed = 0;
    {
        PartitionLog log;
        auto status = log.open(g_root, "t7", 0, 0, 0, 1024 * 1024, &error);
        CHECK(status == PartitionLog::Status::OK);
        for (int i = 0; i < 40; ++i) {
            CHECK(log.append(makeRecord(i, std::string(100, 'a')), &error) == PartitionLog::Status::OK);
        }
        CHECK(log.sync(&error) == PartitionLog::Status::OK);
        committed = log.nextOffset();
    }
    // Simulate a crash mid-append: append garbage to the segment file.
    std::string path = g_root + "/t7/0/00000000000000000000.log";
    int fd = ::open(path.c_str(), O_WRONLY | O_APPEND);
    CHECK(fd >= 0);
    const char junk[] = "\x00\x00\x00\x64\xde\xad\xbe\xefpartial-record";
    CHECK(::write(fd, junk, sizeof(junk) - 1) == static_cast<ssize_t>(sizeof(junk) - 1));
    ::close(fd);

    PartitionLog log;
    auto status = log.open(g_root, "t7", 0, 0, committed, 1024 * 1024, &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK_EQ(log.nextOffset(), committed);
    std::vector<Record> out;
    status = log.read(0, committed, 1 << 20, out, &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK_EQ(out.size(), committed);
    // And the truncated tail must accept a new record.
    CHECK(log.append(makeRecord(committed, "post"), &error) == PartitionLog::Status::OK);

    // Reopen once more to prove durability of the repair.
    {
        PartitionLog again;
        status = again.open(g_root, "t7", 0, 0, committed + 1, 1024 * 1024, &error);
        CHECK(status == PartitionLog::Status::OK);
        out.clear();
        status = again.read(0, committed + 1, 1 << 20, out, &error);
        CHECK(status == PartitionLog::Status::OK);
        CHECK_EQ(out.size(), committed + 1);
    }
}

static void testIndexPersistence() {
    cleanRoot();
    std::string error;
    {
        PartitionLog log;
        CHECK(log.open(g_root, "t8b", 0, 0, 0, 64 * 1024 * 1024, &error) ==
              PartitionLog::Status::OK);
        for (int i = 0; i < 400; ++i) {
            CHECK(log.append(makeRecord(i, std::string(4000, 'i')), &error) ==
                  PartitionLog::Status::OK);
        }
        CHECK(log.sync(&error) == PartitionLog::Status::OK);
    }
    const std::string index = g_root + "/t8b/0/00000000000000000000.index";
    const std::string timeIndex = g_root + "/t8b/0/00000000000000000000.timeindex";
    // Both sparse indexes must have been persisted and hold real entries.
    CHECK(::access(index.c_str(), F_OK) == 0);
    CHECK(::access(timeIndex.c_str(), F_OK) == 0);
    struct stat info {};
    CHECK(::stat(index.c_str(), &info) == 0 && info.st_size > 16);
    CHECK(::stat(timeIndex.c_str(), &info) == 0 && info.st_size > 16);

    {
        // A reopen should accept the persisted index and still read correctly.
        PartitionLog log;
        CHECK(log.open(g_root, "t8b", 0, 0, 400, 64 * 1024 * 1024, &error) ==
              PartitionLog::Status::OK);
        std::vector<Record> out;
        CHECK(log.read(350, 400, 1 << 24, out, &error) == PartitionLog::Status::OK);
        CHECK_EQ(out.size(), 50);
        CHECK_EQ(out.front().offset, 350);
    }

    // A corrupt index must be detected and rebuilt, never trusted blindly.
    {
        const int fd = ::open(index.c_str(), O_WRONLY | O_TRUNC);
        CHECK(fd >= 0);
        const char junk[] = "garbage-index-content";
        CHECK(::write(fd, junk, sizeof(junk) - 1) == static_cast<ssize_t>(sizeof(junk) - 1));
        ::close(fd);
    }
    {
        PartitionLog log;
        CHECK(log.open(g_root, "t8b", 0, 0, 400, 64 * 1024 * 1024, &error) ==
              PartitionLog::Status::OK);
        std::vector<Record> out;
        CHECK(log.read(0, 400, 1 << 24, out, &error) == PartitionLog::Status::OK);
        CHECK_EQ(out.size(), 400);
        CHECK_EQ(out.back().offset, 399);
    }
}

static void testTimestampLookup() {
    cleanRoot();
    std::string error;
    PartitionLog log;
    auto status = log.open(g_root, "t8", 0, 0, 0, 1024 * 1024, &error);
    CHECK(status == PartitionLog::Status::OK);
    for (int i = 0; i < 300; ++i) {
        CHECK(log.append(makeRecord(i, std::string(64, 't')), &error) == PartitionLog::Status::OK);
    }
    int64_t result = -1;
    status = log.offsetForTimestamp(1700000000000LL + 100 * 10, 300, result, &error);
    CHECK(status == PartitionLog::Status::OK);
    CHECK(result >= 0 && result <= 300);
}

static void testUncommittedTailDropped() {
    cleanRoot();
    std::string error;
    {
        PartitionLog log;
        CHECK(log.open(g_root, "t9", 0, 0, 0, 1024 * 1024, &error) ==
              PartitionLog::Status::OK);
        for (int i = 0; i < 30; ++i) {
            CHECK(log.append(makeRecord(i, "c" + std::to_string(i)), &error) ==
                  PartitionLog::Status::OK);
        }
        CHECK(log.sync(&error) == PartitionLog::Status::OK);
    }
    // Reopen believing only 20 records were committed: the extra 10 must go.
    PartitionLog log;
    CHECK(log.open(g_root, "t9", 0, 0, 20, 1024 * 1024, &error) ==
          PartitionLog::Status::OK);
    CHECK_EQ(log.nextOffset(), 20);
    std::vector<Record> out;
    CHECK(log.read(0, 100, 1 << 20, out, &error) == PartitionLog::Status::OK);
    CHECK_EQ(out.size(), 20);
}

static void testLargeValues() {
    cleanRoot();
    std::string error;
    PartitionLog log;
    CHECK(log.open(g_root, "t10", 0, 0, 0, 4 * 1024 * 1024, &error) ==
          PartitionLog::Status::OK);
    std::string big(200 * 1024, 'B');
    for (int i = 0; i < 10; ++i) {
        CHECK(log.append(makeRecord(i, big), &error) == PartitionLog::Status::OK);
    }
    std::vector<Record> out;
    CHECK(log.read(0, 10, 1 << 20, out, &error) == PartitionLog::Status::OK);
    // maxBytes caps the batch, but at least one record is returned.
    CHECK(out.size() >= 1);
    CHECK(out.size() <= 10);
    CHECK_EQ(out[0].value->size(), big.size());
}

static void testRemoveAll() {
    cleanRoot();
    std::string error;
    {
        PartitionLog log;
        CHECK(log.open(g_root, "t11", 0, 0, 0, 1024, &error) == PartitionLog::Status::OK);
        for (int i = 0; i < 20; ++i) {
            CHECK(log.append(makeRecord(i, "d"), &error) == PartitionLog::Status::OK);
        }
        CHECK(log.removeAll(&error) == PartitionLog::Status::OK);
    }
    CHECK(::access((g_root + "/t11/0").c_str(), F_OK) != 0);
}

static Record makeKeyedRecord(int64_t offset, const std::string& key, const std::string& value,
                              int64_t timestamp) {
    Record record = makeRecord(offset, value);
    record.key = std::vector<uint8_t>(key.begin(), key.end());
    record.timestamp = timestamp;
    return record;
}

static std::string recordKey(const Record& record) {
    if (!record.key) return {};
    return std::string(record.key->begin(), record.key->end());
}

static std::string recordValue(const Record& record) {
    if (!record.value) return {};
    return std::string(record.value->begin(), record.value->end());
}

// Compaction must drop superseded keys from sealed segments while leaving the
// active segment alone, and reads must cope with the resulting offset gaps.
static void testCompaction() {
    cleanRoot();
    std::string error;
    PartitionLog log;
    CHECK(log.open(g_root, "c1", 0, 0, 0, 1024, &error) == PartitionLog::Status::OK);
    const std::string payload(200, 'p');
    for (int i = 0; i < 40; ++i) {
        CHECK(log.append(makeKeyedRecord(i, "k" + std::to_string(i % 4), payload,
                                         1700000000000LL + i),
                        &error) == PartitionLog::Status::OK);
    }
    CHECK_EQ(log.nextOffset(), 40);
    CHECK(log.compact(-1, &error) == PartitionLog::Status::OK);
    // Every sealed record is superseded by the active segment's records.
    std::vector<Record> out;
    CHECK(log.read(0, 40, 1 << 20, out, &error) == PartitionLog::Status::OK);
    CHECK_EQ(out.size(), 5);
    CHECK_EQ(out.front().offset, 35);
    CHECK_EQ(out.back().offset, 39);
    // A read that only covers a dropped offset range returns nothing.
    out.clear();
    CHECK(log.read(0, 35, 1 << 20, out, &error) == PartitionLog::Status::OK);
    CHECK(out.empty());
    // A read inside the gap still finds the next surviving record.
    out.clear();
    CHECK(log.read(37, 40, 1 << 20, out, &error) == PartitionLog::Status::OK);
    CHECK_EQ(out.size(), 3);
    CHECK_EQ(out.front().offset, 37);

    // Seal the active segment by appending more versions of the same keys.
    for (int i = 40; i < 48; ++i) {
        CHECK(log.append(makeKeyedRecord(i, "k" + std::to_string(i % 4), payload,
                                         1700000000000LL + i),
                        &error) == PartitionLog::Status::OK);
    }
    CHECK(log.compact(-1, &error) == PartitionLog::Status::OK);
    out.clear();
    CHECK(log.read(0, 48, 1 << 20, out, &error) == PartitionLog::Status::OK);
    // One live record per key: the newest version, in the active segment.
    CHECK_EQ(out.size(), 4);
    CHECK_EQ(out.front().offset, 44);
    CHECK_EQ(out.back().offset, 47);
    for (const Record& record : out) {
        CHECK(recordValue(record) == payload);
        CHECK_EQ(recordKey(record).size(), 2);
    }
    CHECK_EQ(log.nextOffset(), 48);

    // Appending after compaction resumes at nextOffset and is readable.
    CHECK(log.append(makeKeyedRecord(48, "new", "fresh", 1700000000000LL + 48), &error) ==
          PartitionLog::Status::OK);
    out.clear();
    CHECK(log.read(48, 49, 1 << 20, out, &error) == PartitionLog::Status::OK);
    CHECK_EQ(out.size(), 1);
    CHECK_EQ(out.front().offset, 48);
    CHECK(recordKey(out.front()) == "new");
    CHECK(recordValue(out.front()) == "fresh");

    // Reopen through the metadata snapshot: gaps and indexes must survive.
    {
        PartitionLog reopened;
        CHECK(reopened.open(g_root, "c1", 0, 0, 49, 1024, &error) == PartitionLog::Status::OK);
        out.clear();
        CHECK(reopened.read(0, 49, 1 << 20, out, &error) == PartitionLog::Status::OK);
        CHECK_EQ(out.size(), 5);
        CHECK_EQ(out.front().offset, 44);
        CHECK_EQ(out.back().offset, 48);
        for (const Record& record : out) {
            CHECK(record.offset == 44 || record.offset == 45 || record.offset == 46 ||
                  record.offset == 47 || record.offset == 48);
        }
    }
}

// Tombstones are kept only while delete.retention.ms has not elapsed, and
// null-key records are never compacted away.
static void testCompactionTombstones() {
    cleanRoot();
    std::string error;
    const std::string payload(300, 't');
    const int64_t now = 1700000000000LL;

    auto build = [&](const std::string& topic, bool nullKey) {
        PartitionLog log;
        CHECK(log.open(g_root, topic, 0, 0, 0, 1024, &error) == PartitionLog::Status::OK);
        for (int i = 0; i < 30; ++i) {
            CHECK(log.append(makeKeyedRecord(i, "tomb", payload, now - 1000 + i), &error) ==
                  PartitionLog::Status::OK);
        }
        // The tombstone that supersedes all previous values.
        Record tombstone = makeKeyedRecord(30, "tomb", "", now);
        tombstone.value = std::nullopt;
        CHECK(log.append(tombstone, &error) == PartitionLog::Status::OK);
        // Push the tombstone out of the active segment.
        for (int i = 31; i < 60; ++i) {
            if (nullKey) {
                CHECK(log.append(makeRecord(i, std::string(300, 'n')), &error) ==
                      PartitionLog::Status::OK);
            } else {
                CHECK(log.append(makeKeyedRecord(i, "filler" + std::to_string(i), payload,
                                                  now - 500 + i),
                                &error) == PartitionLog::Status::OK);
            }
        }
        return log;
    };

    {
        PartitionLog log = build("c2", false);
        // delete.retention.ms = 0 => the (old enough) tombstone is dropped.
        CHECK(log.compact(0, &error) == PartitionLog::Status::OK);
        std::vector<Record> out;
        CHECK(log.read(0, 60, 1 << 20, out, &error) == PartitionLog::Status::OK);
        for (const Record& record : out) {
            CHECK(recordKey(record) != "tomb");
        }
        CHECK_EQ(log.nextOffset(), 60);
    }
    {
        PartitionLog log = build("c3", false);
        // A long delete.retention.ms keeps the tombstone as the key's last record.
        CHECK(log.compact(1000LL * 1000 * 1000 * 1000, &error) == PartitionLog::Status::OK);
        std::vector<Record> out;
        CHECK(log.read(0, 60, 1 << 20, out, &error) == PartitionLog::Status::OK);
        bool sawTombstone = false;
        for (const Record& record : out) {
            if (recordKey(record) == "tomb") {
                sawTombstone = true;
                CHECK(!record.value.has_value());
                CHECK_EQ(record.offset, 30);
            }
        }
        CHECK(sawTombstone);
    }
    {
        PartitionLog log = build("c4", true);
        CHECK(log.compact(0, &error) == PartitionLog::Status::OK);
        std::vector<Record> out;
        CHECK(log.read(0, 60, 1 << 20, out, &error) == PartitionLog::Status::OK);
        size_t nullKeyed = 0;
        for (const Record& record : out) {
            if (!record.key) ++nullKeyed;
            CHECK(recordKey(record) != "tomb");
        }
        // All 29 null-key filler records live in sealed segments and are kept.
        CHECK_EQ(nullKeyed, 29);
    }
}

// Sparse indexes must persist incrementally: appends between flushes extend the
// existing files rather than rewriting them, and the result must still load.
static void testIncrementalIndex() {
    cleanRoot();
    std::string error;
    {
        PartitionLog log;
        CHECK(log.open(g_root, "t12", 0, 0, 0, 512, &error) == PartitionLog::Status::OK);
        for (int i = 0; i < 4000; ++i) {
            CHECK(log.append(makeKeyedRecord(i, "k", std::string(50, 'x'),
                                             1700000000000LL),
                             &error) == PartitionLog::Status::OK);
            if (i % 64 == 0) CHECK(log.sync(&error) == PartitionLog::Status::OK);
        }
        CHECK(log.sync(&error) == PartitionLog::Status::OK);
    }
    const std::string dir = g_root + "/t12/0/";
    struct stat info {};
    for (const char* name : {"00000000000000000000.index",
                             "00000000000000000000.timeindex"}) {
        CHECK(::stat((dir + name).c_str(), &info) == 0 && info.st_size > 8);
    }
    // A reopen must accept the incrementally grown indexes and read every record.
    {
        PartitionLog reopened;
        CHECK(reopened.open(g_root, "t12", 0, 0, 4000, 512, &error) == PartitionLog::Status::OK);
        std::vector<Record> out;
        CHECK(reopened.read(0, 4000, 1 << 24, out, &error) == PartitionLog::Status::OK);
        CHECK_EQ(out.size(), 4000u);
        CHECK_EQ(out.front().offset, 0);
        CHECK_EQ(out.back().offset, 3999);
    }
    // A reopen after a crash (only the flushed prefix committed) must also read
    // cleanly through the same indexes.
    {
        PartitionLog partial;
        CHECK(partial.open(g_root, "t12", 0, 0, 1000, 512, &error) == PartitionLog::Status::OK);
        std::vector<Record> out;
        CHECK(partial.read(0, 1000, 1 << 20, out, &error) == PartitionLog::Status::OK);
        CHECK_EQ(out.size(), 1000u);
        CHECK_EQ(out.back().offset, 999);
    }
}

int main() {
    testAppendRead();
    testReopen();
    testSegments();
    testTruncateTo();
    testDeleteBefore();
    testMidSegmentDelete();
    testRollback();
    testTornTail();
    testIndexPersistence();
    testTimestampLookup();
    testUncommittedTailDropped();
    testLargeValues();
    testRemoveAll();
    testCompaction();
    testCompactionTombstones();
    testIncrementalIndex();

    if (g_failures != 0) {
        std::fprintf(stderr, "\n%d check(s) failed\n", g_failures);
        return 1;
    }
    std::fprintf(stderr, "KafkaLog harness: all checks passed\n");
    return 0;
}
