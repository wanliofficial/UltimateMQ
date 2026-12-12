#ifndef KAFKA_LOG_H
#define KAFKA_LOG_H

#include "KafkaWire.h"
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace Kafka {

struct RecordHeader {
    std::string key;
    std::vector<uint8_t> value;
};

struct Record {
    int64_t offset = 0;
    int64_t timestamp = 0;
    std::optional<std::vector<uint8_t>> key;
    std::optional<std::vector<uint8_t>> value;
    std::vector<RecordHeader> headers;
    int64_t producerID = -1;
    int16_t producerEpoch = -1;
    int32_t sequence = -1;
    bool transactional = false;
    bool control = false;
    bool controlCommit = false;
    std::string transactionalID;
};

// Approximate in-memory footprint of a record, used for size accounting.
size_t recordBytes(const Record& record);
void writeLogRecord(Writer& writer, const Record& record);
Record readLogRecord(Reader& reader);

// Append-only, segmented log for a single topic partition.
//
// Layout (mirrors Kafka's physical layout):
//   <root>/<topic>/<partition>/<baseOffset>.log        framed records
//   <root>/<topic>/<partition>/<baseOffset>.index      sparse offset -> position
//   <root>/<topic>/<partition>/<baseOffset>.timeindex  sparse timestamp -> offset
//
// Reads are served from the files (the page cache is the cache), so the broker
// no longer has to hold a partition in memory. Records are framed as
// [int32 length][int32 crc32c][payload] and the index files are advisory: they
// are rebuilt from the data whenever they are missing or inconsistent.
//
// Each frame carries its own offset, so compacted logs may have offset gaps
// without breaking reads or index lookups.
class PartitionLog {
public:
    enum class Status { OK, MISSING, CORRUPT, IO_ERROR };

    PartitionLog();
    ~PartitionLog();
    PartitionLog(PartitionLog&&) noexcept;
    PartitionLog& operator=(PartitionLog&&) noexcept;
    PartitionLog(const PartitionLog&) = delete;
    PartitionLog& operator=(const PartitionLog&) = delete;

    // Opens or creates the partition directory and reconciles the on-disk tail
    // with the offsets recorded in the metadata snapshot. `nextOffset` is the
    // committed end of the log; trailing records beyond it are discarded.
    // Opens (or creates) a partition log. When `deriveOffsets` is true the
    // per-partition offsets are recovered from the segment files themselves
    // instead of trusting the checkpoint handed in — the path taken when the
    // offset checkpoint is missing or torn, mirroring how Kafka rebuilds its
    // recovery point by scanning the log.
    Status open(const std::string& root, const std::string& topic, int32_t partition,
                int64_t logStartOffset, int64_t nextOffset, int64_t segmentBytes,
                std::string* error, bool deriveOffsets = false);

    // Appends a record whose offset must equal nextOffset().
    Status append(const Record& record, std::string* error);
    // Makes every append so far durable (data and index files).
    Status sync(std::string* error);

    struct Checkpoint {
        int64_t nextOffset = 0;
        int64_t bytes = 0;
        int64_t segmentSize = 0;
        size_t indexEntries = 0;
        size_t timeEntries = 0;
    };
    Checkpoint checkpoint() const;
    void rollback(const Checkpoint& checkpoint, int64_t nextOffset);

    // Drops every record at or after `offset` (transaction rollback, repair).
    Status truncateTo(int64_t offset, std::string* error);
    // Drops whole segments that contain only offsets below `offset`.
    Status deleteBefore(int64_t offset, std::string* error);

    // Copies records in [offset, endOffset) into `out` until maxBytes would be
    // exceeded. At least one record is returned when one is available.
    Status read(int64_t offset, int64_t endOffset, size_t maxBytes,
                std::vector<Record>& out, std::string* error);

    // Log compaction for `cleanup.policy=compact`: rewrites every sealed segment
    // keeping only the latest record for each key. Null-key records and control
    // records are always retained; tombstones older than `deleteRetentionMs`
    // are dropped (negative means keep tombstones forever). The active segment
    // is never compacted, matching Kafka's behaviour.
    Status compact(int64_t deleteRetentionMs, std::string* error);
    // First offset in [logStart, endOffset) whose timestamp >= target, else -1.
    Status offsetForTimestamp(int64_t target, int64_t endOffset, int64_t& result,
                              std::string* error);
    // Locates the record with the largest timestamp in [logStart, endOffset) for
    // a ListOffsets timestamp == -3 (MAX_TIMESTAMP) request. Returns the first
    // (lowest-offset) record attaining the maximum.
    Status maxTimestampRecord(int64_t endOffset, int64_t& outOffset, int64_t& outTimestamp,
                              std::string* error);

    int64_t nextOffset() const { return nextOffset_; }
    int64_t lastOffset() const { return nextOffset_ - 1; }
    int64_t logStartOffset() const { return logStartOffset_; }
    void setLogStartOffset(int64_t offset) { logStartOffset_ = offset; }
    int64_t bytes() const { return bytes_; }
    //! Bytes occupied on disk by the whole partition: every segment's data,
    //! offset index and time index. This is what DescribeLogDirs reports as
    //! `partition_size` (Kafka's `LogSegment.size` includes the indexes too).
    int64_t diskBytes() const;
    bool isOpen() const { return !path_.empty(); }

    // Removes the whole partition (topic deletion).
    Status removeAll(std::string* error);

private:
    struct Segment;

    // Reads one record at an absolute file position, verifying the frame.
    // Returns the full frame size (header + crc + payload) through [frameSize].
    Status readOne(int fd, int64_t position, Record& out, size_t& frameSize,
                   std::string* error);
    // Scans the data file for the last valid frame, leaving [validBytes] set.
    Status scanTailSize(int fd, size_t from, size_t& validBytes, std::string* error);
    // Persists / reloads the advisory sparse indexes. Loading validates the
    // entries against the data file and falls back to a scan when they do not
    // line up (e.g. after a crash truncated the tail).
    Status flushIndex(Segment& segment, std::string* error);
    bool loadIndexes(Segment& segment);
    // Rebuilds the sparse indexes by scanning every record. Used when the
    // index files are missing or inconsistent with the data.
    Status rebuildIndexLocked(Segment& segment, std::string* error);
    Status createSegment(int64_t baseOffset, std::string* error);
    Status loadSegment(Segment& segment, bool last, std::string* error,
                       bool deriveOffsets = false);
    size_t segmentSize(const Segment& segment) const;
    int64_t segmentStartPosition(const Segment& segment, int64_t offset,
                                 int64_t& indexOffset) const;
    void closeSegment(Segment& segment);
    void closeAll();
    void reset();

    std::string path_;
    std::vector<std::unique_ptr<Segment>> segments_;
    int64_t logStartOffset_ = 0;
    int64_t nextOffset_ = 0;
    int64_t bytes_ = 0;
    int64_t segmentBytes_ = 0;
};

} // namespace Kafka

#endif // KAFKA_LOG_H
