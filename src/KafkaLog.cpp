#include "KafkaLog.h"
#include "KafkaWire.h"

#include <algorithm>
#include <cstring>
#include <ctime>
#include <dirent.h>
#include <fcntl.h>
#include <limits>
#include <map>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <cerrno>

namespace Kafka {
namespace {

const uint32_t INDEX_MAGIC_V1 = 0x4B494458; // "KIDX"
const uint32_t TIME_INDEX_MAGIC_V1 = 0x4B5458; // "KTIX"
const size_t INDEX_INTERVAL_BYTES = 4096;

int64_t nowMillis() {
    struct timespec ts{};
    clock_gettime(CLOCK_REALTIME, &ts);
    return static_cast<int64_t>(ts.tv_sec) * 1000 + ts.tv_nsec / 1000000;
}

std::string baseOffsetName(int64_t base) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%020lld", static_cast<long long>(base));
    return buf;
}

int64_t fileSize(int fd) {
    struct stat st{};
    if (fstat(fd, &st) != 0) return -1;
    return st.st_size;
}

// Creates every missing directory along [path] (like `mkdir -p`).
PartitionLog::Status mkdirP(const std::string& path, std::string* error) {
    std::string current;
    size_t start = 0;
    if (!path.empty() && path[0] == '/') {
        current = "/";
        start = 1;
    }
    while (start <= path.size()) {
        size_t slash = path.find('/', start);
        std::string piece = path.substr(start, slash == std::string::npos ? std::string::npos
                                                                        : slash - start);
        if (!piece.empty()) {
            if (current.empty()) current = piece;
            else if (current == "/") current += piece;
            else current += "/" + piece;
            if (::mkdir(current.c_str(), 0755) != 0 && errno != EEXIST) {
                if (error) *error = std::string("mkdir ") + current + ": " + std::strerror(errno);
                return PartitionLog::Status::IO_ERROR;
            }
        }
        if (slash == std::string::npos) break;
        start = slash + 1;
    }
    return PartitionLog::Status::OK;
}

// Reads [count] bytes at [offset]. On a clean short read (EOF), returns OK with
// a partial buffer; returns MISSING when nothing could be read. IO errors are
// IO_ERROR.
PartitionLog::Status readBytes(int fd, int64_t offset, size_t count, std::vector<uint8_t>& out,
                 std::string* error) {
    out.assign(count, 0);
    size_t got = 0;
    while (got < count) {
        ssize_t r = pread(fd, out.data() + got, count - got, offset + static_cast<off_t>(got));
        if (r < 0) {
            if (errno == EINTR) continue;
            if (error) *error = std::string("read: ") + std::strerror(errno);
            return PartitionLog::Status::IO_ERROR;
        }
        if (r == 0) {
            out.resize(got);
            return got == 0 ? PartitionLog::Status::MISSING : PartitionLog::Status::OK;
        }
        got += static_cast<size_t>(r);
    }
    return PartitionLog::Status::OK;
}

PartitionLog::Status writeAt(int fd, int64_t offset, const void* data, size_t count, std::string* error) {
    const uint8_t* p = static_cast<const uint8_t*>(data);
    size_t written = 0;
    while (written < count) {
        ssize_t w = pwrite(fd, p + written, count - written, offset + static_cast<off_t>(written));
        if (w < 0) {
            if (errno == EINTR) continue;
            if (error) *error = std::string("write: ") + std::strerror(errno);
            return PartitionLog::Status::IO_ERROR;
        }
        written += static_cast<size_t>(w);
    }
    return PartitionLog::Status::OK;
}

PartitionLog::Status truncate(int fd, int64_t length, std::string* error) {
    if (ftruncate(fd, length) != 0) {
        if (error) *error = std::string("truncate: ") + std::strerror(errno);
        return PartitionLog::Status::IO_ERROR;
    }
    return PartitionLog::Status::OK;
}

void put32(std::vector<uint8_t>& out, size_t pos, uint32_t v) {
    v = __builtin_bswap32(v);
    std::memcpy(out.data() + pos, &v, 4);
}

void put64(std::vector<uint8_t>& out, size_t pos, int64_t v) {
    uint64_t raw = static_cast<uint64_t>(v);
    raw = __builtin_bswap64(raw);
    std::memcpy(out.data() + pos, &raw, 8);
}

uint32_t get32(const uint8_t* p) {
    uint32_t v;
    std::memcpy(&v, p, 4);
    return __builtin_bswap32(v);
}

int64_t get64(const uint8_t* p) {
    uint64_t v;
    std::memcpy(&v, p, 8);
    v = __builtin_bswap64(v);
    return static_cast<int64_t>(v);
}

// A decoded frame header: the stored length covers the crc + payload.
struct FrameHeader {
    uint32_t length = 0;
    uint32_t crc = 0;
    bool valid() const { return length >= 4; }
    size_t total() const { return 8 + length - 4; }
};

bool frameHeaderAt(const uint8_t* data, size_t size, size_t pos, FrameHeader& out) {
    if (pos + 8 > size) return false;
    out.length = get32(data + pos);
    out.crc = get32(data + pos + 4);
    return out.valid();
}

std::vector<uint8_t> encodeFrame(const Record& record) {
    Writer writer;
    writeLogRecord(writer, record);
    std::vector<uint8_t> payload = writer.finish();
    uint32_t crc = crc32c(payload);
    uint32_t length = static_cast<uint32_t>(payload.size() + 4);
    std::vector<uint8_t> frame(8 + payload.size());
    put32(frame, 0, length);
    put32(frame, 4, crc);
    std::memcpy(frame.data() + 8, payload.data(), payload.size());
    return frame;
}

} // namespace

size_t recordBytes(const Record& record) {
    size_t bytes = 64;
    if (record.key) bytes += record.key->size();
    if (record.value) bytes += record.value->size();
    for (const RecordHeader& header : record.headers) {
        bytes += header.key.size() + header.value.size();
    }
    return bytes;
}

void writeLogRecord(Writer& writer, const Record& record) {
    // Version 2 stores the record's absolute offset in the frame. Dense offset
    // derivation no longer works once compaction has removed records and left
    // gaps, so the offset has to travel with the record.
    // Version 2 introduced the explicit offset; version 3 adds the
    // control-marker commit/abort flag, which the fetch path returns to the
    // client so it can tell a COMMIT from an ABORT marker.
    writer.writeInt32(3);
    writer.writeInt64(record.offset);
    writer.writeInt8(record.control ? 1 : 0);
    writer.writeInt8(record.transactional ? 1 : 0);
    writer.writeInt8(record.controlCommit ? 1 : 0);
    if (record.producerID < 0) {
        writer.writeInt8(0);
    } else {
        writer.writeInt8(1);
        writer.writeInt64(record.producerID);
        writer.writeInt16(record.producerEpoch);
        writer.writeInt32(record.sequence);
    }
    writer.writeArrayLength(record.headers.size());
    for (const auto& header : record.headers) {
        // Header keys are BYTES in Kafka, not STRING: a key can exceed the
        // int16 STRING limit (32 KiB) and the snapshot encoder this log
        // replaces also used the int32-prefixed form.
        writer.writeBytes(std::vector<uint8_t>(header.key.begin(), header.key.end()));
        writer.writeBytes(header.value);
    }
    writer.writeInt64(record.timestamp);
    if (record.key) {
        writer.writeInt8(1);
        writer.writeBytes(*record.key);
    } else {
        writer.writeInt8(0);
    }
    if (record.value) {
        writer.writeInt8(1);
        writer.writeBytes(*record.value);
    } else {
        writer.writeInt8(0);
    }
}

Record readLogRecord(Reader& reader) {
    Record record;
    // Version 1 frames predate compaction and are decoded with a dense offset
    // derived by the caller (-1 here); version 2 carries the offset explicitly.
    const int32_t version = reader.readInt32();
    if (version >= 2) record.offset = reader.readInt64();
    else record.offset = -1;
    record.control = reader.readInt8() != 0;
    record.transactional = reader.readInt8() != 0;
    if (version >= 3) record.controlCommit = reader.readInt8() != 0;
    if (reader.readInt8() != 0) {
        record.producerID = reader.readInt64();
        record.producerEpoch = reader.readInt16();
        record.sequence = reader.readInt32();
    }
    uint32_t headers = static_cast<uint32_t>(reader.readInt32());
    for (uint32_t i = 0; i < headers; ++i) {
        RecordHeader header;
        const std::vector<uint8_t> key = reader.readBytes();
        header.key.assign(key.begin(), key.end());
        header.value = reader.readBytes();
        record.headers.push_back(std::move(header));
    }
    record.timestamp = reader.readInt64();
    if (reader.readInt8() != 0) record.key = reader.readBytes();
    if (reader.readInt8() != 0) record.value = reader.readBytes();
    return record;
}

// ---------------------------------------------------------------------------
// PartitionLog
// ---------------------------------------------------------------------------

struct Kafka::PartitionLog::Segment {
    int64_t baseOffset = 0;
    int64_t endOffset = 0; // nextOffset for the last segment; baseOffset otherwise
    int dataFd = -1;
    int indexFd = -1; // kept open to append sparse entries incrementally
    int timeIndexFd = -1;
    std::string dataPath;
    std::string indexPath;
    std::string timeIndexPath;
    std::vector<std::pair<int64_t, int64_t>> sparseIndex; // offset -> position
    std::vector<std::pair<int64_t, int64_t>> timeIndex;   // timestamp -> offset
    size_t timeIndexPosition = 0;                         // data pos of last time entry
    size_t indexWritten = 0;   // sparse entries already persisted to .index
    size_t timeIndexWritten = 0; // time entries already persisted to .timeindex
    bool indexFull = true;     // rewrite both index files on the next flush
    int64_t maxTimestamp = -1;
    bool dirty = false;
};

Kafka::PartitionLog::PartitionLog() = default;

Kafka::PartitionLog::~PartitionLog() { closeAll(); }

Kafka::PartitionLog::PartitionLog(PartitionLog&& other) noexcept {
    *this = std::move(other);
}

Kafka::PartitionLog& Kafka::PartitionLog::operator=(PartitionLog&& other) noexcept {
    if (this == &other) return *this;
    closeAll();
    path_ = std::move(other.path_);
    segments_ = std::move(other.segments_);
    logStartOffset_ = other.logStartOffset_;
    nextOffset_ = other.nextOffset_;
    bytes_ = other.bytes_;
    segmentBytes_ = other.segmentBytes_;
    other.path_.clear();
    other.segments_.clear();
    other.nextOffset_ = 0;
    other.logStartOffset_ = 0;
    other.bytes_ = 0;
    other.segmentBytes_ = 0;
    return *this;
}

void PartitionLog::closeSegment(Segment& segment) {
    if (segment.dataFd >= 0) ::close(segment.dataFd);
    if (segment.indexFd >= 0) ::close(segment.indexFd);
    if (segment.timeIndexFd >= 0) ::close(segment.timeIndexFd);
    segment.dataFd = -1;
    segment.indexFd = -1;
    segment.timeIndexFd = -1;
}

void PartitionLog::reset() {
    for (auto& segment : segments_) {
        closeSegment(*segment);
    }
    segments_.clear();
    path_.clear();
    logStartOffset_ = 0;
    nextOffset_ = 0;
    bytes_ = 0;
}

void PartitionLog::closeAll() {
    for (auto& segment : segments_) {
        closeSegment(*segment);
    }
    segments_.clear();
}

std::vector<std::string> listLogFiles(const std::string& dir, const std::string& suffix) {
    std::vector<std::string> out;
    DIR* dp = opendir(dir.c_str());
    if (!dp) return out;
    struct dirent* entry;
    while ((entry = readdir(dp)) != nullptr) {
        std::string name = entry->d_name;
        if (name == "." || name == "..") continue;
        if (name.size() > suffix.size() &&
            name.compare(name.size() - suffix.size(), suffix.size(), suffix) == 0) {
            out.push_back(name);
        }
    }
    closedir(dp);
    std::sort(out.begin(), out.end());
    return out;
}

Kafka::PartitionLog::Status PartitionLog::open(const std::string& root,
                                               const std::string& topic, int32_t partition,
                                               int64_t logStartOffset, int64_t nextOffset,
                                               int64_t segmentBytes, std::string* error,
                                               bool deriveOffsets) {
    closeAll();
    path_ = root + "/" + topic + "/" + std::to_string(partition);
    logStartOffset_ = logStartOffset;
    nextOffset_ = nextOffset;
    segmentBytes_ = segmentBytes;
    if (mkdirP(path_, error) != Status::OK) return Status::IO_ERROR;

    auto logFiles = listLogFiles(path_, ".log");
    if (logFiles.empty()) {
        if (nextOffset < logStartOffset) {
            if (error) *error = "nextOffset precedes logStartOffset";
            return PartitionLog::Status::CORRUPT;
        }
        if (deriveOffsets) nextOffset = logStartOffset;
        if (nextOffset > logStartOffset) {
            // The metadata knows about records but no data file exists: the log
            // is missing (fresh upgrade or lost directory) and must be rebuilt
            // from a legacy source before it can be appended to.
            return Status::MISSING;
        }
        // Empty partition: create the first segment.
        Status status = createSegment(logStartOffset, error);
        if (status != Status::OK) return status;
        bytes_ = 0;
        return PartitionLog::Status::OK;
    }

    // Parse the base offset from each file name and load in order.
    for (const auto& name : logFiles) {
        int64_t base = std::atoll(name.c_str());
        auto segment = std::make_unique<Segment>();
        segment->baseOffset = base;
        segment->dataPath = path_ + "/" + name;
        segment->indexPath = path_ + "/" + baseOffsetName(base) + ".index";
        segment->timeIndexPath = path_ + "/" + baseOffsetName(base) + ".timeindex";
        segments_.push_back(std::move(segment));
    }

    // The last segment's end offset is nextOffset; earlier segments end where
    // the next segment's base begins. In derive mode the end is unknown up
    // front and is recovered from the last segment's frames instead.
    for (size_t i = 0; i + 1 < segments_.size(); ++i) {
        segments_[i]->endOffset = segments_[i + 1]->baseOffset;
    }
    segments_.back()->endOffset = deriveOffsets ? std::numeric_limits<int64_t>::max()
                                                : nextOffset;

    // Reconcile each segment's tail and, for the last one, clamp it to
    // nextOffset (records beyond the committed end are discarded).
    int64_t totalBytes = 0;
    for (size_t i = 0; i < segments_.size(); ++i) {
        Segment& segment = *segments_[i];
        bool last = (i + 1 == segments_.size());
        Status status = loadSegment(segment, last, error, deriveOffsets);
        if (status != Status::OK) return status;
        if (!loadIndexes(segment)) {
            status = rebuildIndexLocked(segment, error);
            if (status != Status::OK) return status;
            segment.dirty = true;
        } else {
            segment.indexFull = false;
            segment.indexWritten = segment.sparseIndex.size();
            segment.timeIndexWritten = segment.timeIndex.size();
        }
        totalBytes += segmentSize(segment);
    }
    if (deriveOffsets) segments_.back()->endOffset = nextOffset_;
    bytes_ = totalBytes;
    return PartitionLog::Status::OK;
}

Kafka::PartitionLog::Status PartitionLog::createSegment(int64_t baseOffset,
                                                        std::string* error) {
    auto segment = std::make_unique<Segment>();
    segment->baseOffset = baseOffset;
    segment->dataPath = path_ + "/" + baseOffsetName(baseOffset) + ".log";
    segment->indexPath = path_ + "/" + baseOffsetName(baseOffset) + ".index";
    segment->timeIndexPath = path_ + "/" + baseOffsetName(baseOffset) + ".timeindex";
    segment->endOffset = baseOffset;
    segment->dataFd = ::open(segment->dataPath.c_str(), O_RDWR | O_CREAT, 0644);
    if (segment->dataFd < 0) {
        if (error) *error = std::string("open segment: ") + std::strerror(errno);
        return PartitionLog::Status::IO_ERROR;
    }
    segment->endOffset = std::max(segment->endOffset, nextOffset_);
    segments_.push_back(std::move(segment));
    return PartitionLog::Status::OK;
}

size_t PartitionLog::segmentSize(const Segment& segment) const {
    int64_t size = fileSize(segment.dataFd);
    return size < 0 ? 0 : static_cast<size_t>(size);
}

int64_t PartitionLog::diskBytes() const {
    int64_t total = 0;
    for (const auto& segment : segments_) {
        for (int descriptor : {segment->dataFd, segment->indexFd, segment->timeIndexFd}) {
            const int64_t size = fileSize(descriptor);
            if (size > 0) total += size;
        }
    }
    return total;
}

Kafka::PartitionLog::Status PartitionLog::loadSegment(Segment& segment, bool last,
                                                      std::string* error, bool deriveOffsets) {
    segment.dataFd = ::open(segment.dataPath.c_str(), O_RDWR | O_CREAT, 0644);
    if (segment.dataFd < 0) {
        if (error) *error = std::string("open segment: ") + std::strerror(errno);
        return Status::IO_ERROR;
    }
    if (!last) return Status::OK;

    // Strip any torn/unreadable tail left behind by a crash, then clamp the
    // segment to the committed end (nextOffset) from the metadata snapshot.
    size_t valid = 0;
    Status status = scanTailSize(segment.dataFd, 0, valid, error);
    if (status != Status::OK) return status;
    if (static_cast<int64_t>(valid) != fileSize(segment.dataFd)) {
        status = truncate(segment.dataFd, static_cast<int64_t>(valid), error);
        if (status != Status::OK) return status;
    }

    size_t pos = 0;
    int64_t dense = segment.baseOffset;
    int64_t cut = -1;
    while (pos < valid) {
        Record record;
        size_t frameSize = 0;
        Status readStatus = readOne(segment.dataFd, static_cast<int64_t>(pos), record,
                                    frameSize, error);
        if (readStatus != Status::OK) break;
        const int64_t offset = record.offset >= 0 ? record.offset : dense;
        if (!deriveOffsets && offset >= nextOffset_) {
            cut = static_cast<int64_t>(pos);
            break;
        }
        dense = offset + 1;
        pos += frameSize;
    }
    if (cut < 0) cut = static_cast<int64_t>(valid);
    if (cut != static_cast<int64_t>(valid)) {
        status = truncate(segment.dataFd, cut, error);
        if (status != Status::OK) return status;
    }
    // In derive mode the checkpoint was unusable, so the recovered log is the
    // authority: its end offset becomes the new recovery point. Torn frames were
    // already stripped above, and any record the previous process fsynced but
    // never acknowledged is kept — exactly like a Kafka broker's unclean restart.
    if (deriveOffsets) nextOffset_ = dense;
    return Status::OK;
}

// Scans the data file from [from], stopping at the first unreadable frame.
// Sets [validBytes] to the byte position just past the last intact frame.
Kafka::PartitionLog::Status PartitionLog::scanTailSize(int fd, size_t from, size_t& validBytes,
                                                       std::string* error) {
    validBytes = from;
    size_t pos = from;
    std::vector<uint8_t> head(8);
    for (;;) {
        Status h = readBytes(fd, static_cast<int64_t>(pos), 8, head, error);
        if (h == Status::MISSING) break;
        if (h != Status::OK || head.size() < 8) break;
        FrameHeader header;
        if (!frameHeaderAt(head.data(), head.size(), 0, header)) break;
        std::vector<uint8_t> payload;
        Status p = readBytes(fd, static_cast<int64_t>(pos + 8), header.length - 4, payload, error);
        if (p == Status::MISSING) break;
        if (p != Status::OK || payload.size() < header.length - 4) break;
        if (crc32c(payload) != header.crc) break;
        pos += header.total();
        validBytes = pos;
    }
    return PartitionLog::Status::OK;
}

Kafka::PartitionLog::Status PartitionLog::flushIndex(Segment& segment, std::string* error) {
    // Sparse indexes grow monotonically while data is appended, so persist them
    // incrementally (a few pwrite calls) instead of rewriting the whole file on
    // every flush. A full rewrite is only needed after the data file was
    // truncated or compacted, which invalidates the offsets the indexes point to.
    auto persist = [&](const std::string& path, int& fd, uint32_t magic,
                       const std::vector<std::pair<int64_t, int64_t>>& entries,
                       size_t& written) -> Status {
        if (!segment.indexFull && written == entries.size()) return Status::OK;
        if (fd < 0) {
            fd = ::open(path.c_str(), O_RDWR | O_CREAT, 0644);
            if (fd < 0) {
                if (error) *error = std::string("open index: ") + std::strerror(errno);
                return Status::IO_ERROR;
            }
        }
        std::vector<uint8_t> buffer;
        if (segment.indexFull) {
            buffer.resize(8 + entries.size() * 16);
            put32(buffer, 0, magic);
            put32(buffer, 4, 1);
            for (size_t i = 0; i < entries.size(); ++i) {
                put64(buffer, 8 + i * 16, entries[i].first);
                put64(buffer, 16 + i * 16, entries[i].second);
            }
            if (ftruncate(fd, 0) != 0) {
                if (error) *error = std::string("truncate index: ") + std::strerror(errno);
                return Status::IO_ERROR;
            }
        } else {
            const size_t fresh = entries.size() - written;
            buffer.resize(fresh * 16);
            for (size_t i = written; i < entries.size(); ++i) {
                put64(buffer, (i - written) * 16, entries[i].first);
                put64(buffer, (i - written) * 16 + 8, entries[i].second);
            }
        }
        const int64_t start = segment.indexFull ? 0
                                                : static_cast<int64_t>(8 + written * 16);
        Status status = writeAt(fd, start, buffer.data(), buffer.size(), error);
        if (status == Status::OK && ::fsync(fd) != 0) {
            if (error) *error = std::string("fsync index: ") + std::strerror(errno);
            return Status::IO_ERROR;
        }
        written = entries.size();
        return status;
    };

    Status status = persist(segment.indexPath, segment.indexFd, INDEX_MAGIC_V1,
                            segment.sparseIndex, segment.indexWritten);
    if (status != Status::OK) return status;
    status = persist(segment.timeIndexPath, segment.timeIndexFd, TIME_INDEX_MAGIC_V1,
                     segment.timeIndex, segment.timeIndexWritten);
    if (status != Status::OK) return status;
    segment.indexFull = false;
    return Status::OK;
}

bool PartitionLog::loadIndexes(Segment& segment) {
    auto readFile = [](const std::string& path, uint32_t magic,
                       std::vector<std::pair<int64_t, int64_t>>& out) -> bool {
        const int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) return false;
        const int64_t size = fileSize(fd);
        if (size < 24 || (size - 8) % 16 != 0 || (size - 8) / 16 > 2000000) {
            ::close(fd);
            return false;
        }
        std::vector<uint8_t> data;
        std::string error;
        Status status = readBytes(fd, 0, static_cast<size_t>(size), data, &error);
        ::close(fd);
        if (status != Status::OK || data.size() != static_cast<size_t>(size)) return false;
        if (get32(data.data()) != magic || get32(data.data() + 4) != 1) return false;
        out.clear();
        out.reserve(static_cast<size_t>(size - 8) / 16);
        for (size_t pos = 8; pos + 16 <= data.size(); pos += 16) {
            out.push_back({get64(data.data() + pos), get64(data.data() + pos + 8)});
        }
        return !out.empty();
    };

    std::vector<std::pair<int64_t, int64_t>> sparse;
    std::vector<std::pair<int64_t, int64_t>> times;
    if (!readFile(segment.indexPath, INDEX_MAGIC_V1, sparse)) return false;
    if (!readFile(segment.timeIndexPath, TIME_INDEX_MAGIC_V1, times)) return false;

    const int64_t dataSize = fileSize(segment.dataFd);
    if (dataSize <= 0) return false;
    // Structural validation: the first entry anchors the segment at its first
    // record (which may sit past baseOffset after compaction), positions and
    // offsets increase, and every position is inside the data file.
    if (sparse.front().second != 0 || sparse.front().first < segment.baseOffset) return false;
    for (size_t i = 0; i < sparse.size(); ++i) {
        if (sparse[i].second < 0 || sparse[i].second >= dataSize) return false;
        if (i > 0 && (sparse[i].first <= sparse[i - 1].first ||
                      sparse[i].second <= sparse[i - 1].second)) return false;
    }
    int64_t lastTimestamp = -1;
    for (const auto& entry : times) {
        if (entry.second < segment.baseOffset || entry.second >= segment.endOffset) return false;
        if (entry.first < lastTimestamp) return false;
        lastTimestamp = entry.first;
    }
    // The tail of an index can be stale after a crash truncates the data file;
    // verify that the newest entry still decodes to its advertised offset.
    const auto& tail = sparse.back();
    Record record;
    size_t frameSize = 0;
    std::string error;
    if (readOne(segment.dataFd, tail.second, record, frameSize, &error) != Status::OK) return false;

    segment.sparseIndex = std::move(sparse);
    segment.timeIndex = std::move(times);
    segment.timeIndexPosition = segment.sparseIndex.back().second;
    segment.maxTimestamp = lastTimestamp;
    return true;
}

Kafka::PartitionLog::Status PartitionLog::rebuildIndexLocked(Segment& segment,
                                                             std::string* error) {
    segment.sparseIndex.clear();
    segment.timeIndex.clear();
    segment.timeIndexPosition = 0;
    segment.maxTimestamp = -1;

    size_t valid = 0;
    Status status = scanTailSize(segment.dataFd, 0, valid, error);
    if (status != Status::OK) return status;
    if (valid == 0) return PartitionLog::Status::OK;

    size_t pos = 0;
    int64_t dense = segment.baseOffset;
    size_t sinceIndex = 0;
    bool first = true;
    while (pos < valid) {
        std::vector<uint8_t> head(8);
        Status h = readBytes(segment.dataFd, static_cast<int64_t>(pos), 8, head, error);
        if (h != Status::OK || head.size() < 8) break;
        FrameHeader header;
        if (!frameHeaderAt(head.data(), head.size(), 0, header)) break;
        std::vector<uint8_t> payload;
        Status p = readBytes(segment.dataFd, static_cast<int64_t>(pos + 8), header.length - 4, payload, error);
        if (p != Status::OK || payload.size() < header.length - 4) break;
        if (crc32c(payload) != header.crc) break;

        Reader reader(payload);
        Record record = readLogRecord(reader);
        const int64_t offset = record.offset >= 0 ? record.offset : dense;
        dense = offset + 1;
        segment.maxTimestamp = std::max(segment.maxTimestamp, record.timestamp);
        // The first sparse entry anchors the segment at its first surviving
        // record, which can be past `baseOffset` after compaction.
        if (first) {
            segment.sparseIndex.push_back({offset, 0});
            first = false;
        }
        // Timestamp index: first record, then every INDEX_INTERVAL bytes.
        if (segment.timeIndex.empty() ||
            pos - segment.timeIndexPosition >= INDEX_INTERVAL_BYTES) {
            segment.timeIndex.push_back({record.timestamp, offset});
            segment.timeIndexPosition = pos;
        }
        pos += header.total();
        sinceIndex += header.total();
        if (sinceIndex >= INDEX_INTERVAL_BYTES && pos < valid) {
            segment.sparseIndex.push_back({dense, static_cast<int64_t>(pos)});
            sinceIndex = 0;
        }
    }
    // The on-disk indexes are rebuilt from scratch, so they must be rewritten.
    segment.indexFull = true;
    return PartitionLog::Status::OK;
}

Kafka::PartitionLog::Status PartitionLog::append(const Record& record, std::string* error) {
    if (segments_.empty()) {
        // A log that was never opened has no segment to write to; report it
        // instead of dereferencing an empty vector.
        if (error) *error = "log is not open";
        return PartitionLog::Status::CORRUPT;
    }
    if (record.offset != nextOffset_) {
        if (error) *error = "append offset mismatch";
        return PartitionLog::Status::CORRUPT;
    }
    Segment& segment = *segments_.back();
    if (nextOffset_ > segment.baseOffset &&
        segmentSize(segment) >= static_cast<size_t>(segmentBytes_)) {
        Status status = createSegment(nextOffset_, error);
        if (status != Status::OK) return status;
        return append(record, error);
    }

    std::vector<uint8_t> frame = encodeFrame(record);
    int64_t position = static_cast<int64_t>(segmentSize(segment));
    Status status = writeAt(segment.dataFd, position, frame.data(), frame.size(), error);
    if (status != Status::OK) return status;

    if (segment.sparseIndex.empty() ||
        position - segment.sparseIndex.back().second >=
            static_cast<int64_t>(INDEX_INTERVAL_BYTES)) {
        segment.sparseIndex.push_back({nextOffset_, position});
    }
    if (segment.timeIndex.empty() ||
        position - segment.timeIndexPosition >= static_cast<int64_t>(INDEX_INTERVAL_BYTES)) {
        segment.timeIndex.push_back({record.timestamp, nextOffset_});
        segment.timeIndexPosition = position;
    }
    segment.maxTimestamp = std::max(segment.maxTimestamp, record.timestamp);
    segment.dirty = true;

    ++nextOffset_;
    ++segment.endOffset;
    bytes_ += static_cast<int64_t>(frame.size());
    return PartitionLog::Status::OK;
}

Kafka::PartitionLog::Status PartitionLog::sync(std::string* error) {
    for (auto& segment : segments_) {
        if (segment->dataFd >= 0 && fsync(segment->dataFd) != 0) {
            if (error) *error = std::string("fsync: ") + std::strerror(errno);
            return PartitionLog::Status::IO_ERROR;
        }
    }
    // Sparse indexes are advisory, so failing to persist them is not fatal: the
    // next open just rebuilds them by scanning the data file.
    for (auto& segment : segments_) {
        if (!segment->dirty) continue;
        std::string ignored;
        flushIndex(*segment, &ignored);
    }
    return PartitionLog::Status::OK;
}

Kafka::PartitionLog::Checkpoint PartitionLog::checkpoint() const {
    Checkpoint checkpoint;
    checkpoint.nextOffset = nextOffset_;
    checkpoint.bytes = bytes_;
    if (!segments_.empty()) checkpoint.segmentSize = segmentSize(*segments_.back());
    for (const auto& segment : segments_) {
        checkpoint.indexEntries += segment->sparseIndex.size();
        checkpoint.timeEntries += segment->timeIndex.size();
    }
    return checkpoint;
}

void PartitionLog::rollback(const Checkpoint& checkpoint, int64_t nextOffset) {
    while (segments_.size() > 1 && segments_.back()->endOffset > checkpoint.nextOffset) {
        closeSegment(*segments_.back());
        ::unlink(segments_.back()->dataPath.c_str());
        ::unlink(segments_.back()->indexPath.c_str());
        ::unlink(segments_.back()->timeIndexPath.c_str());
        segments_.pop_back();
    }
    Segment& segment = *segments_.back();
    if (segmentSize(segment) != static_cast<size_t>(checkpoint.segmentSize)) {
        truncate(segment.dataFd, checkpoint.segmentSize, nullptr);
    }
    nextOffset_ = nextOffset;
    segment.endOffset = nextOffset;
    rebuildIndexLocked(segment, nullptr);
    int64_t total = 0;
    for (const auto& s : segments_) total += static_cast<int64_t>(segmentSize(*s));
    bytes_ = total;
}

Kafka::PartitionLog::Status PartitionLog::truncateTo(int64_t offset, std::string* error) {
    if (offset <= segments_.front()->baseOffset) {
        // Drop everything: keep one empty segment rooted at `offset`.
        while (segments_.size() > 1) {
            closeSegment(*segments_.back());
            ::unlink(segments_.back()->dataPath.c_str());
            ::unlink(segments_.back()->indexPath.c_str());
            ::unlink(segments_.back()->timeIndexPath.c_str());
            segments_.pop_back();
        }
        Segment& segment = *segments_.front();
        Status status = truncate(segment.dataFd, 0, error);
        if (status != Status::OK) return status;
        segment.sparseIndex.clear();
        segment.timeIndex.clear();
        segment.timeIndexPosition = 0;
        segment.indexFull = true; // the old index entries no longer match
        segment.baseOffset = offset;
        segment.endOffset = offset;
        nextOffset_ = offset;
        logStartOffset_ = offset;
        bytes_ = 0;
        return Status::OK;
    }

    // Remove every whole segment that begins at or after `offset`.
    while (segments_.size() > 1 && segments_.back()->baseOffset >= offset) {
        closeSegment(*segments_.back());
        ::unlink(segments_.back()->dataPath.c_str());
        ::unlink(segments_.back()->indexPath.c_str());
        ::unlink(segments_.back()->timeIndexPath.c_str());
        segments_.pop_back();
    }

    // Trim the surviving last segment at `offset` if the cut lands inside it.
    Segment& segment = *segments_.back();
    size_t valid = 0;
    Status status = scanTailSize(segment.dataFd, 0, valid, error);
    if (status != Status::OK) return status;
    size_t pos = 0;
    int64_t dense = segment.baseOffset;
    int64_t cut = static_cast<int64_t>(valid);
    while (pos < valid) {
        Record record;
        size_t frameSize = 0;
        Status r = readOne(segment.dataFd, static_cast<int64_t>(pos), record, frameSize, error);
        if (r != Status::OK) break;
        const int64_t recordOffset = record.offset >= 0 ? record.offset : dense;
        dense = recordOffset + 1;
        if (recordOffset >= offset) { cut = static_cast<int64_t>(pos); break; }
        pos += frameSize;
    }
    if (cut != static_cast<int64_t>(valid)) {
        status = truncate(segment.dataFd, cut, error);
        if (status != Status::OK) return status;
    }
    nextOffset_ = offset;
    segment.endOffset = offset;
    rebuildIndexLocked(segment, error);
    int64_t total = 0;
    for (const auto& s : segments_) total += static_cast<int64_t>(segmentSize(*s));
    bytes_ = total;
    return Status::OK;
}

Kafka::PartitionLog::Status PartitionLog::deleteBefore(int64_t offset, std::string* error) {
    if (offset <= segments_.front()->baseOffset) {
        logStartOffset_ = std::max(logStartOffset_, offset);
        return Status::OK;
    }
    if (offset >= nextOffset_) {
        // Everything is deleted: keep one empty segment rooted at the new start.
        while (segments_.size() > 1) {
            closeSegment(*segments_.back());
            ::unlink(segments_.back()->dataPath.c_str());
            ::unlink(segments_.back()->indexPath.c_str());
            ::unlink(segments_.back()->timeIndexPath.c_str());
            segments_.pop_back();
        }
        Segment& only = *segments_.front();
        Status status = truncate(only.dataFd, 0, error);
        if (status != Status::OK) return status;
        only.sparseIndex.clear();
        only.timeIndex.clear();
        only.timeIndexPosition = 0;
        only.indexFull = true; // the old index entries no longer match
        only.baseOffset = offset;
        only.endOffset = offset;
        segments_.front()->baseOffset = offset;
        logStartOffset_ = offset;
        nextOffset_ = offset;
        bytes_ = 0;
        return Status::OK;
    }

    // Find the segment that owns the first surviving record.
    size_t keep = 0;
    while (keep < segments_.size() && segments_[keep]->endOffset <= offset) ++keep;
    Segment& source = *segments_[keep];

    std::unique_ptr<Segment> rolled;
    size_t removeEnd = keep;
    if (source.baseOffset < offset) {
        // The cut lands inside a segment. Kafka rolls the log at the delete
        // offset so the prefix can be dropped; copy the survivors into a fresh
        // segment that starts exactly at `offset`.
        size_t valid = 0;
        Status status = scanTailSize(source.dataFd, 0, valid, error);
        if (status != Status::OK) return status;
        size_t pos = 0;
        int64_t dense = source.baseOffset;
        while (pos < valid) {
            Record record;
            size_t frameSize = 0;
            Status r = readOne(source.dataFd, static_cast<int64_t>(pos), record, frameSize, error);
            if (r != Status::OK) break;
            const int64_t recordOffset = record.offset >= 0 ? record.offset : dense;
            dense = recordOffset + 1;
            if (recordOffset >= offset) break;
            pos += frameSize;
        }
        std::vector<uint8_t> survivors;
        if (pos < valid) {
            Status r = readBytes(source.dataFd, static_cast<int64_t>(pos),
                                 valid - pos, survivors, error);
            if (r == Status::MISSING) survivors.clear();
            else if (r != Status::OK) return r;
        }

        rolled = std::make_unique<Segment>();
        rolled->baseOffset = offset;
        rolled->endOffset = source.endOffset;
        rolled->dataPath = path_ + "/" + baseOffsetName(offset) + ".log";
        rolled->indexPath = path_ + "/" + baseOffsetName(offset) + ".index";
        rolled->timeIndexPath = path_ + "/" + baseOffsetName(offset) + ".timeindex";
        rolled->dataFd = ::open(rolled->dataPath.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (rolled->dataFd < 0) {
            if (error) *error = std::string("open rolled segment: ") + std::strerror(errno);
            return Status::IO_ERROR;
        }
        if (!survivors.empty()) {
            Status w = writeAt(rolled->dataFd, 0, survivors.data(), survivors.size(), error);
            if (w != Status::OK) return w;
        }
        Status idx = rebuildIndexLocked(*rolled, error);
        if (idx != Status::OK) return idx;
        removeEnd = keep + 1; // the source segment is superseded by `rolled`
    }

    // Unlink and drop every superseded segment, then install the rolled one.
    for (size_t i = 0; i < removeEnd; ++i) {
        closeSegment(*segments_[i]);
        ::unlink(segments_[i]->dataPath.c_str());
        ::unlink(segments_[i]->indexPath.c_str());
        ::unlink(segments_[i]->timeIndexPath.c_str());
    }
    segments_.erase(segments_.begin(), segments_.begin() + static_cast<long>(removeEnd));
    if (rolled) segments_.insert(segments_.begin(), std::move(rolled));

    logStartOffset_ = offset;
    int64_t total = 0;
    for (const auto& s : segments_) total += static_cast<int64_t>(segmentSize(*s));
    bytes_ = total;
    return Status::OK;
}

int64_t PartitionLog::segmentStartPosition(const Segment& segment, int64_t offset,
                                           int64_t& indexOffset) const {
    const auto& index = segment.sparseIndex;
    int64_t lo = 0, hi = static_cast<int64_t>(index.size()) - 1;
    int64_t bestPos = 0;
    indexOffset = segment.baseOffset;
    while (lo <= hi) {
        int64_t mid = (lo + hi) / 2;
        if (index[mid].first <= offset) {
            bestPos = index[mid].second;
            indexOffset = index[mid].first;
            lo = mid + 1;
        } else {
            hi = mid - 1;
        }
    }
    return bestPos;
}

Kafka::PartitionLog::Status PartitionLog::readOne(int fd, int64_t position, Record& out,
                                                  size_t& frameSize, std::string* error) {
    std::vector<uint8_t> head(8);
    Status h = readBytes(fd, position, 8, head, error);
    if (h == Status::MISSING) return PartitionLog::Status::MISSING;
    if (h != Status::OK || head.size() < 8) return PartitionLog::Status::CORRUPT;
    FrameHeader header;
    if (!frameHeaderAt(head.data(), head.size(), 0, header)) return PartitionLog::Status::CORRUPT;
    std::vector<uint8_t> payload;
    Status p = readBytes(fd, position + 8, header.length - 4, payload, error);
    if (p == Status::MISSING) return PartitionLog::Status::MISSING;
    if (p != Status::OK || payload.size() < header.length - 4) return PartitionLog::Status::CORRUPT;
    if (crc32c(payload) != header.crc) return PartitionLog::Status::CORRUPT;
    Reader reader(payload);
    out = readLogRecord(reader);
    frameSize = header.total();
    return PartitionLog::Status::OK;
}

Kafka::PartitionLog::Status PartitionLog::read(int64_t offset, int64_t endOffset, size_t maxBytes,
                                               std::vector<Record>& out, std::string* error) {
    out.clear();
    if (offset < logStartOffset_) offset = logStartOffset_;
    if (endOffset < 0 || endOffset > nextOffset_) endOffset = nextOffset_;
    if (offset >= endOffset) return PartitionLog::Status::OK;

    size_t segIndex = 0;
    for (size_t i = 0; i < segments_.size(); ++i) {
        if (segments_[i]->baseOffset <= offset) segIndex = i;
        else break;
    }
    int64_t produced = 0;
    for (size_t i = segIndex; i < segments_.size(); ++i) {
        Segment& segment = *segments_[i];
        const int64_t segStart = std::max(offset, segment.baseOffset);
        const int64_t segEnd = std::min(endOffset, segment.endOffset);
        if (segStart >= segEnd) continue;
        int64_t indexOffset = segment.baseOffset;
        int64_t position = segmentStartPosition(segment, segStart, indexOffset);
        int64_t dense = indexOffset;
        for (;;) {
            if (produced >= static_cast<int64_t>(maxBytes) && !out.empty()) {
                return PartitionLog::Status::OK;
            }
            Record record;
            size_t frameSize = 0;
            Status status = readOne(segment.dataFd, position, record, frameSize, error);
            if (status == Status::MISSING) break; // end of this segment's data
            if (status != Status::OK) return status;
            const int64_t recordOffset = record.offset >= 0 ? record.offset : dense;
            dense = recordOffset + 1;
            position += static_cast<int64_t>(frameSize);
            if (recordOffset < offset) continue;      // before the requested start
            if (recordOffset >= endOffset) return PartitionLog::Status::OK;
            if (recordOffset >= segment.endOffset) break; // move to the next segment
            record.offset = recordOffset;
            out.push_back(std::move(record));
            produced += static_cast<int64_t>(frameSize);
        }
    }
    return PartitionLog::Status::OK;
}

Kafka::PartitionLog::Status PartitionLog::offsetForTimestamp(int64_t target, int64_t endOffset,
                                                             int64_t& result, std::string* error) {
    result = -1;
    if (endOffset < 0 || endOffset > nextOffset_) endOffset = nextOffset_;
    const int64_t start = logStartOffset_;
    if (start >= endOffset) return Status::OK;

    // Pick a starting offset from the sparse time indexes: the newest indexed
    // timestamp below the target bounds where the scan must begin.
    int64_t candidate = start;
    for (const auto& segment : segments_) {
        if (segment->baseOffset >= endOffset) break;
        const auto& index = segment->timeIndex;
        size_t lo = 0, hi = index.size();
        while (lo < hi) {
            size_t mid = (lo + hi) / 2;
            if (index[mid].first < target) lo = mid + 1;
            else hi = mid;
        }
        if (lo > 0 && lo <= index.size()) {
            candidate = std::max(candidate, index[lo - 1].second);
        }
    }
    if (candidate < start) candidate = start;

    // Scan forward until the first record at or after the target timestamp.
    int64_t cursor = candidate;
    while (cursor < endOffset) {
        std::vector<Record> batch;
        Status status = read(cursor, endOffset, 256 * 1024, batch, error);
        if (status != Status::OK || batch.empty()) break;
        for (const Record& record : batch) {
            if (record.timestamp >= target) {
                result = record.offset;
                return Status::OK;
            }
        }
        cursor = batch.back().offset + 1;
    }
    return Status::OK;
}

Kafka::PartitionLog::Status PartitionLog::maxTimestampRecord(int64_t endOffset,
                                                             int64_t& outOffset,
                                                             int64_t& outTimestamp,
                                                             std::string* error) {
    outOffset = -1;
    outTimestamp = -1;
    if (endOffset < 0 || endOffset > nextOffset_) endOffset = nextOffset_;
    const int64_t start = logStartOffset_;
    if (start >= endOffset) return Status::OK;
    int64_t cursor = start;
    while (cursor < endOffset) {
        std::vector<Record> batch;
        Status status = read(cursor, endOffset, 256 * 1024, batch, error);
        if (status != Status::OK || batch.empty()) break;
        for (const Record& record : batch) {
            if (outOffset < 0 || record.timestamp > outTimestamp) {
                outTimestamp = record.timestamp;
                outOffset = record.offset;
            }
        }
        cursor = batch.back().offset + 1;
    }
    return Status::OK;
}

Kafka::PartitionLog::Status PartitionLog::compact(int64_t deleteRetentionMs, std::string* error) {
    // Only sealed segments are compacted; the active one keeps every append.
    if (segments_.size() < 2) return Status::OK;
    const int64_t now = nowMillis();

    // Pass 1: the newest offset for every key across the whole log (including
    // the active segment, whose records can supersede older sealed ones).
    std::map<std::string, int64_t> latest;
    for (const auto& segmentPtr : segments_) {
        const Segment& segment = *segmentPtr;
        size_t valid = 0;
        Status status = scanTailSize(segment.dataFd, 0, valid, error);
        if (status != Status::OK) return status;
        size_t pos = 0;
        int64_t dense = segment.baseOffset;
        while (pos < valid) {
            Record record;
            size_t frameSize = 0;
            Status r = readOne(segment.dataFd, static_cast<int64_t>(pos), record, frameSize, error);
            if (r != Status::OK) break;
            const int64_t offset = record.offset >= 0 ? record.offset : dense;
            dense = offset + 1;
            if (!record.control && record.key) {
                latest[std::string(record.key->begin(), record.key->end())] = offset;
            }
            pos += frameSize;
        }
    }

    // Pass 2: rewrite each sealed segment with only its surviving records.
    for (size_t i = 0; i + 1 < segments_.size();) {
        Segment& segment = *segments_[i];
        size_t valid = 0;
        Status status = scanTailSize(segment.dataFd, 0, valid, error);
        if (status != Status::OK) return status;

        std::vector<uint8_t> rebuilt;
        size_t pos = 0;
        int64_t dense = segment.baseOffset;
        while (pos < valid) {
            std::vector<uint8_t> head(8);
            Status h = readBytes(segment.dataFd, static_cast<int64_t>(pos), 8, head, error);
            if (h != Status::OK || head.size() < 8) break;
            FrameHeader header;
            if (!frameHeaderAt(head.data(), head.size(), 0, header)) break;
            std::vector<uint8_t> payload;
            Status p = readBytes(segment.dataFd, static_cast<int64_t>(pos + 8),
                                 header.length - 4, payload, error);
            if (p != Status::OK || payload.size() < header.length - 4) break;
            if (crc32c(payload) != header.crc) break;
            Reader reader(payload);
            Record record = readLogRecord(reader);
            const int64_t offset = record.offset >= 0 ? record.offset : dense;
            dense = offset + 1;

            bool keep = true;
            if (!record.control && record.key) {
                const std::string key(record.key->begin(), record.key->end());
                const auto found = latest.find(key);
                keep = found != latest.end() && found->second == offset;
                // A tombstone may be removed once it is older than
                // delete.retention.ms; until then readers need it to observe
                // the delete, so it is the last record kept for its key.
                if (keep && !record.value && deleteRetentionMs >= 0 &&
                    now - record.timestamp >= deleteRetentionMs) {
                    keep = false;
                }
            }
            if (keep) {
                rebuilt.insert(rebuilt.end(), head.begin(), head.end());
                rebuilt.insert(rebuilt.end(), payload.begin(), payload.end());
            }
            pos += header.total();
        }

        if (rebuilt.empty()) {
            // Every record in this segment is obsolete: drop the whole segment.
            closeSegment(segment);
            ::unlink(segment.dataPath.c_str());
            ::unlink(segment.indexPath.c_str());
            ::unlink(segment.timeIndexPath.c_str());
            segments_.erase(segments_.begin() + static_cast<long>(i));
            continue;
        }
        if (rebuilt.size() != static_cast<size_t>(fileSize(segment.dataFd))) {
            const std::string temporary = segment.dataPath + ".compact";
            int fd = ::open(temporary.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
            if (fd < 0) {
                if (error) *error = std::string("open compacted segment: ") + std::strerror(errno);
                return Status::IO_ERROR;
            }
            Status w = writeAt(fd, 0, rebuilt.data(), rebuilt.size(), error);
            if (w == Status::OK && ::fsync(fd) != 0) {
                if (error) *error = std::string("fsync compacted segment: ") + std::strerror(errno);
                w = Status::IO_ERROR;
            }
            ::close(fd);
            if (w != Status::OK) {
                ::unlink(temporary.c_str());
                return w;
            }
            if (::rename(temporary.c_str(), segment.dataPath.c_str()) != 0) {
                if (error) *error = std::string("rename compacted segment: ") + std::strerror(errno);
                ::unlink(temporary.c_str());
                return Status::IO_ERROR;
            }
            ::close(segment.dataFd);
            segment.dataFd = ::open(segment.dataPath.c_str(), O_RDWR, 0644);
            if (segment.dataFd < 0) {
                if (error) *error = std::string("reopen compacted segment: ") + std::strerror(errno);
                return Status::IO_ERROR;
            }
            segment.dirty = true;
            Status idx = rebuildIndexLocked(segment, error);
            if (idx != Status::OK) return idx;
        }
        ++i;
    }

    // Re-chain the segment boundaries and refresh the byte accounting.
    for (size_t i = 0; i + 1 < segments_.size(); ++i) {
        segments_[i]->endOffset = segments_[i + 1]->baseOffset;
    }
    if (!segments_.empty()) segments_.back()->endOffset = nextOffset_;
    int64_t total = 0;
    for (const auto& segment : segments_) total += static_cast<int64_t>(segmentSize(*segment));
    bytes_ = total;
    return Status::OK;
}

PartitionLog::Status PartitionLog::removeAll(std::string* error) {
    closeAll();
    DIR* dp = opendir(path_.c_str());
    if (dp) {
        struct dirent* entry;
        while ((entry = readdir(dp)) != nullptr) {
            std::string name = entry->d_name;
            if (name == "." || name == "..") continue;
            ::unlink((path_ + "/" + name).c_str());
        }
        closedir(dp);
    }
    if (::rmdir(path_.c_str()) != 0 && errno != ENOENT) {
        if (error) *error = std::string("rmdir: ") + std::strerror(errno);
        return PartitionLog::Status::IO_ERROR;
    }
    path_.clear();
    return PartitionLog::Status::OK;
}

} // namespace Kafka
