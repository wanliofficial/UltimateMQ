#include "KafkaCodec.h"
#include "KafkaBroker.h"
#include "KafkaErrors.h"
#include <cstring>
#if defined(FLOWMQ_WITH_ZLIB)
#include <zlib.h>
#endif
#if defined(FLOWMQ_WITH_ZSTD)
#include <zstd.h>
#endif

namespace Kafka {
namespace Codec {
namespace {

[[noreturn]] void corrupt(const char* message) {
    throw BrokerError(Error::CORRUPT_MESSAGE, message);
}

inline uint32_t readLE32(const uint8_t* data) {
    return static_cast<uint32_t>(data[0]) | (static_cast<uint32_t>(data[1]) << 8) |
           (static_cast<uint32_t>(data[2]) << 16) | (static_cast<uint32_t>(data[3]) << 24);
}

inline uint32_t readBE32(const uint8_t* data) {
    return (static_cast<uint32_t>(data[0]) << 24) | (static_cast<uint32_t>(data[1]) << 16) |
           (static_cast<uint32_t>(data[2]) << 8) | static_cast<uint32_t>(data[3]);
}

// xxHash32 (https://github.com/Cyan4973/xxHash). The LZ4 frame format uses it
// for both the header descriptor and the optional content checksum, and Kafka
// validates the header one, so a corrupt frame is reported instead of being
// silently misparsed.
uint32_t xxh32(const uint8_t* data, size_t length, uint32_t seed) {
    constexpr uint32_t PRIME1 = 0x9E3779B1u;
    constexpr uint32_t PRIME2 = 0x85EBCA77u;
    constexpr uint32_t PRIME3 = 0xC2B2AE3Du;
    constexpr uint32_t PRIME4 = 0x27D4EB2Fu;
    constexpr uint32_t PRIME5 = 0x165667B1u;
    auto rotate = [](uint32_t value, int bits) {
        return (value << bits) | (value >> (32 - bits));
    };
    const uint8_t* cursor = data;
    const uint8_t* const end = data + length;
    uint32_t hash = 0;
    if (length >= 16) {
        uint32_t lane1 = seed + PRIME1 + PRIME2;
        uint32_t lane2 = seed + PRIME2;
        uint32_t lane3 = seed;
        uint32_t lane4 = seed - PRIME1;
        const uint8_t* const limit = end - 16;
        do {
            lane1 = rotate(lane1 + readLE32(cursor) * PRIME2, 13) * PRIME1;
            cursor += 4;
            lane2 = rotate(lane2 + readLE32(cursor) * PRIME2, 13) * PRIME1;
            cursor += 4;
            lane3 = rotate(lane3 + readLE32(cursor) * PRIME2, 13) * PRIME1;
            cursor += 4;
            lane4 = rotate(lane4 + readLE32(cursor) * PRIME2, 13) * PRIME1;
            cursor += 4;
        } while (cursor <= limit);
        hash = rotate(lane1, 1) + rotate(lane2, 7) + rotate(lane3, 12) + rotate(lane4, 18);
    } else {
        hash = seed + PRIME5;
    }
    hash += static_cast<uint32_t>(length);
    while (end - cursor >= 4) {
        hash = rotate(hash + readLE32(cursor) * PRIME3, 17) * PRIME4;
        cursor += 4;
    }
    while (cursor < end) {
        hash = rotate(hash + (*cursor) * PRIME5, 11) * PRIME1;
        ++cursor;
    }
    hash ^= hash >> 15;
    hash *= PRIME2;
    hash ^= hash >> 13;
    hash *= PRIME3;
    hash ^= hash >> 16;
    return hash;
}

#if defined(FLOWMQ_WITH_ZLIB)
// gzip-wrapped (RFC 1952) payload, inflated with a bounded output window.
std::vector<uint8_t> gzipDecompress(const std::vector<uint8_t>& input) {
    z_stream stream{};
    if (inflateInit2(&stream, 16 + MAX_WBITS) != Z_OK) {
        corrupt("cannot initialize gzip decompressor");
    }
    stream.next_in = const_cast<Bytef*>(input.data());
    stream.avail_in = static_cast<uInt>(input.size());
    std::vector<uint8_t> output;
    uint8_t buffer[16384];
    int result = Z_OK;
    while (result != Z_STREAM_END) {
        stream.next_out = buffer;
        stream.avail_out = sizeof(buffer);
        result = inflate(&stream, Z_NO_FLUSH);
        if (result != Z_OK && result != Z_STREAM_END) {
            inflateEnd(&stream);
            corrupt("gzip decompression failed");
        }
        output.insert(output.end(), buffer, buffer + (sizeof(buffer) - stream.avail_out));
        if (output.size() > MAX_DECOMPRESSED_BYTES) {
            inflateEnd(&stream);
            corrupt("gzip decompressed payload too large");
        }
    }
    inflateEnd(&stream);
    return output;
}
#endif // FLOWMQ_WITH_ZLIB

// ---- snappy ---------------------------------------------------------------
//
// Kafka wraps snappy in the xerial stream format so that a batch can be split
// into independently compressed blocks; a bare snappy block is accepted too,
// since that is what a producer without xerial support emits.

constexpr uint8_t XERIAL_MAGIC[16] = {0x82, 'S',  'N',  'A',  'P',  'P',  'Y',  0x00,
                                      0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01};

//! Consume the varint length preamble of a snappy block; returns it and sets
//! \p headerBytes to the preamble size.
size_t snappyPreamble(const uint8_t* data, size_t size, size_t& headerBytes) {
    size_t length = 0;
    size_t shift = 0;
    size_t index = 0;
    while (true) {
        if (index >= size || shift > 28) corrupt("invalid snappy length preamble");
        const uint8_t byte = data[index++];
        length |= static_cast<size_t>(byte & 0x7F) << shift;
        if ((byte & 0x80) == 0) break;
        shift += 7;
    }
    headerBytes = index;
    return length;
}

//! Decode one snappy block, appending to \p output. Copies are byte-at-a-time
//! because snappy permits overlapping runs (offset < length).
void snappyDecodeBlock(const uint8_t* data, size_t size, std::vector<uint8_t>& output) {
    size_t headerBytes = 0;
    const size_t declared = snappyPreamble(data, size, headerBytes);
    if (declared > MAX_DECOMPRESSED_BYTES) corrupt("snappy payload too large");
    const size_t start = output.size();
    output.reserve(start + declared);
    const uint8_t* cursor = data + headerBytes;
    const uint8_t* const end = data + size;
    while (cursor < end) {
        const uint8_t tag = *cursor++;
        const uint8_t kind = tag & 0x03;
        if (kind == 0) {
            size_t length = tag >> 2;
            if (length < 60) {
                ++length;
            } else {
                const size_t extraBytes = length - 59; // 1..4 little-endian bytes
                if (static_cast<size_t>(end - cursor) < extraBytes) {
                    corrupt("truncated snappy literal length");
                }
                size_t value = 0;
                for (size_t i = 0; i < extraBytes; ++i) {
                    value |= static_cast<size_t>(cursor[i]) << (8 * i);
                }
                cursor += extraBytes;
                length = value + 1;
            }
            if (length > static_cast<size_t>(end - cursor)) corrupt("truncated snappy literal");
            output.insert(output.end(), cursor, cursor + length);
            cursor += length;
        } else {
            size_t length = 0;
            size_t offset = 0;
            if (kind == 1) {
                if (end - cursor < 1) corrupt("truncated snappy copy");
                length = 4 + ((tag >> 2) & 0x07);
                offset = (static_cast<size_t>(tag >> 5) << 8) | cursor[0];
                cursor += 1;
            } else if (kind == 2) {
                if (end - cursor < 2) corrupt("truncated snappy copy");
                length = static_cast<size_t>(tag >> 2) + 1;
                offset = static_cast<size_t>(cursor[0]) | (static_cast<size_t>(cursor[1]) << 8);
                cursor += 2;
            } else {
                if (end - cursor < 4) corrupt("truncated snappy copy");
                length = static_cast<size_t>(tag >> 2) + 1;
                offset = readLE32(cursor);
                cursor += 4;
            }
            if (offset == 0 || offset > output.size() - start) {
                corrupt("invalid snappy copy offset");
            }
            const size_t from = output.size() - offset;
            for (size_t i = 0; i < length; ++i) output.push_back(output[from + i]);
        }
        if (output.size() - start > declared) corrupt("snappy output exceeds declared length");
    }
    if (output.size() - start != declared) corrupt("snappy output length mismatch");
}

std::vector<uint8_t> snappyDecompress(const std::vector<uint8_t>& input) {
    std::vector<uint8_t> output;
    if (input.size() >= sizeof(XERIAL_MAGIC) &&
        std::memcmp(input.data(), XERIAL_MAGIC, sizeof(XERIAL_MAGIC)) == 0) {
        size_t position = sizeof(XERIAL_MAGIC);
        while (position < input.size()) {
            if (input.size() - position < 4) corrupt("truncated xerial snappy block header");
            const size_t blockSize = readBE32(input.data() + position);
            position += 4;
            if (blockSize > input.size() - position) corrupt("truncated xerial snappy block");
            snappyDecodeBlock(input.data() + position, blockSize, output);
            position += blockSize;
            if (output.size() > MAX_DECOMPRESSED_BYTES) corrupt("snappy payload too large");
        }
        return output;
    }
    snappyDecodeBlock(input.data(), input.size(), output);
    return output;
}

// ---- lz4 ------------------------------------------------------------------
//
// Kafka uses the LZ4 *frame* format (as of KIP-57), not raw blocks. Frames may
// declare linked blocks, in which case a match offset can reach back into the
// previous block; decoding every block into one growing buffer gives that for
// free.

constexpr uint32_t LZ4_FRAME_MAGIC = 0x184D2204u;
constexpr uint32_t LZ4_SKIPPABLE_MASK = 0xFFFFFFF0u;
constexpr uint32_t LZ4_SKIPPABLE_MAGIC = 0x184D2A50u;

//! Decode one LZ4 block, appending to \p output. Literals and matches are read
//! relative to \p output, so linked blocks share the previous window.
void lz4DecodeBlock(const uint8_t* data, size_t size, std::vector<uint8_t>& output) {
    const uint8_t* cursor = data;
    const uint8_t* const end = data + size;
    while (cursor < end) {
        const uint8_t token = *cursor++;
        size_t literalLength = token >> 4;
        if (literalLength == 15) {
            uint8_t extra = 0;
            do {
                if (cursor >= end) corrupt("truncated LZ4 literal length");
                extra = *cursor++;
                literalLength += extra;
            } while (extra == 255);
        }
        if (literalLength > static_cast<size_t>(end - cursor)) corrupt("truncated LZ4 literals");
        output.insert(output.end(), cursor, cursor + literalLength);
        cursor += literalLength;
        // A block whose last sequence has literals only ends here.
        if (cursor == end) break;
        if (end - cursor < 2) corrupt("truncated LZ4 match offset");
        const size_t offset = static_cast<size_t>(cursor[0]) | (static_cast<size_t>(cursor[1]) << 8);
        cursor += 2;
        if (offset == 0 || offset > output.size()) corrupt("invalid LZ4 match offset");
        size_t matchLength = token & 0x0F;
        if (matchLength == 15) {
            uint8_t extra = 0;
            do {
                if (cursor >= end) corrupt("truncated LZ4 match length");
                extra = *cursor++;
                matchLength += extra;
            } while (extra == 255);
        }
        matchLength += 4;
        const size_t from = output.size() - offset;
        for (size_t i = 0; i < matchLength; ++i) output.push_back(output[from + i]);
        if (output.size() > MAX_DECOMPRESSED_BYTES) corrupt("lz4 payload too large");
    }
}

std::vector<uint8_t> lz4Decompress(const std::vector<uint8_t>& input) {
    std::vector<uint8_t> output;
    size_t position = 0;
    while (position < input.size()) {
        if (input.size() - position < 4) corrupt("truncated LZ4 frame");
        const uint32_t magic = readLE32(input.data() + position);
        if ((magic & LZ4_SKIPPABLE_MASK) == LZ4_SKIPPABLE_MAGIC) {
            if (input.size() - position < 8) corrupt("truncated LZ4 skippable frame");
            const size_t skip = readLE32(input.data() + position + 4);
            position += 8;
            if (skip > input.size() - position) corrupt("truncated LZ4 skippable frame");
            position += skip;
            continue;
        }
        if (magic != LZ4_FRAME_MAGIC) corrupt("not an LZ4 frame");
        position += 4;
        if (input.size() - position < 3) corrupt("truncated LZ4 frame descriptor");
        const size_t descriptorStart = position;
        const uint8_t flags = input[position];
        const uint8_t blockDescriptor = input[position + 1];
        if ((flags >> 6) != 1) corrupt("unsupported LZ4 frame version");
        if ((flags & 0x02) != 0 || (blockDescriptor & 0x8F) != 0) {
            corrupt("reserved LZ4 frame bits set");
        }
        const bool blockIndependent = (flags & 0x20) != 0;
        (void)blockIndependent; // both layouts decode correctly here
        const bool blockChecksum = (flags & 0x10) != 0;
        const bool hasContentSize = (flags & 0x08) != 0;
        const bool contentChecksum = (flags & 0x04) != 0;
        const bool hasDictionary = (flags & 0x01) != 0;
        position += 2;
        if (hasContentSize) {
            if (input.size() - position < 8) corrupt("truncated LZ4 content size");
            position += 8;
        }
        if (hasDictionary) corrupt("LZ4 dictionary frames are not supported");
        if (input.size() - position < 1) corrupt("truncated LZ4 header checksum");
        const uint8_t headerChecksum = input[position];
        const uint8_t expectedChecksum =
            static_cast<uint8_t>((xxh32(input.data() + descriptorStart, position - descriptorStart, 0) >> 8) & 0xFF);
        if (headerChecksum != expectedChecksum) corrupt("LZ4 frame header checksum mismatch");
        ++position;

        const size_t contentStart = output.size();
        while (true) {
            if (input.size() - position < 4) corrupt("truncated LZ4 block header");
            const uint32_t rawSize = readLE32(input.data() + position);
            position += 4;
            if (rawSize == 0) break; // EndMark
            const bool stored = (rawSize & 0x80000000u) != 0;
            const size_t blockSize = rawSize & 0x7FFFFFFFu;
            if (blockSize == 0 || blockSize > input.size() - position) {
                corrupt("invalid LZ4 block size");
            }
            size_t consumed = blockSize;
            if (blockChecksum) {
                if (input.size() - position - blockSize < 4) corrupt("truncated LZ4 block checksum");
                const uint32_t expected = readLE32(input.data() + position + blockSize);
                if (xxh32(input.data() + position, blockSize, 0) != expected) {
                    corrupt("LZ4 block checksum mismatch");
                }
                consumed += 4;
            }
            if (stored) {
                output.insert(output.end(), input.begin() + static_cast<std::ptrdiff_t>(position),
                              input.begin() + static_cast<std::ptrdiff_t>(position + blockSize));
            } else {
                lz4DecodeBlock(input.data() + position, blockSize, output);
            }
            position += consumed;
            if (output.size() > MAX_DECOMPRESSED_BYTES) corrupt("lz4 payload too large");
        }
        if (contentChecksum) {
            if (input.size() - position < 4) corrupt("truncated LZ4 content checksum");
            const uint32_t expected = readLE32(input.data() + position);
            const size_t contentLength = output.size() - contentStart;
            if (contentLength != 0 &&
                xxh32(output.data() + contentStart, contentLength, 0) != expected) {
                corrupt("LZ4 content checksum mismatch");
            }
            position += 4;
        }
    }
    return output;
}

// ---- zstd -----------------------------------------------------------------

std::vector<uint8_t> zstdDecompress(const std::vector<uint8_t>& input) {
#if defined(FLOWMQ_WITH_ZSTD)
    ZSTD_DCtx* context = ZSTD_createDCtx();
    if (context == nullptr) corrupt("cannot allocate zstd context");
    ZSTD_inBuffer source{input.data(), input.size(), 0};
    std::vector<uint8_t> chunk(1u << 17);
    std::vector<uint8_t> output;
    size_t remaining = 1;
    while (source.pos < source.size) {
        ZSTD_outBuffer target{chunk.data(), chunk.size(), 0};
        remaining = ZSTD_decompressStream(context, &target, &source);
        if (ZSTD_isError(remaining)) {
            ZSTD_freeDCtx(context);
            corrupt("zstd decompression failed");
        }
        output.insert(output.end(), chunk.begin(),
                      chunk.begin() + static_cast<std::ptrdiff_t>(target.pos));
        if (output.size() > MAX_DECOMPRESSED_BYTES) {
            ZSTD_freeDCtx(context);
            corrupt("zstd payload too large");
        }
        // No progress with no input left means the frame ended early.
        if (target.pos == 0 && source.pos == source.size && remaining != 0) break;
    }
    ZSTD_freeDCtx(context);
    if (remaining != 0) corrupt("truncated zstd frame");
    return output;
#else
    (void)input;
    throw BrokerError(Error::UNKNOWN_COMPRESSION_TYPE,
                      "zstd batches require a build with libzstd");
#endif
}

} // namespace

const char* name(Type type) {
    switch (type) {
    case Type::NONE: return "none";
    case Type::GZIP: return "gzip";
    case Type::SNAPPY: return "snappy";
    case Type::LZ4: return "lz4";
    case Type::ZSTD: return "zstd";
    }
    return "unknown";
}

bool isSupported(Type type) {
    switch (type) {
    case Type::NONE:
    case Type::SNAPPY:
    case Type::LZ4:
        return true;
    case Type::GZIP:
#if defined(FLOWMQ_WITH_ZLIB)
        return true;
#else
        return false;
#endif
    case Type::ZSTD:
#if defined(FLOWMQ_WITH_ZSTD)
        return true;
#else
        return false;
#endif
    }
    return false;
}

std::vector<uint8_t> decompress(Type type, const std::vector<uint8_t>& input) {
    switch (type) {
    case Type::NONE:
        return input;
    case Type::GZIP:
#if defined(FLOWMQ_WITH_ZLIB)
        return gzipDecompress(input);
#else
        throw BrokerError(Error::UNKNOWN_COMPRESSION_TYPE,
                          "gzip batches require a build with zlib");
#endif
    case Type::SNAPPY:
        return snappyDecompress(input);
    case Type::LZ4:
        return lz4Decompress(input);
    case Type::ZSTD:
        return zstdDecompress(input);
    }
    throw BrokerError(Error::UNKNOWN_COMPRESSION_TYPE, "unsupported compression codec");
}

} // namespace Codec
} // namespace Kafka
