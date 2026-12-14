#include <gtest/gtest.h>
#include "../src/KafkaBroker.h"
#include "../src/KafkaCodec.h"
#include "../src/KafkaErrors.h"

namespace Kafka {
namespace {

// The vectors below were produced by real client-side encoders (kafka-python's
// snappy framing, python-lz4 and python-zstandard) for the 168-byte payload
// "umq kafka codec test " repeated eight times. Keeping them as literals
// means the decoder is tested without any compression library being installed
// for the test build, and pins the exact byte layouts Kafka clients emit.
std::vector<uint8_t> payload() {
    std::vector<uint8_t> data;
    const std::string unit = "umq kafka codec test ";
    for (int i = 0; i < 8; ++i) data.insert(data.end(), unit.begin(), unit.end());
    return data;
}

std::vector<uint8_t> bytes(std::initializer_list<int> values) {
    std::vector<uint8_t> out;
    out.reserve(values.size());
    for (int value : values) out.push_back(static_cast<uint8_t>(value));
    return out;
}

TEST(KafkaCodecTest, DecodesXerialSnappyStream) {
    // 16-byte xerial header (0x82 "SNAPPY", version 1, compatible 1) followed
    // by one length-prefixed snappy block.
    const std::vector<uint8_t> compressed = bytes({
        130, 83, 78, 65, 80, 80, 89, 0, 0, 0, 0, 1,
        0, 0, 0, 1, 0, 0, 0, 33, 168, 1, 80, 117,
        109, 113, 32, 107, 97, 102, 107, 97, 32, 99, 111, 100,
        101, 99, 32, 116, 101, 115, 116, 32, 254, 21, 0, 254,
        21, 0, 74, 21, 0});
    EXPECT_EQ(Codec::decompress(Codec::Type::SNAPPY, compressed), payload());
}

TEST(KafkaCodecTest, DecodesBareSnappyBlock) {
    // The same block without the xerial wrapper: a producer without xerial
    // support (or Kafka's own "snappy-java" raw mode) emits this.
    const std::vector<uint8_t> compressed = bytes({
        168, 1, 80, 117, 109, 113, 32, 107, 97, 102, 107, 97,
        32, 99, 111, 100, 101, 99, 32, 116, 101, 115, 116, 32,
        254, 21, 0, 254, 21, 0, 74, 21, 0});
    EXPECT_EQ(Codec::decompress(Codec::Type::SNAPPY, compressed), payload());
}

TEST(KafkaCodecTest, DecodesLz4FrameWithChecksums) {
    // Frame with block and content checksums enabled; the decoder validates the
    // xxHash32 of both the frame descriptor and the decompressed content.
    const std::vector<uint8_t> compressed = bytes({
        4, 34, 77, 24, 124, 64, 168, 0, 0, 0, 0, 0,
        0, 0, 219, 32, 0, 0, 0, 255, 6, 117, 109, 113,
        32, 107, 97, 102, 107, 97, 32, 99, 111, 100, 101, 99,
        32, 116, 101, 115, 116, 32, 21, 0, 123, 80, 116, 101,
        115, 116, 32, 33, 40, 238, 48, 0, 0, 0, 0, 18,
        69, 13, 236});
    EXPECT_EQ(Codec::decompress(Codec::Type::LZ4, compressed), payload());
}

TEST(KafkaCodecTest, DecodesLz4FrameWithoutContentSize) {
    // No content-size field in the descriptor: the decoder must not assume one.
    const std::vector<uint8_t> compressed = bytes({
        4, 34, 77, 24, 112, 64, 173, 32, 0, 0, 0, 255,
        6, 117, 109, 113, 32, 107, 97, 102, 107, 97, 32, 99,
        111, 100, 101, 99, 32, 116, 101, 115, 116, 32, 21, 0,
        123, 80, 116, 101, 115, 116, 32, 33, 40, 238, 48, 0,
        0, 0, 0});
    EXPECT_EQ(Codec::decompress(Codec::Type::LZ4, compressed), payload());
}

TEST(KafkaCodecTest, DecodesZstdFrame) {
    const std::vector<uint8_t> compressed = bytes({
        40, 181, 47, 253, 4, 104, 237, 0, 0, 176, 117, 109,
        113, 32, 107, 97, 102, 107, 97, 32, 99, 111, 100, 101,
        99, 32, 116, 101, 115, 116, 32, 117, 1, 0, 30, 72,
        205, 38, 228, 175, 65, 185});
    if (!Codec::isSupported(Codec::Type::ZSTD)) {
        EXPECT_THROW(Codec::decompress(Codec::Type::ZSTD, compressed), BrokerError);
        return;
    }
    EXPECT_EQ(Codec::decompress(Codec::Type::ZSTD, compressed), payload());
}

TEST(KafkaCodecTest, DecodesGzipFrame) {
    const std::vector<uint8_t> compressed = bytes({
        31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 43, 205,
        45, 84, 200, 78, 76, 203, 78, 84, 72, 206, 79, 73,
        77, 86, 40, 73, 45, 46, 81, 40, 29, 124, 130, 0,
        129, 229, 87, 104, 168, 0, 0, 0});
    if (!Codec::isSupported(Codec::Type::GZIP)) {
        EXPECT_THROW(Codec::decompress(Codec::Type::GZIP, compressed), BrokerError);
        return;
    }
    EXPECT_EQ(Codec::decompress(Codec::Type::GZIP, compressed), payload());
}

TEST(KafkaCodecTest, RejectsCorruptPayloads) {
    // A damaged frame descriptor must not be trusted: the xxHash32 header
    // checksum catches it before any block is read.
    const std::vector<uint8_t> badHeader = bytes({
        4, 34, 77, 24, 151, 64, 192, 0, 0, 0, 0, 0, 0, 0, 95, 35, 0, 0, 0, 255, 9, 102, 108,
        111, 119, 109, 113, 32, 107, 97, 102, 107, 97, 32, 99, 111, 100, 101, 99, 32, 116, 101,
        115, 116, 32, 24, 0, 144, 80, 116, 101, 115, 116, 32, 0, 0, 0, 0});
    EXPECT_THROW(Codec::decompress(Codec::Type::LZ4, badHeader), BrokerError);
    // Truncated snappy and lz4 payloads, and bytes that are not a frame at all.
    EXPECT_THROW(Codec::decompress(Codec::Type::SNAPPY, bytes({192, 1, 92, 102})), BrokerError);
    EXPECT_THROW(Codec::decompress(Codec::Type::LZ4, bytes({4, 34, 77, 24, 96, 64})), BrokerError);
    EXPECT_THROW(Codec::decompress(Codec::Type::LZ4, bytes({0, 1, 2, 3, 4, 5})), BrokerError);
}

TEST(KafkaCodecTest, CodecTypeFromAttributes) {
    EXPECT_TRUE(Codec::isSupported(Codec::Type::NONE));
    EXPECT_TRUE(Codec::isSupported(Codec::Type::SNAPPY));
    EXPECT_TRUE(Codec::isSupported(Codec::Type::LZ4));
    EXPECT_STREQ(Codec::name(Codec::Type::SNAPPY), "snappy");
    EXPECT_STREQ(Codec::name(Codec::Type::LZ4), "lz4");
    // None is a pass-through, not an error.
    EXPECT_EQ(Codec::decompress(Codec::Type::NONE, payload()), payload());
}

} // namespace
} // namespace Kafka
