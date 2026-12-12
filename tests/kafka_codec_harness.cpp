// Standalone driver for the Kafka decompression codecs: reads a compressed
// payload, decodes it and compares against the expected bytes. Built out of
// tree by the codec fuzz/corpus generator; not part of the test suite.
#include "KafkaCodec.h"
#include "KafkaBroker.h"
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iterator>
#include <string>
#include <vector>

static std::vector<uint8_t> slurp(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    return std::vector<uint8_t>(std::istreambuf_iterator<char>(in),
                                std::istreambuf_iterator<char>());
}

int main(int argc, char** argv) {
    if (argc < 3) {
        std::fprintf(stderr, "usage: %s <codec> <compressed> [expected]\n", argv[0]);
        return 2;
    }
    const std::string codecName = argv[1];
    Kafka::Codec::Type type = Kafka::Codec::Type::NONE;
    if (codecName == "gzip") type = Kafka::Codec::Type::GZIP;
    else if (codecName == "snappy") type = Kafka::Codec::Type::SNAPPY;
    else if (codecName == "lz4") type = Kafka::Codec::Type::LZ4;
    else if (codecName == "zstd") type = Kafka::Codec::Type::ZSTD;
    else {
        std::fprintf(stderr, "unknown codec %s\n", codecName.c_str());
        return 2;
    }
    const std::vector<uint8_t> input = slurp(argv[2]);
    try {
        const std::vector<uint8_t> decoded = Kafka::Codec::decompress(type, input);
        if (argc > 3) {
            const std::vector<uint8_t> expected = slurp(argv[3]);
            if (decoded != expected) {
                std::printf("MISMATCH got=%zu expected=%zu\n", decoded.size(), expected.size());
                size_t at = 0;
                while (at < decoded.size() && at < expected.size() && decoded[at] == expected[at]) ++at;
                std::printf("first difference at byte %zu\n", at);
                return 1;
            }
            std::printf("OK %zu bytes\n", decoded.size());
            return 0;
        }
        std::fwrite(decoded.data(), 1, decoded.size(), stdout);
        return 0;
    } catch (const Kafka::BrokerError& error) {
        std::printf("ERROR %d %s\n", error.code, error.what());
        return 3;
    } catch (const std::exception& error) {
        std::printf("EXCEPTION %s\n", error.what());
        return 4;
    }
}
