#ifndef KAFKA_CODEC_H
#define KAFKA_CODEC_H

#include <cstddef>
#include <cstdint>
#include <vector>

namespace Kafka {
namespace Codec {

//! Kafka record-batch compression codecs, i.e. the low three bits of the
//! RecordBatch attributes field. Only decoding is implemented: the broker
//! stores records individually and always answers Fetch uncompressed, which
//! every client accepts whichever codec it produced with.
enum class Type : int16_t {
    NONE = 0,
    GZIP = 1,
    SNAPPY = 2,
    LZ4 = 3,
    ZSTD = 4,
};

//! Upper bound on a decompressed batch payload. A batch that inflates past this
//! is almost certainly a decompression bomb; the record loop would reject it
//! anyway, but only after it had been materialised.
constexpr size_t MAX_DECOMPRESSED_BYTES = 256u * 1024u * 1024u;

//! Whether this build can decode \p type. gzip needs zlib and zstd needs
//! libzstd (both optional at configure time); snappy and lz4 are built in.
bool isSupported(Type type);

//! Decode a compressed batch payload. Throws BrokerError with
//! UNKNOWN_COMPRESSION_TYPE when the build lacks the codec and CORRUPT_MESSAGE
//! when the payload is malformed.
std::vector<uint8_t> decompress(Type type, const std::vector<uint8_t>& input);

//! Name used in log messages, e.g. "lz4".
const char* name(Type type);

} // namespace Codec
} // namespace Kafka

#endif
