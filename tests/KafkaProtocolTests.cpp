#include <gtest/gtest.h>
#include "../src/KafkaConnection.h"
#include "../src/KafkaErrors.h"
#include "../src/KafkaProtocol.h"
#include "../src/KafkaWire.h"

namespace Kafka {
namespace {

std::vector<Record> sampleRecords() {
    Record first;
    first.offset = 4;
    first.timestamp = 1000;
    first.key = std::vector<uint8_t>{'k'};
    first.value = std::vector<uint8_t>{'v'};
    first.headers = {{"h", {1, 2, 3}}};
    Record second;
    second.offset = 5;
    second.timestamp = 1010;
    second.value = std::vector<uint8_t>{};
    return {first, second};
}

} // namespace

TEST(KafkaProtocolTest, RecordBatchRoundTripPreservesNullAndHeaders) {
    const std::vector<Record> input = sampleRecords();
    const std::vector<uint8_t> batch = encodeMessageSet(input, 2);
    const std::vector<ProducedRecord> output = decodeProduceRecords(batch, 3, 1024);
    ASSERT_EQ(output.size(), input.size());
    EXPECT_EQ(output[0].timestamp, 1000);
    EXPECT_EQ(output[0].key, input[0].key);
    EXPECT_EQ(output[0].value, input[0].value);
    ASSERT_EQ(output[0].headers.size(), 1U);
    EXPECT_EQ(output[0].headers[0].key, "h");
    EXPECT_EQ(output[0].headers[0].value, (std::vector<uint8_t>{1, 2, 3}));
    EXPECT_FALSE(output[1].key.has_value());
    EXPECT_TRUE(output[1].value.has_value());
    EXPECT_TRUE(output[1].value->empty());
}

TEST(KafkaProtocolTest, RecordBatchTimestampDeltaIsVarlong) {
    // The v2 record format carries timestampDelta as a varlong: records whose
    // timestamps span more than int32 milliseconds (~24.8 days) inside one
    // batch must survive the encode/decode round trip untruncated.
    Record first;
    first.offset = 100;
    first.timestamp = 0;
    first.value = std::vector<uint8_t>{'a'};
    Record second;
    second.offset = 101;
    second.timestamp = 5000000000LL; // ~58 days after the first record
    second.value = std::vector<uint8_t>{'b'};
    const std::vector<Record> input = {first, second};

    const std::vector<uint8_t> batch = encodeMessageSet(input, 2);
    const std::vector<ProducedRecord> output = decodeProduceRecords(batch, 3, 4096);
    ASSERT_EQ(output.size(), input.size());
    EXPECT_EQ(output[0].timestamp, 0);
    EXPECT_EQ(output[1].timestamp, 5000000000LL);
}

TEST(KafkaProtocolTest, LegacyMessageRoundTrip) {
    const std::vector<Record> input = sampleRecords();
    for (int16_t version : {int16_t(0), int16_t(1)}) {
        const std::vector<uint8_t> messages = encodeMessageSet(input, version);
        const std::vector<ProducedRecord> output = decodeProduceRecords(messages, version, 1024);
        ASSERT_EQ(output.size(), input.size());
        EXPECT_EQ(output[0].key, input[0].key);
        EXPECT_EQ(output[0].value, input[0].value);
        EXPECT_FALSE(output[1].key.has_value());
        if (version == 1) EXPECT_EQ(output[0].timestamp, input[0].timestamp);
    }
}

TEST(KafkaProtocolTest, DecodesMinimumSizeRecordBatch) {
    const std::vector<uint8_t> batch = {
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x3a, 0x00, 0x00, 0x00, 0x00,
        0x02, 0x8a, 0x65, 0xa9, 0x0a, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0xa2, 0x16,
        0x4d, 0x13, 0x13, 0x00, 0x00, 0x01, 0xa2, 0x16,
        0x4d, 0x13, 0x13, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x01, 0x10, 0x00, 0x00,
        0x00, 0x02, 0x6b, 0x02, 0x76, 0x00,
    };
    const std::vector<ProducedRecord> output = decodeProduceRecords(batch, 3, 1024, true);
    ASSERT_EQ(output.size(), 1U);
    EXPECT_EQ(output[0].key, (std::vector<uint8_t>{'k'}));
    EXPECT_EQ(output[0].value, (std::vector<uint8_t>{'v'}));
    EXPECT_EQ(output[0].producerID, 2);
    EXPECT_EQ(output[0].producerEpoch, 0);
    EXPECT_EQ(output[0].sequence, 0);
    EXPECT_THROW(decodeProduceRecords(batch, 3, 69), BrokerError);
}

TEST(KafkaProtocolTest, RejectsCorruptBatchAndTruncatedMessageSet) {
    std::vector<uint8_t> batch = encodeMessageSet(sampleRecords(), 2);
    batch.back() ^= 1;
    EXPECT_THROW(decodeProduceRecords(batch, 3, 1024), BrokerError);
    EXPECT_THROW(decodeProduceRecords(std::vector<uint8_t>{1, 2, 3}, 3, 1024), BrokerError);
}

TEST(KafkaProtocolTest, EncodesSingleRecordControlBatchesWithV0Key) {
    Record abort;
    abort.offset = 7;
    abort.timestamp = 1000;
    abort.producerID = 42;
    abort.producerEpoch = 3;
    abort.sequence = 0;
    abort.transactional = true;
    abort.control = true;
    Record commit = abort;
    commit.offset = 8;
    commit.controlCommit = true;
    const std::vector<uint8_t> bytes = encodeMessageSet({abort, commit}, 4);
    Reader batches(bytes);
    std::vector<std::vector<uint8_t>> encodedBatches;
    for (int16_t expectedType : {int16_t(0), int16_t(1)}) {
        const size_t batchStart = bytes.size() - batches.remaining();
        const int64_t baseOffset = batches.readInt64();
        const int32_t length = batches.readInt32();
        EXPECT_EQ(baseOffset, expectedType == 0 ? 7 : 8);
        EXPECT_EQ(length, 60);
        ASSERT_GE(length, 49);
        ASSERT_LE(batchStart + 12 + static_cast<size_t>(length), bytes.size());
        encodedBatches.push_back(std::vector<uint8_t>(
            bytes.begin() + static_cast<std::ptrdiff_t>(batchStart),
            bytes.begin() + static_cast<std::ptrdiff_t>(batchStart + 12 + length)));
        (void)batches.readRaw(static_cast<size_t>(length));
        Reader body(encodedBatches.back());
        (void)body.readRaw(21);
        EXPECT_EQ(body.readInt16(), 0x30);
        EXPECT_EQ(body.readInt32(), 0);
        EXPECT_EQ(body.readInt64(), 1000);
        EXPECT_EQ(body.readInt64(), 1000);
        EXPECT_EQ(body.readInt64(), 42);
        EXPECT_EQ(body.readInt16(), 3);
        EXPECT_EQ(body.readInt32(), 0);
        EXPECT_EQ(body.readInt32(), 1);
        const int32_t recordLength = body.readVarint();
        Reader record(body.readRaw(static_cast<size_t>(recordLength)));
        (void)record.readInt8();
        EXPECT_EQ(record.readVarint(), 0);
        EXPECT_EQ(record.readVarint(), 0);
        ASSERT_EQ(record.readVarint(), 4);
        const std::vector<uint8_t> keyBytes = record.readRaw(4);
        EXPECT_EQ(keyBytes, (std::vector<uint8_t>{0, 0, 0, static_cast<uint8_t>(expectedType)}));
        Reader key(keyBytes);
        EXPECT_EQ(key.readInt16(), 0);
        EXPECT_EQ(key.readInt16(), expectedType);
        EXPECT_EQ(record.readVarint(), -1);
        EXPECT_EQ(record.readVarint(), 0);
        EXPECT_EQ(record.remaining(), 0U);
        EXPECT_EQ(baseOffset, expectedType == 0 ? 7 : 8);
    }
    EXPECT_EQ(batches.remaining(), 0U);
    for (const auto& batch : encodedBatches) {
        EXPECT_THROW(decodeProduceRecords(batch, 3, 1024, true), BrokerError);
    }
    EXPECT_EQ(encodeMessageSet({abort, commit}, 1).size(), 0U);
}

// Drive the production OffsetFetch handler and decode its flexible response.
// nullopt requests all committed partitions; an empty vector requests none.
using OffsetRows = std::map<int32_t, std::pair<int64_t, int16_t>>;
static OffsetRows fetchOffsetRows(Broker& broker, int16_t version, bool requireStable,
                                  const std::string& group,
                                  const std::optional<std::vector<int32_t>>& partitions) {
    Writer w;
    if (version >= 8) w.writeCompactArrayLength(1);
    w.writeCompactString(group);
    if (version >= 9) { w.writeCompactNullableString(nullptr); w.writeInt32(-1); }
    if (!partitions || partitions->empty()) {
        w.writeUnsignedVarint(partitions ? 1 : 0); // compact empty vs null
    } else {
        w.writeCompactArrayLength(1);
        w.writeCompactString("events");
        w.writeCompactArrayLength(partitions->size());
        for (int32_t partition : *partitions) w.writeInt32(partition);
        w.writeUnsignedVarint(0); // topic tags
    }
    if (version >= 8) w.writeUnsignedVarint(0); // group tags
    if (version >= 7) w.writeBoolean(requireStable);
    w.writeUnsignedVarint(0);
    Reader in(w.finish());
    Session session;
    Reader r(handleRequest(broker, nullptr, session, -1, {9, version, 17, "test"}, in));
    EXPECT_EQ(in.remaining(), 0U);
    EXPECT_EQ(r.readInt32(), 17);
    EXPECT_EQ(r.readUnsignedVarint(), 0U); // header tags
    EXPECT_EQ(r.readInt32(), 0); // throttle
    if (version >= 8) {
        EXPECT_EQ(r.readCompactArrayLength(), 1);
        EXPECT_EQ(r.readCompactString(), group);
    }
    OffsetRows rows;
    const int32_t topics = r.readCompactArrayLength();
    for (int32_t i = 0; i < topics; ++i) {
        EXPECT_EQ(r.readCompactString(), "events");
        const int32_t count = r.readCompactArrayLength();
        for (int32_t j = 0; j < count; ++j) {
            const int32_t partition = r.readInt32();
            const int64_t offset = r.readInt64();
            const int32_t epoch = r.readInt32();
            (void)r.readCompactNullableString();
            const int16_t error = r.readInt16();
            if (error != 0) EXPECT_EQ(epoch, -1);
            EXPECT_TRUE(rows.emplace(partition, std::make_pair(offset, error)).second);
            EXPECT_EQ(r.readUnsignedVarint(), 0U);
        }
        EXPECT_EQ(r.readUnsignedVarint(), 0U);
    }
    EXPECT_EQ(r.readInt16(), 0); // partition errors are not group errors
    if (version >= 8) EXPECT_EQ(r.readUnsignedVarint(), 0U);
    EXPECT_EQ(r.readUnsignedVarint(), 0U);
    EXPECT_EQ(r.remaining(), 0U);
    return rows;
}

TEST(KafkaProtocolTest, OffsetFetchRequiresStableTransactionalOffsets) {
    Broker broker;
    broker.createTopic("events", 3, 1, {}, {});
    broker.commitOffset("g", -1, "", "events", 0, 7, "", 0);
    broker.commitOffset("g", -1, "", "events", 1, 9, "");
    broker.commitOffset("other", -1, "", "events", 0, 42, "");
    const auto producer = broker.initProducerID("tx", 60000, "client");
    const std::vector<int32_t> requested{0, 1, 2};
    const OffsetRows committed{{0, {7, 0}}, {1, {9, 0}}, {2, {-1, 0}}};
    const OffsetRows unstable{{0, {-1, 88}}, {1, {9, 0}}, {2, {-1, 88}}};
    for (bool commit : {false, true}) {
        broker.addOffsetsToTxn("tx", producer.producerID, producer.producerEpoch, "g", "");
        for (int32_t p : {0, 2}) {
            broker.txnOffsetCommit("tx", producer.producerID, producer.producerEpoch, -1, "", "",
                                   "g", "events", p, 12, "");
        }
        EXPECT_EQ(fetchOffsetRows(broker, 6, false, "g", requested), committed);
        for (int16_t version : {7, 8, 9}) {
            SCOPED_TRACE(version);
            EXPECT_EQ(fetchOffsetRows(broker, version, false, "g", requested), committed);
            EXPECT_EQ(fetchOffsetRows(broker, version, true, "g", requested), unstable);
            // Classic coordinator: null Topics enumerates previously committed keys.
            EXPECT_EQ(fetchOffsetRows(broker, version, true, "g", std::nullopt),
                      (OffsetRows{{0, {-1, 88}}, {1, {9, 0}}}));
            EXPECT_TRUE(fetchOffsetRows(broker, version, true, "g", std::vector<int32_t>{}).empty());
            EXPECT_EQ(fetchOffsetRows(broker, version, true, "other", std::nullopt),
                      (OffsetRows{{0, {42, 0}}}));
        }
        broker.endTxn("tx", producer.producerID, producer.producerEpoch, commit, "");
        EXPECT_EQ(fetchOffsetRows(broker, 7, true, "g", requested),
                  commit ? (OffsetRows{{0, {12, 0}}, {1, {9, 0}}, {2, {12, 0}}}) : committed);
    }
}

} // namespace Kafka
