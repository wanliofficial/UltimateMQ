#include <cstdio>
#include "KafkaConnection.h"
#include "KafkaErrors.h"
#include "KafkaProtocol.h"
#include "Scram.h"
#include "Log.h"
#include <algorithm>
#include <chrono>
#include <cerrno>
#include <cstring>
#include <cctype>
#include <limits>
#include <thread>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/statvfs.h>
#include <unistd.h>

namespace Kafka {
namespace {

struct APIRange {
    int16_t key;
    int16_t minimum;
    int16_t maximum;
};

constexpr int16_t PRODUCE = 0;
constexpr int16_t FETCH = 1;
constexpr int16_t LIST_OFFSETS = 2;
constexpr int16_t METADATA = 3;
constexpr int16_t OFFSET_COMMIT = 8;
constexpr int16_t OFFSET_FETCH = 9;
constexpr int16_t FIND_COORDINATOR = 10;
constexpr int16_t JOIN_GROUP = 11;
constexpr int16_t HEARTBEAT = 12;
constexpr int16_t LEAVE_GROUP = 13;
constexpr int16_t SYNC_GROUP = 14;
constexpr int16_t DESCRIBE_GROUPS = 15;
constexpr int16_t LIST_GROUPS = 16;
constexpr int16_t SASL_HANDSHAKE = 17;
constexpr int16_t API_VERSIONS = 18;
constexpr int16_t CREATE_TOPICS = 19;
constexpr int16_t DELETE_TOPICS = 20;
constexpr int16_t DELETE_RECORDS = 21;
constexpr int16_t INIT_PRODUCER_ID = 22;
constexpr int16_t OFFSET_FOR_LEADER_EPOCH = 23;
constexpr int16_t ADD_PARTITIONS_TO_TXN = 24;
constexpr int16_t ADD_OFFSETS_TO_TXN = 25;
constexpr int16_t END_TXN = 26;
constexpr int16_t WRITE_TXN_MARKERS = 27;
constexpr int16_t TXN_OFFSET_COMMIT = 28;
constexpr int16_t DESCRIBE_CONFIGS = 32;
constexpr int16_t ALTER_CONFIGS = 33;
constexpr int16_t INCREMENTAL_ALTER_CONFIGS = 44;
constexpr int16_t DESCRIBE_LOG_DIRS = 35;
constexpr int16_t SASL_AUTHENTICATE = 36;
constexpr int16_t CREATE_PARTITIONS = 37;
constexpr int16_t ALTER_PARTITIONS = 56;
constexpr int16_t ELECT_LEADERS = 43;
constexpr int16_t DELETE_GROUPS = 42;
constexpr int16_t OFFSET_DELETE = 47;
constexpr int16_t LIST_PARTITION_REASSIGNMENTS = 46;
constexpr int16_t DESCRIBE_CLUSTER = 60;
constexpr int16_t DESCRIBE_TOPIC_PARTITIONS = 75;
constexpr int16_t DESCRIBE_ACLS = 29;
constexpr int16_t CREATE_ACLS = 30;
constexpr int16_t DELETE_ACLS = 31;
constexpr int16_t DESCRIBE_PRODUCERS = 61;
constexpr int16_t DESCRIBE_TRANSACTIONS = 65;
constexpr int16_t LIST_TRANSACTIONS = 66;

void skipTags(Reader& reader, const char* location) {
    const size_t tagOffset = reader.remaining();
    const uint32_t count = reader.readUnsignedVarint();
    if (count > reader.remaining()) throw ProtocolError("invalid Kafka tagged fields at " + std::string(location) +
                                                        " remaining-byte offset " + std::to_string(tagOffset) +
                                                        " with count " + std::to_string(count));
    for (uint32_t i = 0; i < count; ++i) {
        (void)reader.readUnsignedVarint();
        const uint32_t size = reader.readUnsignedVarint();
        (void)reader.readRaw(size);
    }
}

const std::vector<APIRange>& apiRanges() {
    static const std::vector<APIRange> ranges = {
        {PRODUCE, 0, 11},         {FETCH, 0, 16},
        {METADATA, 0, 12},        {LIST_OFFSETS, 0, 8},
        {OFFSET_FOR_LEADER_EPOCH, 0, 4},
        {OFFSET_COMMIT, 0, 9},    {OFFSET_FETCH, 0, 9},
        {FIND_COORDINATOR, 0, 4}, {JOIN_GROUP, 0, 9},
        {HEARTBEAT, 0, 4},        {LEAVE_GROUP, 0, 5},
        {SYNC_GROUP, 0, 5},       {DESCRIBE_GROUPS, 0, 5},
        {LIST_GROUPS, 0, 5},
        {API_VERSIONS, 0, 3},     {CREATE_TOPICS, 0, 7},
        {DELETE_TOPICS, 0, 6},    {DELETE_RECORDS, 0, 2},
        {DESCRIBE_CONFIGS, 0, 4}, {ALTER_CONFIGS, 0, 2},
        {INCREMENTAL_ALTER_CONFIGS, 0, 1},
        {CREATE_PARTITIONS, 0, 3},
        {DESCRIBE_LOG_DIRS, 0, 4},
        {SASL_HANDSHAKE, 0, 1},
        {SASL_AUTHENTICATE, 0, 2},
        {INIT_PRODUCER_ID, 0, 5},  {ADD_PARTITIONS_TO_TXN, 0, 5},
        {ADD_OFFSETS_TO_TXN, 0, 4}, {END_TXN, 0, 4},
        {WRITE_TXN_MARKERS, 0, 1}, {TXN_OFFSET_COMMIT, 0, 4},
        {LIST_PARTITION_REASSIGNMENTS, 0, 0}, {DESCRIBE_CLUSTER, 0, 1},
        {DESCRIBE_TOPIC_PARTITIONS, 0, 0},
        {DESCRIBE_ACLS, 0, 3}, {CREATE_ACLS, 0, 3}, {DELETE_ACLS, 0, 3},
        {DESCRIBE_PRODUCERS, 0, 0},
        {ALTER_PARTITIONS, 0, 3}, {ELECT_LEADERS, 0, 2},
        {DELETE_GROUPS, 0, 2}, {OFFSET_DELETE, 0, 0},
        {DESCRIBE_TRANSACTIONS, 0, 0}, {LIST_TRANSACTIONS, 0, 1},
    };
    return ranges;
}

//! APIs whose request/response bodies use the KIP-482 flexible encoding
//! (compact strings/arrays + tagged fields) at this version. Each API becomes
//! flexible at a different version, and 65/66 are flexible from v0.
bool isFlexible(int16_t apiKey, int16_t apiVersion) {
    switch (apiKey) {
    case ALTER_PARTITIONS:
    case LIST_PARTITION_REASSIGNMENTS:
    case DESCRIBE_CLUSTER:
    case DESCRIBE_TOPIC_PARTITIONS:
    case DESCRIBE_PRODUCERS:
    case DESCRIBE_TRANSACTIONS:
    case LIST_TRANSACTIONS:
        return true;
    case METADATA:
        // KIP-482: Metadata became flexible in v9, before it gained topic ids.
        return apiVersion >= 9;
    case DESCRIBE_ACLS:
    case CREATE_ACLS:
    case DELETE_ACLS:
        return apiVersion >= 2;
    case API_VERSIONS:
        return apiVersion >= 3;
    case INIT_PRODUCER_ID:
        // KIP-482: InitProducerId became flexible in v2.
        return apiVersion >= 2;
    case LIST_GROUPS:
        // KIP-482: ListGroups became flexible in v3.
        return apiVersion >= 3;
    case CREATE_TOPICS:
        return apiVersion >= 5;
    case DELETE_TOPICS:
        return apiVersion >= 4;
    case CREATE_PARTITIONS:
        return apiVersion >= 2;
    case DESCRIBE_CONFIGS:
        return apiVersion >= 4;
    case ALTER_CONFIGS:
        return apiVersion >= 2;
    case INCREMENTAL_ALTER_CONFIGS:
        return apiVersion >= 1;
    case PRODUCE:
        // KIP-482: Produce became flexible in v9.
        return apiVersion >= 9;
    case FETCH:
        // KIP-482: Fetch became flexible in v12.
        return apiVersion >= 12;
    case LIST_OFFSETS:
        // KIP-482: ListOffsets became flexible in v6.
        return apiVersion >= 6;
    case OFFSET_COMMIT:
        // KIP-482: OffsetCommit became flexible in v8.
        return apiVersion >= 8;
    case OFFSET_FETCH:
        // KIP-482: OffsetFetch became flexible in v6.
        return apiVersion >= 6;
    case DESCRIBE_LOG_DIRS:
        // KIP-482: DescribeLogDirs became flexible in v2.
        return apiVersion >= 2;
    case FIND_COORDINATOR:
        // KIP-482: FindCoordinator became flexible in v3.
        return apiVersion >= 3;
    case DELETE_RECORDS:
        // KIP-482: DeleteRecords became flexible in v2.
        return apiVersion >= 2;
    case HEARTBEAT:
        // KIP-482: Heartbeat became flexible in v4.
        return apiVersion >= 4;
    case LEAVE_GROUP:
        // KIP-482: LeaveGroup became flexible in v4 (v5 only adds Reason).
        return apiVersion >= 4;
    case SYNC_GROUP:
        // KIP-482: SyncGroup became flexible in v4 (v5 only adds fields).
        return apiVersion >= 4;
    case JOIN_GROUP:
        // KIP-482: JoinGroup became flexible in v6.
        return apiVersion >= 6;
    case OFFSET_FOR_LEADER_EPOCH:
        // KIP-482: OffsetForLeaderEpoch became flexible in v4.
        return apiVersion >= 4;
    case ADD_PARTITIONS_TO_TXN:
    case ADD_OFFSETS_TO_TXN:
    case END_TXN:
        // KIP-482: the transaction APIs became flexible in v3.
        return apiVersion >= 3;
    case TXN_OFFSET_COMMIT:
        // KIP-482: TxnOffsetCommit became flexible in v3 (when it also gained
        // the consumer group identity fields).
        return apiVersion >= 3;
    case WRITE_TXN_MARKERS:
        // KIP-482: WriteTxnMarkers became flexible in v1.
        return apiVersion >= 1;
    case DESCRIBE_GROUPS:
        // KIP-482: DescribeGroups became flexible in v5.
        return apiVersion >= 5;
    case DELETE_GROUPS:
        // KIP-482: DeleteGroups became flexible in v2.
        return apiVersion >= 2;
    case ELECT_LEADERS:
        // KIP-482: ElectLeaders became flexible in v2.
        return apiVersion >= 2;
    case SASL_AUTHENTICATE:
        // KIP-482: SaslAuthenticate became flexible in v2 (SaslHandshake has
        // flexibleVersions "none", so it stays non-flexible at every version).
        return apiVersion >= 2;
    default:
        return false;
    }
}

bool supported(const RequestHeader& header) {
    for (const APIRange& range : apiRanges()) {
        if (range.key == header.apiKey) {
            return header.apiVersion >= range.minimum && header.apiVersion <= range.maximum;
        }
    }
    return false;
}

std::string peerHost(int descriptor) {
    sockaddr_storage address{};
    socklen_t addressLength = sizeof(address);
    if (::getpeername(descriptor, reinterpret_cast<sockaddr*>(&address), &addressLength) != 0) return {};
    char host[INET6_ADDRSTRLEN]{};
    const void* source = nullptr;
    if (address.ss_family == AF_INET) {
        source = &reinterpret_cast<sockaddr_in*>(&address)->sin_addr;
    } else if (address.ss_family == AF_INET6) {
        source = &reinterpret_cast<sockaddr_in6*>(&address)->sin6_addr;
    }
    return source && ::inet_ntop(address.ss_family, source, host, sizeof(host)) ? host : "";
}

//! The ApiVersions entry alone, which is all KIP-511 puts in an
//! UNSUPPORTED_VERSION answer.
std::vector<APIRange> apiVersionsEntry() {
    for (const APIRange& range : apiRanges()) {
        if (range.key == API_VERSIONS) return {range};
    }
    return {};
}

//! Kafka's ApiVersionsRequest.SOFTWARE_NAME_VERSION_PATTERN: alphanumeric at
//! both ends with alphanumerics, '-' and '.' in between. v3 validates the
//! client software name and version against it and answers INVALID_REQUEST.
bool validSoftwareName(const std::string& value) {
    const auto alnum = [](char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9');
    };
    if (value.empty() || !alnum(value.front()) || !alnum(value.back())) return false;
    for (const char c : value) {
        if (!alnum(c) && c != '-' && c != '.') return false;
    }
    return true;
}

void writeApiVersions(Writer& writer, int16_t version, int16_t error = Error::NONE,
                      const std::vector<APIRange>* ranges = nullptr) {
    // KIP-482: ApiVersions became flexible in v3. Its *response header* stays
    // v0 (see hasFlexibleResponseHeader) so that a client which cannot parse the
    // body can still read the correlation id and fall back; only the body is
    // compact and carries tags.
    const bool flexible = version >= 3;
    const std::vector<APIRange>& entries = ranges ? *ranges : apiRanges();
    writer.writeInt16(error);
    if (flexible) writer.writeCompactArrayLength(entries.size());
    else writer.writeArrayLength(entries.size());
    for (const APIRange& range : entries) {
        writer.writeInt16(range.key);
        writer.writeInt16(range.minimum);
        writer.writeInt16(range.maximum);
        if (flexible) writer.writeUnsignedVarint(0);  // ApiVersion tagged fields
    }
    if (version >= 1) writer.writeInt32(0);           // throttle_time_ms
    // SupportedFeatures, FinalizedFeaturesEpoch, FinalizedFeatures and
    // ZkMigrationReady are all tagged fields: omitting them means "no features",
    // epoch -1 and false, which is what a broker without finalized features
    // reports.
    if (flexible) writer.writeUnsignedVarint(0);       // response tagged fields
}

void writeMetadata(Writer& writer, Broker& broker, Reader& reader,
                   int16_t version, const std::string& username) {
    const bool flexible = version >= 9;
    // Kafka Metadata v0-v3 requests contain only Topics; v1 adds fields to the response.
    // For v0 the Topics array is rigid (no null marker): an *empty* array means
    // "metadata for all topics", the way librdkafka-era clients ask. v1 keeps
    // the nullable form, where only the null (-1) length means all topics.
    // KIP-482 turns the array (still nullable) into a compact array at v9.
    const int32_t requestedCount = flexible ? reader.readCompactNullableArrayLength()
                                            : reader.readNullableArrayLength();
    struct RequestedTopic {
        std::string name;                 // empty when the request named an id only
        std::vector<uint8_t> id;          // v10+; all zero when absent
        bool hasID = false;
        bool hasName = false;
    };
    std::vector<RequestedTopic> requested;
    if (requestedCount > 0) requested.reserve(static_cast<size_t>(requestedCount));
    for (int32_t i = 0; i < requestedCount; ++i) {
        RequestedTopic topic;
        // v10 adds the topic id ahead of the name; v10 and v11 require the name
        // to be set while v12 allows a lookup by id alone.
        if (version >= 10) {
            topic.id = reader.readRaw(16);
            topic.hasID = true;
        }
        if (version >= 10) {
            // The nullable form has no "was it null" signal in Reader; an empty
            // topic name is invalid anyway, so it stands in for null.
            topic.name = reader.readCompactNullableString();
        } else {
            topic.name = flexible ? reader.readCompactString() : reader.readString();
        }
        // KIP-482 gives every struct its own tagged-field section, including
        // each element of an array: v9+ carries one varint per topic.
        if (flexible) skipTags(reader, "metadata request topic");
        topic.hasName = !topic.name.empty();
        requested.push_back(std::move(topic));
    }
    // Kafka Metadata v4 adds allow_auto_topic_creation after the topics array.
    if (version >= 4) (void)reader.readBoolean();
    // KIP-430: the caller may ask for the cluster (v8-10, deprecated in v11 in
    // favour of DescribeCluster) and per-topic authorized operations (v8+).
    const bool includeClusterOperations = version >= 8 && version <= 10 && reader.readBoolean();
    const bool includeTopicOperations = version >= 8 && reader.readBoolean();
    if (flexible) skipTags(reader, "metadata request");

    // A topic id takes precedence: Kafka resolves the whole request by id when
    // any id is present, and ignores the names in that request.
    const auto zeroID = std::vector<uint8_t>(16, 0);
    bool useTopicIDs = false;
    for (const RequestedTopic& topic : requested) {
        if (topic.hasID && topic.id != zeroID) useTopicIDs = true;
    }
    std::vector<std::string> requestedNames;
    std::vector<std::vector<uint8_t>> unknownIDs;
    if (useTopicIDs) {
        for (const RequestedTopic& topic : requested) {
            if (!topic.hasID || topic.id == zeroID) continue;
            const std::optional<std::string> name = broker.topicNameForID(topic.id);
            if (!name) {
                unknownIDs.push_back(topic.id);
                continue;
            }
            if (std::find(requestedNames.begin(), requestedNames.end(), *name) ==
                requestedNames.end()) {
                requestedNames.push_back(*name);
            }
        }
    } else {
        for (const RequestedTopic& topic : requested) {
            if (!topic.hasName) continue;
            if (std::find(requestedNames.begin(), requestedNames.end(), topic.name) ==
                requestedNames.end()) {
                requestedNames.push_back(topic.name);
            }
        }
    }

    // Response layout: throttle_time_ms (v3+), brokers, cluster_id (v2+),
    // controller_id (v1+), topics, cluster_authorized_operations (v8-10).
    // Every array and string switches to the compact encoding at v9.
    if (version >= 3) writer.writeInt32(0);
    if (flexible) writer.writeCompactArrayLength(1); else writer.writeArrayLength(1);
    writer.writeInt32(broker.brokerID());
    if (flexible) writer.writeCompactString(broker.advertisedHost());
    else writer.writeString(broker.advertisedHost());
    writer.writeInt32(broker.advertisedPort());
    if (version >= 1) {
        // v1 adds the nullable rack. This broker has none.
        if (flexible) writer.writeCompactNullableString(nullptr);
        else writer.writeNullableString(nullptr);
    }
    if (flexible) writer.writeUnsignedVarint(0);   // broker tagged fields
    if (version >= 2) {
        const std::string& clusterID = broker.clusterID();
        if (flexible) writer.writeCompactNullableString(&clusterID);
        else writer.writeNullableString(&clusterID);
    }
    if (version >= 1) writer.writeInt32(broker.brokerID());

    const bool allTopics = requestedCount < 0 || (version == 0 && requestedCount == 0);
    const std::vector<TopicMetadata> topics = broker.topics(requestedNames, true, username, allTopics);

    // The metadata Kafka could not resolve by id comes first, mirroring
    // KafkaApis' unknownTopicIdsTopicMetadata.
    if (flexible) writer.writeCompactArrayLength(unknownIDs.size() + topics.size());
    else writer.writeArrayLength(unknownIDs.size() + topics.size());
    for (const std::vector<uint8_t>& id : unknownIDs) {
        writer.writeInt16(Error::UNKNOWN_TOPIC_ID);
        if (version >= 12) {
            writer.writeCompactNullableString(nullptr);  // no name can be disclosed
        } else if (flexible) {
            // v10/v11 make the name non-nullable, so Kafka sends an empty string
            // for a topic it could only identify by an unknown id.
            writer.writeCompactString("");
        } else {
            writer.writeString("");
        }
        writer.writeRaw(id);
        writer.writeBoolean(false);                     // is_internal
        writer.writeUnsignedVarint(1);                  // partitions: empty compact array
        writer.writeInt32(std::numeric_limits<int32_t>::min());  // authorized operations
        writer.writeUnsignedVarint(0);                  // topic tagged fields
    }
    for (const TopicMetadata& topic : topics) {
        writer.writeInt16(topic.error);
        // v12 makes the name nullable, but it is only null for a topic looked
        // up by an unknown id (handled above).
        if (version >= 12) {
            writer.writeCompactNullableString(topic.name.empty() ? nullptr : &topic.name);
        } else if (flexible) {
            writer.writeCompactString(topic.name);
        } else {
            writer.writeString(topic.name);
        }
        if (version >= 10) {
            // KIP-516: a known topic reports its id, an unknown or unauthorized
            // one reports the zero id (Kafka never leaks an id it would not
            // otherwise disclose).
            const std::vector<uint8_t> id =
                topic.error == Error::NONE ? topicIDFor(topic.name) : zeroID;
            writer.writeRaw(id);
        }
        if (version >= 1) writer.writeBoolean(false);
        const std::vector<PartitionMetadata> partitions = broker.partitions(topic.name);
        const bool success = topic.error == Error::NONE;
        if (flexible) writer.writeCompactArrayLength(success ? partitions.size() : 0);
        else writer.writeArrayLength(success ? partitions.size() : 0);
        if (success) {
            for (const PartitionMetadata& partition : partitions) {
                writer.writeInt16(partition.error);
                writer.writeInt32(partition.partition);
                writer.writeInt32(partition.leader);
                // v7 (KIP-320) puts the leader epoch before the replica lists.
                if (version >= 7) writer.writeInt32(partition.leaderEpoch);
                auto writeInt32Array = [&](const std::vector<int32_t>& values) {
                    if (flexible) writer.writeCompactArrayLength(values.size());
                    else writer.writeArrayLength(values.size());
                    for (int32_t value : values) writer.writeInt32(value);
                };
                writeInt32Array(partition.replicas);
                writeInt32Array(partition.isr);
                // v5 adds the offline replicas; this broker is the sole replica.
                if (version >= 5) writeInt32Array(partition.offlineReplicas);
                if (flexible) writer.writeUnsignedVarint(0);  // partition tagged fields
            }
        }
        if (version >= 8) {
            // The authorized-operations bitfield is only meaningful for a topic
            // the caller may see; Kafka leaves an unauthorized topic at the
            // schema default (INT32_MIN, "operations unavailable").
            const int32_t operations =
                includeTopicOperations && topic.error != Error::TOPIC_AUTHORIZATION_FAILED
                    ? broker.aclAuthorizedOperations(username, MQTT::Auth::RESOURCE_TOPIC,
                                                     topic.name)
                    : std::numeric_limits<int32_t>::min();
            writer.writeInt32(operations);
        }
        if (flexible) writer.writeUnsignedVarint(0);      // topic tagged fields
    }
    if (version >= 8 && version <= 10) {
        // KIP-700 moved the cluster bitfield to DescribeCluster in v11.
        int32_t operations = std::numeric_limits<int32_t>::min();
        if (includeClusterOperations) {
            operations = broker.aclClusterForbidden(username,
                                                    MQTT::Auth::KafkaOperation::CLUSTER_DESCRIBE)
                             ? 0
                             : broker.aclAuthorizedOperations(username, MQTT::Auth::RESOURCE_CLUSTER,
                                                              "kafka-cluster");
        }
        writer.writeInt32(operations);
    }
    if (flexible) writer.writeUnsignedVarint(0);          // response tagged fields
}

void handleProduce(Writer& writer, Broker& broker, Reader& reader,
                   int16_t version, const std::string& username, bool& suppressResponse) {
    // KIP-482: Produce became flexible in v9.
    const bool flexible = version >= 9;
    std::string transactionalID;
    bool hasTransactionalID = false;
    // Kafka Produce v3 adds transactionalId; v2 still starts with requiredAcks.
    if (version >= 3) {
        if (flexible) hasTransactionalID = reader.readCompactNullableString(transactionalID);
        else hasTransactionalID = reader.readNullableString(transactionalID);
    }
    (void)hasTransactionalID;
    const int16_t requiredAcks = reader.readInt16();
    suppressResponse = requiredAcks == 0;
    (void)reader.readInt32();
    const int32_t topicCount = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    struct PartitionResult {
        int32_t partition;
        ProduceResult result;
        std::string message;
    };
    struct TopicResult {
        std::string topic;
        std::vector<PartitionResult> partitions;
    };
    std::vector<TopicResult> results;
    for (int32_t topicIndex = 0; topicIndex < topicCount; ++topicIndex) {
        TopicResult topic;
        topic.topic = flexible ? reader.readCompactString() : reader.readString();
        const int32_t partitionCount =
            flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
        for (int32_t partitionIndex = 0; partitionIndex < partitionCount; ++partitionIndex) {
            const int32_t partitionID = reader.readInt32();
            std::vector<uint8_t> messageSet;
            if (flexible) messageSet = reader.readCompactNullableBytes();
            else if (version >= 3) messageSet = reader.readNullableBytes();
            else messageSet = reader.readBytes();
            if (flexible) skipTags(reader, "produce partition");
            try {
                std::vector<ProducedRecord> records =
                    decodeProduceRecords(messageSet, version, broker.maxMessageBytes(),
                                         !transactionalID.empty());
                ProduceResult result = broker.produce(topic.topic, partitionID, records,
                                                      requiredAcks, username, transactionalID);
                // KIP-890 part 1 (Produce v11) is the only version allowed to
                // surface TRANSACTION_ABORTABLE; older clients get the code
                // they were built to retry, INVALID_TXN_STATE.
                std::string message;
                if (result.error == Error::TRANSACTION_ABORTABLE) {
                    message = "Partition was not added to the transaction";
                    if (version <= 10) result.error = Error::INVALID_TXN_STATE;
                }
                topic.partitions.push_back({partitionID, result, message});
            } catch (const BrokerError& error) {
                // PRODUCE never carries the KIP-360 code; a stale epoch is the
                // classic INVALID_PRODUCER_EPOCH here.
                int16_t code = error.code == Error::PRODUCER_FENCED
                                   ? Error::INVALID_PRODUCER_EPOCH : error.code;
                if (code == Error::TRANSACTION_ABORTABLE && version <= 10) {
                    code = Error::INVALID_TXN_STATE;
                }
                topic.partitions.push_back({partitionID, {code, -1, 0}, error.what()});
            }
        }
        if (flexible) skipTags(reader, "produce topic");
        results.push_back(std::move(topic));
    }
    if (flexible) skipTags(reader, "produce request");

    if (flexible) writer.writeCompactArrayLength(results.size());
    else writer.writeArrayLength(results.size());
    for (const TopicResult& topic : results) {
        if (flexible) writer.writeCompactString(topic.topic);
        else writer.writeString(topic.topic);
        if (flexible) writer.writeCompactArrayLength(topic.partitions.size());
        else writer.writeArrayLength(topic.partitions.size());
        for (const PartitionResult& partition : topic.partitions) {
            writer.writeInt32(partition.partition);
            writer.writeInt16(partition.result.error);
            writer.writeInt64(partition.result.baseOffset);
            if (version >= 2) writer.writeInt64(-1);        // log_append_time_ms
            // KIP-467 (v8+): the batch was dropped as a whole, so there are no
            // per-record indexes to report; the message explains the failure.
            if (version >= 5) writer.writeInt64(partition.result.logStartOffset);
            if (version >= 8) {
                if (flexible) writer.writeCompactArrayLength(0);
                else writer.writeArrayLength(0);            // record_errors
                if (partition.result.error == Error::NONE || partition.message.empty()) {
                    if (flexible) writer.writeCompactNullableString(nullptr);
                    else writer.writeNullableString(nullptr);
                } else if (flexible) {
                    writer.writeCompactNullableString(&partition.message);
                } else {
                    writer.writeNullableString(&partition.message);
                }
            }
            if (flexible) {
                // v10 can also carry CurrentLeader (tag 0). This broker always
                // leads every partition it stores, so the tag stays absent.
                writer.writeUnsignedVarint(0);              // partition tags
            }
        }
        if (flexible) writer.writeUnsignedVarint(0);        // topic tags
    }
    if (version >= 1) writer.writeInt32(0);                 // throttle_time_ms
    if (flexible) writer.writeUnsignedVarint(0);            // response tags
}

void handleFetch(Writer& writer, Broker& broker, Reader& reader,
                 int16_t version, const std::string& username) {
    // KIP-482: Fetch became flexible in v12. v13 (KIP-516) addresses topics by
    // UUID instead of name in both directions. v14 adds the
    // OFFSET_MOVED_TO_TIERED_STORAGE error code without touching the wire, v15
    // (KIP-903) moves the follower's identity into the tagged ReplicaState and
    // v16 (KIP-951) adds the tagged NodeEndpoints hint.
    const bool flexible = version >= 12;
    const std::vector<uint8_t> zeroID(16, 0);
    (void)zeroID;
    // v15 replaced the plain ReplicaId field with a tagged ReplicaState
    // (ReplicaId + ReplicaEpoch). The trailing tagged-field section is skipped
    // wholesale below, so a v15+ consumer's -1 replica id is never read inline.
    if (version <= 14) (void)reader.readInt32();     // replica_id: this is a consumer
    const int32_t maxWait = reader.readInt32();
    const int32_t minBytes = reader.readInt32();
    const int32_t maxBytes = version >= 3 ? reader.readInt32() : std::numeric_limits<int32_t>::max();
    const bool readCommitted = version >= 4 && reader.readInt8() == 1;
    // KIP-227: v7 adds the fetch-session id and epoch. This broker keeps no
    // per-connection session state, so every response reports session_id 0
    // ("no session") and the client keeps issuing full fetches.
    if (version >= 7) {
        (void)reader.readInt32();                   // session_id
        (void)reader.readInt32();                   // session_epoch
    }
    struct FetchPartition {
        int32_t partition;
        int32_t currentLeaderEpoch;
        int64_t offset;
        int32_t maxBytes;
        bool unknownID = false;
        FetchResult result;
    };
    struct FetchTopic {
        std::string topic;
        std::vector<uint8_t> id;
        std::vector<FetchPartition> partitions;
    };
    std::vector<FetchTopic> topics;
    const int32_t topicCount = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    auto responseBytes = [version](const FetchResult& result) {
        return result.error == Error::NONE ? encodeMessageSet(result.records, version).size() : 0;
    };
    size_t receivedBytes = 0;
    auto refreshPartition = [&](FetchTopic& topic, FetchPartition& partition) {
        const size_t remaining = maxBytes < 0 || receivedBytes >= static_cast<size_t>(maxBytes)
            ? 0 : static_cast<size_t>(maxBytes) - receivedBytes;
        // Reserve space for the partition entry itself (partition id, error
        // code, the int64 offsets, the aborted-transaction list length and the
        // records length prefix) so neither can push the partition over the
        // remaining quota.
        const size_t fixedOverhead = 14 + (version >= 4 ? 12 : 0) + (version >= 5 ? 8 : 0) +
                                     (version >= 11 ? 4 : 0) +
                                     partition.result.abortedTransactions.size() * 16 + 4;
        const size_t partitionQuota = remaining > fixedOverhead ? remaining - fixedOverhead : 0;
        if (partition.unknownID) {
            // KIP-516: a fetch addressed by an id this broker does not know
            // answers UNKNOWN_TOPIC_ID per partition with the response
            // defaults (Apache's FetchResponse.partitionResponse).
            partition.result = FetchResult{};
            partition.result.error = Error::UNKNOWN_TOPIC_ID;
            partition.result.highWatermark = -1;
            partition.result.lastStableOffset = -1;
            partition.result.logStartOffset = -1;
            return;
        }
        const int32_t allowance = partition.maxBytes < 0 ? partition.maxBytes : static_cast<int32_t>(
            std::min<size_t>(static_cast<size_t>(partition.maxBytes), partitionQuota));
        partition.result = broker.fetch(topic.topic, partition.partition, partition.offset,
                                        allowance, username, readCommitted,
                                        partition.currentLeaderEpoch);
        if (partition.result.error == Error::NONE && !partition.result.records.empty() &&
            responseBytes(partition.result) > partitionQuota) {
            // The whole partition does not fit the remaining response quota.
            // Cut the record list back to the last record that fits (the
            // first record is always admitted, matching the broker-side
            // rule that one oversized record is still returned) instead of
            // dropping the partition wholesale - the previous behaviour
            // starved every partition that followed a large one in the
            // request, because its high watermark kept advancing while the
            // consumer received nothing.
            size_t used = 0;
            size_t kept = 0;
            while (kept < partition.result.records.size()) {
                const size_t size = encodedRecordSize(partition.result.records[kept], version);
                if (kept > 0 && used + size > partitionQuota) break;
                used += size;
                ++kept;
            }
            partition.result.records.resize(kept);
        }
        receivedBytes += responseBytes(partition.result);
    };
    for (int32_t topicIndex = 0; topicIndex < topicCount; ++topicIndex) {
        FetchTopic topic;
        if (version >= 13) {
            topic.id = reader.readRaw(16);
            const std::optional<std::string> name = broker.topicNameForID(topic.id);
            if (name) topic.topic = *name;
        } else {
            topic.topic = flexible ? reader.readCompactString() : reader.readString();
        }
        const int32_t partitionCount =
            flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
        for (int32_t partitionIndex = 0; partitionIndex < partitionCount; ++partitionIndex) {
            FetchPartition partition;
            partition.partition = reader.readInt32();
            // KIP-320 (v9+): the caller's leader epoch, checked before any
            // record is read.
            partition.currentLeaderEpoch = version >= 9 ? reader.readInt32() : -1;
            partition.offset = reader.readInt64();
            // KIP-320 (v12+): the epoch of the last record the consumer saw.
            // Single-broker logs never diverge, so there is nothing to
            // truncate; the field is parsed for framing only.
            if (version >= 12) (void)reader.readInt32();
            // v5 adds the follower's log start offset; this broker is the
            // leader, so the value is informational and ignored.
            if (version >= 5) (void)reader.readInt64();
            partition.maxBytes = reader.readInt32();
            if (flexible) skipTags(reader, "fetch partition");
            partition.unknownID = version >= 13 && topic.topic.empty();
            refreshPartition(topic, partition);
            topic.partitions.push_back(std::move(partition));
        }
        if (flexible) skipTags(reader, "fetch topic");
        topics.push_back(std::move(topic));
    }
    // KIP-227: the partitions an incremental fetch asks to drop. Parsed and
    // ignored because this broker never establishes a session.
    if (version >= 7) {
        const int32_t forgottenCount =
            flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
        for (int32_t i = 0; i < forgottenCount; ++i) {
            if (version >= 13) (void)reader.readRaw(16);
            else (void)(flexible ? reader.readCompactString() : reader.readString());
            const int32_t partitionCount =
                flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
            for (int32_t j = 0; j < partitionCount; ++j) (void)reader.readInt32();
            if (flexible) skipTags(reader, "forgotten topic");
        }
    }
    // KIP-392 (v11+): the consumer's rack, used only for rack-aware replica
    // selection, which a single-broker cluster does not do.
    if (version >= 11) (void)(flexible ? reader.readCompactString() : reader.readString());
    if (flexible) skipTags(reader, "fetch request");
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(std::clamp(maxWait, 0, 30000));
    // A partition error completes the delayed fetch immediately: consumers
    // rely on a prompt OFFSET_OUT_OF_RANGE (and friends) to run
    // auto.offset.reset, not on stalling out the full max_wait.
    auto partitionError = [&topics]() {
        for (const FetchTopic& topic : topics) {
            for (const FetchPartition& partition : topic.partitions) {
                if (partition.result.error != Error::NONE) return true;
            }
        }
        return false;
    };
    while (receivedBytes < static_cast<size_t>(std::max(minBytes, 0)) &&
           !partitionError() && std::chrono::steady_clock::now() < deadline &&
           !broker.shuttingDown()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        receivedBytes = 0;
        for (FetchTopic& topic : topics) {
            for (FetchPartition& partition : topic.partitions) {
                refreshPartition(topic, partition);
            }
        }
    }
    if (version >= 1) writer.writeInt32(0);
    // KIP-227 (v7+): top-level error and session id. No session is created, so
    // session_id stays 0 and the client treats each response as a full fetch.
    if (version >= 7) {
        writer.writeInt16(Error::NONE);
        writer.writeInt32(0);
    }
    if (flexible) writer.writeCompactArrayLength(topics.size());
    else writer.writeArrayLength(topics.size());
    for (const FetchTopic& topic : topics) {
        if (version >= 13) writer.writeRaw(topic.id);
        else if (flexible) writer.writeCompactString(topic.topic);
        else writer.writeString(topic.topic);
        if (flexible) writer.writeCompactArrayLength(topic.partitions.size());
        else writer.writeArrayLength(topic.partitions.size());
        for (const FetchPartition& partition : topic.partitions) {
            writer.writeInt32(partition.partition);
            writer.writeInt16(partition.result.error);
            writer.writeInt64(partition.result.highWatermark);
            if (version >= 4) writer.writeInt64(partition.result.lastStableOffset);
            // v5 adds the log start offset, before the aborted-transaction list.
            if (version >= 5) writer.writeInt64(partition.result.logStartOffset);
            // v12's tagged fields (DivergingEpoch 0, CurrentLeader 1,
            // SnapshotId 2) live at the end of the partition struct, after
            // Records - they are written with the trailing tag count below.
            // All three are omitted: single-broker logs never diverge and this
            // broker always leads what it stores, so a consumer has nothing to
            // truncate and no leader to switch to.
            if (version >= 4) {
                if (readCommitted) {
                    if (flexible) {
                        writer.writeCompactArrayLength(partition.result.abortedTransactions.size());
                    } else {
                        writer.writeArrayLength(partition.result.abortedTransactions.size());
                    }
                    for (const AbortedTransaction& aborted : partition.result.abortedTransactions) {
                        writer.writeInt64(aborted.producerID);
                        writer.writeInt64(aborted.firstOffset);
                        if (flexible) writer.writeUnsignedVarint(0); // aborted txn tags
                    }
                } else if (flexible) {
                    writer.writeUnsignedVarint(0);              // null aborted transactions
                } else {
                    writer.writeInt32(-1);
                }
            }
            // KIP-392 (v11+): -1 means "no preferred read replica".
            if (version >= 11) writer.writeInt32(-1);
            const std::vector<uint8_t> records = partition.result.error == Error::NONE
                                                    ? encodeMessageSet(partition.result.records, version)
                                                    : std::vector<uint8_t>{};
            if (flexible) {
                // An empty record set is a zero-length body, not null: the
                // consumer distinguishes "no records here" from "wrong id".
                writer.writeCompactNullableBytes(&records);
            } else {
                writer.writeBytes(records);
            }
            if (flexible) writer.writeUnsignedVarint(0);        // partition tags
        }
        if (flexible) writer.writeUnsignedVarint(0);            // topic tags
    }
    // v16 (KIP-951) puts NodeEndpoints in response tag 0; this single broker is
    // always the leader the client just talked to, so an empty tag section
    // (meaning "no endpoint changes") is the correct hint.
    if (flexible) writer.writeUnsignedVarint(0);                // response tags
}

void handleListOffsets(Writer& writer, Broker& broker, Reader& reader,
                       int16_t version, const std::string& username) {
    // KIP-482: ListOffsets became flexible in v6. v7 (KIP-734) adds the
    // MAX_TIMESTAMP sentinel (-3) and v8 (KIP-405) EARLIEST_LOCAL_TIMESTAMP
    // (-4). Both are ordinary timestamp values on the wire, so the handler
    // only has to pass them through to the broker.
    const bool flexible = version >= 6;
    (void)reader.readInt32();                                   // replica_id
    const bool readCommitted = version >= 2 && reader.readInt8() == 1;
    struct TopicOffsets {
        std::string topic;
        std::vector<std::pair<int32_t, OffsetResult>> partitions;
    };
    std::vector<TopicOffsets> topics;
    std::vector<std::pair<std::string, int32_t>> seen;
    const int32_t topicCount = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    for (int32_t topicIndex = 0; topicIndex < topicCount; ++topicIndex) {
        TopicOffsets topic;
        topic.topic = flexible ? reader.readCompactString() : reader.readString();
        const int32_t partitionCount =
            flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
        for (int32_t partitionIndex = 0; partitionIndex < partitionCount; ++partitionIndex) {
            const int32_t partition = reader.readInt32();
            // v4 adds the caller's view of the leader epoch for fencing.
            const int32_t currentLeaderEpoch = version >= 4 ? reader.readInt32() : -1;
            const int64_t timestamp = reader.readInt64();
            if (version == 0) (void)reader.readInt32();         // max_num_offsets
            if (flexible) skipTags(reader, "list offsets partition");
            // Apache answers INVALID_REQUEST for a partition listed twice in one
            // request rather than returning two contradictory answers.
            const std::pair<std::string, int32_t> key{topic.topic, partition};
            if (std::find(seen.begin(), seen.end(), key) != seen.end()) {
                OffsetResult rejected;
                rejected.error = Error::INVALID_REQUEST;
                topic.partitions.push_back({partition, rejected});
            } else {
                seen.push_back(key);
                topic.partitions.push_back({partition,
                                            broker.listOffsets(topic.topic, partition, timestamp,
                                                               username, readCommitted,
                                                               currentLeaderEpoch)});
            }
        }
        if (flexible) skipTags(reader, "list offsets topic");
        topics.push_back(std::move(topic));
    }
    if (flexible) skipTags(reader, "list offsets request");
    if (version >= 2) writer.writeInt32(0);                     // throttle_time_ms
    if (flexible) writer.writeCompactArrayLength(topics.size());
    else writer.writeArrayLength(topics.size());
    for (const TopicOffsets& topic : topics) {
        if (flexible) writer.writeCompactString(topic.topic);
        else writer.writeString(topic.topic);
        if (flexible) writer.writeCompactArrayLength(topic.partitions.size());
        else writer.writeArrayLength(topic.partitions.size());
        for (const auto& partition : topic.partitions) {
            writer.writeInt32(partition.first);
            writer.writeInt16(partition.second.error);
            if (version == 0) {
                writer.writeArrayLength(partition.second.error == Error::NONE ? 1 : 0);
                if (partition.second.error == Error::NONE) writer.writeInt64(partition.second.offset);
            } else if (partition.second.error == Error::NONE) {
                writer.writeInt64(partition.second.timestamp);
                writer.writeInt64(partition.second.offset);
                // v4 (KIP-320) reports the epoch the offset belongs to.
                if (version >= 4) writer.writeInt32(partition.second.leaderEpoch);
            } else {
                writer.writeInt64(-1);
                writer.writeInt64(-1);
                if (version >= 4) writer.writeInt32(-1);
            }
            if (flexible) writer.writeUnsignedVarint(0);        // partition tags
        }
        if (flexible) writer.writeUnsignedVarint(0);            // topic tags
    }
    if (flexible) writer.writeUnsignedVarint(0);                // response tags
}

void handleOffsetForLeaderEpoch(Writer& writer, Broker& broker, Reader& reader,
                                int16_t version, const std::string& username) {
    // KIP-482: v4 is the first flexible version, so the whole frame switches to
    // the compact encoding and every struct gains a tagged-fields section.
    const bool flexible = version >= 4;
    // v3 adds replica_id; a consumer sends -1, a follower its broker id (this
    // broker is never a follower, so the value is only read to keep the frame
    // aligned).
    if (version >= 3) (void)reader.readInt32();
    struct TopicEpochs {
        std::string topic;
        std::vector<std::pair<int32_t, EpochEndOffset>> partitions;
    };
    std::vector<TopicEpochs> topics;
    const int32_t topicCount = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    for (int32_t topicIndex = 0; topicIndex < topicCount; ++topicIndex) {
        TopicEpochs topic;
        topic.topic = flexible ? reader.readCompactString() : reader.readString();
        const int32_t partitionCount =
            flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
        for (int32_t partitionIndex = 0; partitionIndex < partitionCount; ++partitionIndex) {
            const int32_t partition = reader.readInt32();
            // v2 adds the current leader epoch used for fencing.
            const int32_t currentLeaderEpoch = version >= 2 ? reader.readInt32() : -1;
            const int32_t leaderEpoch = reader.readInt32();
            if (flexible) skipTags(reader, "offset for leader epoch partition");
            topic.partitions.push_back({partition, broker.lastOffsetForLeaderEpoch(
                topic.topic, partition, currentLeaderEpoch, leaderEpoch, username)});
        }
        if (flexible) skipTags(reader, "offset for leader epoch topic");
        topics.push_back(std::move(topic));
    }
    if (flexible) skipTags(reader, "offset for leader epoch request");
    if (version >= 2) writer.writeInt32(0);
    if (flexible) writer.writeCompactArrayLength(topics.size());
    else writer.writeArrayLength(topics.size());
    for (const TopicEpochs& topic : topics) {
        if (flexible) writer.writeCompactString(topic.topic);
        else writer.writeString(topic.topic);
        if (flexible) writer.writeCompactArrayLength(topic.partitions.size());
        else writer.writeArrayLength(topic.partitions.size());
        for (const auto& entry : topic.partitions) {
            writer.writeInt16(entry.second.error);
            writer.writeInt32(entry.first);
            if (version >= 1) writer.writeInt32(entry.second.leaderEpoch);
            writer.writeInt64(entry.second.endOffset);
            if (flexible) writer.writeUnsignedVarint(0);   // partition tagged fields
        }
        if (flexible) writer.writeUnsignedVarint(0);       // topic tagged fields
    }
    if (flexible) writer.writeUnsignedVarint(0);           // response tagged fields
}

void handleOffsetCommit(Writer& writer, Broker& broker, Reader& reader,
                        int16_t version, const std::string& username) {
    // KIP-482: OffsetCommit became flexible in v8. v9 (KIP-848) is wire
    // identical to v8: the same GenerationIdOrMemberEpoch field carries either
    // the classic generation or the new protocol's member epoch, and this
    // broker keeps the classic coordinator, so the value is validated as a
    // generation either way.
    const bool flexible = version >= 8;
    const std::string group = flexible ? reader.readCompactString() : reader.readString();
    int32_t generation = -1;
    std::string memberID;
    if (version >= 1) {
        generation = reader.readInt32();
        memberID = flexible ? reader.readCompactString() : reader.readString();
    }
    // KIP-345 (v7+): the static member's durable instance id, ahead of the
    // (now removed) retention time.
    const std::string groupInstanceID =
        version >= 7 ? (flexible ? reader.readCompactNullableString() : reader.readNullableString())
                     : std::string();
    // v2-v4 carry a per-request retention time; v5 removed it (retention is a
    // broker configuration now).
    if (version >= 2 && version <= 4) (void)reader.readInt64();
    struct CommitEntry {
        int32_t partition = -1;
        int64_t offset = -1;
        int32_t leaderEpoch = -1;
    };
    struct TopicCommits {
        std::string topic;
        std::vector<CommitEntry> entries;
    };
    std::vector<TopicCommits> topics;
    // The whole request is parsed before anything is committed: a malformed
    // partition row must not leave a half-applied commit behind, and Kafka
    // stores all the offsets of one request in a single group metadata batch.
    const int32_t topicCount = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    for (int32_t i = 0; i < topicCount; ++i) {
        TopicCommits topic;
        topic.topic = flexible ? reader.readCompactString() : reader.readString();
        const int32_t partitionCount =
            flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
        for (int32_t j = 0; j < partitionCount; ++j) {
            CommitEntry entry;
            entry.partition = reader.readInt32();
            entry.offset = reader.readInt64();
            // v6 (KIP-320) carries the leader epoch the offset was consumed at;
            // it is stored so OffsetFetch v5+ can return it.
            if (version >= 6) entry.leaderEpoch = reader.readInt32();
            // v1 only: the client's commit timestamp. v2 replaced it with the
            // retention time above.
            if (version == 1) (void)reader.readInt64();
            (void)(flexible ? reader.readCompactNullableString() : reader.readNullableString());
            if (flexible) skipTags(reader, "offset commit partition");
            topic.entries.push_back(entry);
        }
        if (flexible) skipTags(reader, "offset commit topic");
        topics.push_back(std::move(topic));
    }
    if (flexible) skipTags(reader, "offset commit request");
    struct TopicResults {
        std::string topic;
        std::vector<std::pair<int32_t, int16_t>> partitions;
    };
    std::vector<TopicResults> results;
    results.reserve(topics.size());
    for (const TopicCommits& topic : topics) {
        TopicResults result;
        result.topic = topic.topic;
        for (const CommitEntry& entry : topic.entries) {
            try {
                broker.commitOffset(group, generation, memberID, topic.topic,
                                    entry.partition, entry.offset, username,
                                    entry.leaderEpoch, groupInstanceID);
                result.partitions.push_back({entry.partition, Error::NONE});
            } catch (const BrokerError& error) {
                result.partitions.push_back({entry.partition, error.code});
            }
        }
        results.push_back(std::move(result));
    }
    // v3 added throttle time ahead of the topics array.
    if (version >= 3) writer.writeInt32(0);
    if (flexible) {
        writer.writeCompactArrayLength(results.size());
        for (const TopicResults& topic : results) {
            writer.writeCompactString(topic.topic);
            writer.writeCompactArrayLength(topic.partitions.size());
            for (const auto& partition : topic.partitions) {
                writer.writeInt32(partition.first);
                writer.writeInt16(partition.second);
                writer.writeUnsignedVarint(0);              // partition tags
            }
            writer.writeUnsignedVarint(0);                  // topic tags
        }
        writer.writeUnsignedVarint(0);                      // response tags
        return;
    }
    writer.writeArrayLength(results.size());
    for (const TopicResults& topic : results) {
        writer.writeString(topic.topic);
        writer.writeArrayLength(topic.partitions.size());
        for (const auto& partition : topic.partitions) {
            writer.writeInt32(partition.first);
            writer.writeInt16(partition.second);
        }
    }
}

void handleOffsetFetch(Writer& writer, Broker& broker, Reader& reader,
                       int16_t version, const std::string& username) {
    // KIP-482: OffsetFetch became flexible in v6. v7 adds RequireStable, and v8
    // replaces the single GroupId/Topics pair with a Groups array - which also
    // moves the error code from the top level into each group.
    const bool flexible = version >= 6;
    using RequestedPartitions = std::vector<std::pair<std::string, int32_t>>;
    struct GroupRequest {
        std::string group;
        // A null topics array means "every topic this group has committed".
        std::optional<RequestedPartitions> requested;
    };
    // v2 made the topics array nullable; before that an absent array was
    // encoded as an empty one.
    auto readTopics = [&]() -> std::optional<RequestedPartitions> {
        const int32_t topicCount = flexible ? reader.readCompactNullableArrayLength()
                                   : version >= 2 ? reader.readNullableArrayLength()
                                                  : reader.readArrayLength();
        if (topicCount < 0) return std::nullopt;
        RequestedPartitions requested;
        for (int32_t i = 0; i < topicCount; ++i) {
            const std::string topic = flexible ? reader.readCompactString() : reader.readString();
            const int32_t partitions =
                flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
            for (int32_t j = 0; j < partitions; ++j) {
                requested.push_back({topic, reader.readInt32()});
            }
            if (flexible) skipTags(reader, "offset fetch topic");
        }
        return requested;
    };
    std::vector<GroupRequest> groups;
    if (version >= 8) {
        const int32_t groupCount = reader.readCompactArrayLength();
        for (int32_t i = 0; i < groupCount; ++i) {
            GroupRequest group;
            group.group = reader.readCompactString();
            if (version >= 9) {
                // KIP-848: the new consumer protocol identifies the caller by
                // member id and member epoch instead of a generation. This
                // broker keeps the classic coordinator, so the pair is parsed
                // for framing and then ignored - offsets are still returned
                // for the named group.
                (void)reader.readCompactNullableString();   // member_id
                (void)reader.readInt32();                   // member_epoch
            }
            group.requested = readTopics();
            if (flexible) skipTags(reader, "offset fetch group");
            groups.push_back(std::move(group));
        }
    } else {
        GroupRequest group;
        group.group = flexible ? reader.readCompactString() : reader.readString();
        group.requested = readTopics();
        groups.push_back(std::move(group));
    }
    // KIP-447, OffsetFetch v7+: withhold partitions with pending offset commits.
    const bool requireStable = version >= 7 && reader.readBoolean();
    if (flexible) skipTags(reader, "offset fetch request");
    struct GroupResult {
        std::string group;
        std::map<std::string, std::vector<std::pair<int32_t, OffsetResult>>> topics;
        int16_t error = Error::NONE;
    };
    std::vector<GroupResult> results;
    results.reserve(groups.size());
    for (const GroupRequest& group : groups) {
        GroupResult result;
        result.group = group.group;
        // v8 reports group-level failures (bad id, denied DESCRIBE) once per
        // group with no topics at all; earlier versions push them down onto the
        // partitions they were asked about.
        const int16_t status = version >= 8 ? broker.groupFetchStatus(group.group, username)
                                            : Error::NONE;
        result.error = status;
        // Null Topics enumerates committed keys; an explicit empty list asks for none.
        if (status == Error::NONE && (!group.requested || !group.requested->empty())) {
            const auto offsets = broker.fetchOffsets(group.group, group.requested.value_or(
                                                                      RequestedPartitions{}),
                                                     username, requireStable);
            for (const auto& entry : offsets) {
                result.topics[entry.first.first].push_back({entry.first.second, entry.second});
            }
        }
        results.push_back(std::move(result));
    }
    // v3 (KIP-437) adds throttle time; v2 adds a top-level error for group- and
    // coordinator-level failures, emitted after the topics array.
    if (version >= 3) writer.writeInt32(0);
    if (version >= 8) {
        writer.writeCompactArrayLength(results.size());
        for (const GroupResult& group : results) {
            writer.writeCompactString(group.group);
            writer.writeCompactArrayLength(group.topics.size());
            for (const auto& topic : group.topics) {
                writer.writeCompactString(topic.first);
                writer.writeCompactArrayLength(topic.second.size());
                for (const auto& partition : topic.second) {
                    writer.writeInt32(partition.first);
                    writer.writeInt64(partition.second.offset);
                    // v5 (KIP-320) returns the epoch the offset belongs to.
                    writer.writeInt32(partition.second.leaderEpoch);
                    writer.writeCompactNullableString(nullptr);
                    writer.writeInt16(partition.second.error);
                    writer.writeUnsignedVarint(0);              // partition tags
                }
                writer.writeUnsignedVarint(0);                  // topic tags
            }
            writer.writeInt16(group.error);
            writer.writeUnsignedVarint(0);                      // group tags
        }
        writer.writeUnsignedVarint(0);                          // response tags
        return;
    }
    const GroupResult& group = results.front();
    if (version >= 1 && group.topics.empty() && version < 2) writer.writeInt32(-1);
    else if (flexible) writer.writeCompactArrayLength(group.topics.size());
    else writer.writeArrayLength(group.topics.size());
    for (const auto& topic : group.topics) {
        if (flexible) writer.writeCompactString(topic.first);
        else writer.writeString(topic.first);
        if (flexible) writer.writeCompactArrayLength(topic.second.size());
        else writer.writeArrayLength(topic.second.size());
        for (const auto& partition : topic.second) {
            writer.writeInt32(partition.first);
            writer.writeInt64(partition.second.offset);
            // v5 (KIP-320) returns the epoch the committed offset belongs to.
            if (version >= 5) writer.writeInt32(partition.second.leaderEpoch);
            if (flexible) writer.writeCompactNullableString(nullptr);
            else writer.writeNullableString(nullptr);
            writer.writeInt16(partition.second.error);
            if (flexible) writer.writeUnsignedVarint(0);        // partition tags
        }
        if (flexible) writer.writeUnsignedVarint(0);            // topic tags
    }
    // An empty group id is the only request-level failure this broker reports
    // at the top level; per-partition errors carry everything else.
    if (version >= 2) writer.writeInt16(group.group.empty() ? Error::INVALID_GROUP_ID : Error::NONE);
    if (flexible) writer.writeUnsignedVarint(0);                // response tags
}

void handleFindCoordinator(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                           const std::string& username) {
    // KIP-482: FindCoordinator became flexible in v3. v4 (KIP-699) replaces the
    // single Key with CoordinatorKeys and answers one entry per key.
    const bool flexible = version >= 3;
    // Field order on the wire is the declaration order in the schema, filtered
    // by version: Key (0-3), KeyType (1+), CoordinatorKeys (4+). So from v4 the
    // key type comes *before* the batched keys, not after.
    std::vector<std::string> keys;
    if (version < 4) {
        keys.push_back(flexible ? reader.readCompactString() : reader.readString());
    }
    // v0 predates KeyType and can only ask for a group coordinator.
    const int8_t keyType = version >= 1 ? reader.readInt8() : 0;
    if (version >= 4) {
        const int32_t keyCount = reader.readCompactArrayLength();
        for (int32_t i = 0; i < keyCount; ++i) keys.push_back(reader.readCompactString());
    }
    if (flexible) skipTags(reader, "find coordinator request");
    std::vector<CoordinatorResult> results;
    results.reserve(keys.size());
    for (const std::string& key : keys) {
        results.push_back(broker.coordinatorFor(keyType, key, username));
    }
    if (version >= 1) writer.writeInt32(0);  // throttle_time_ms
    if (version >= 4) {
        writer.writeCompactArrayLength(results.size());
        for (size_t i = 0; i < results.size(); ++i) {
            const CoordinatorResult& result = results[i];
            writer.writeCompactString(keys[i]);
            writer.writeInt32(result.brokerID);
            writer.writeCompactString(result.host);
            writer.writeInt32(result.port);
            writer.writeInt16(result.error);
            writer.writeCompactNullableString(nullptr);  // error_message
            writer.writeUnsignedVarint(0);               // coordinator tags
        }
        writer.writeUnsignedVarint(0);                   // response tags
        return;
    }
    // v4 replaced the top-level fields with Coordinators; v0-v3 report the one
    // key they asked about here.
    const CoordinatorResult& result = results.front();
    writer.writeInt16(result.error);
    // error_message is a nullable string in v1+, compact from v3 (KIP-482).
    if (version >= 3) writer.writeCompactNullableString(nullptr);
    else if (version >= 1) writer.writeNullableString(nullptr);
    writer.writeInt32(result.brokerID);
    if (flexible) writer.writeCompactString(result.host);
    else writer.writeString(result.host);
    writer.writeInt32(result.port);
    if (flexible) writer.writeUnsignedVarint(0);            // response tags
}

void handleJoinGroup(Writer& writer, Broker& broker, Reader& reader,
                     int16_t version, int descriptor, const std::string& clientID,
                     const std::string& username) {
    // KIP-482: JoinGroup became flexible in v6, so every string, array and bytes
    // field switches to its compact form and each struct gains a tag section.
    const bool flexible = version >= 6;
    const std::string group = flexible ? reader.readCompactString() : reader.readString();
    const int32_t sessionTimeout = reader.readInt32();
    const int32_t rebalanceTimeout = version >= 1 ? reader.readInt32() : sessionTimeout;
    const std::string memberID = flexible ? reader.readCompactString() : reader.readString();
    // KIP-345: v5 adds the durable instance id of a static member (null for a
    // dynamic one, which readNullableString reports as empty).
    std::string groupInstanceID;
    if (version >= 5) {
        groupInstanceID = flexible ? reader.readCompactNullableString()
                                  : reader.readNullableString();
    }
    const std::string protocolType = flexible ? reader.readCompactString() : reader.readString();
    // KIP-559 does not drop the list: the coordinator needs every protocol each
    // member supports to intersect them and run the vote.
    const int32_t protocolCount =
        flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    std::vector<std::pair<std::string, std::vector<uint8_t>>> protocols;
    protocols.reserve(static_cast<size_t>(std::max(0, protocolCount)));
    for (int32_t i = 0; i < protocolCount; ++i) {
        const std::string name = flexible ? reader.readCompactString() : reader.readString();
        std::vector<uint8_t> bytes = flexible ? reader.readCompactNullableBytes()
                                              : reader.readNullableBytes();
        if (flexible) skipTags(reader, "join group protocol");
        protocols.emplace_back(name, std::move(bytes));
    }
    // KIP-800 (v8+): the client's reason for (re)joining. The coordinator only
    // logs it (maybePrepareRebalance takes it as the rebalance reason).
    if (version >= 8) {
        if (flexible) (void)reader.readCompactNullableString();
        else (void)reader.readNullableString();
    }
    if (flexible) skipTags(reader, "join group request");

    const std::string clientHost = peerHost(descriptor);
    const int32_t heartbeatInterval = std::max(1000, sessionTimeout / 3);
    // Writes the shared prefix (throttle, error, generation, protocol echo,
    // leader, skip-assignment, member id) plus the leader-only member list.
    // MEMBER_ID_REQUIRED and every error share this path.
    auto writeResponse = [&](int16_t error, const JoinGroupResult& result) {
        const bool ok = error == Error::NONE;
        if (version >= 2) writer.writeInt32(0);  // throttle_time_ms
        writer.writeInt16(error);
        writer.writeInt32(ok ? result.generation : -1);
        // v7+: the group protocol type, null when there is no group protocol to
        // report (KIP-559).
        if (version >= 7) {
            if (ok) writer.writeCompactNullableString(&result.protocolType);
            else writer.writeCompactNullableString(nullptr);
        }
        // protocol_name is a plain string until v7 and nullable from v7 on.
        if (version >= 7) {
            if (ok) writer.writeCompactNullableString(&result.protocol);
            else writer.writeCompactNullableString(nullptr);
        } else if (flexible) {
            writer.writeCompactString(ok ? result.protocol : std::string());
        } else {
            writer.writeString(ok ? result.protocol : std::string());
        }
        const std::string leader = ok ? result.leaderID : std::string();
        // MEMBER_ID_REQUIRED is an in-band error that must carry the freshly
        // allocated id (KIP-394), so the member id is written on the error path
        // too - every other error leaves it empty (getErrorResponse).
        const std::string& member = result.memberID;
        if (flexible) writer.writeCompactString(leader);
        else writer.writeString(leader);
        // KIP-814 (v9+): the leader may skip computing an assignment.
        if (version >= 9) writer.writeBoolean(ok && result.skipAssignment);
        if (flexible) writer.writeCompactString(member);
        else writer.writeString(member);
        // Only the leader receives the member metadata; a follower gets an
        // empty list and never sees the assignor's input (KafkaApis does the
        // same through JoinGroupResult.members).
        const bool sendMembers = ok && result.memberID == result.leaderID;
        const size_t count = sendMembers ? result.members.size() : 0;
        if (flexible) writer.writeCompactArrayLength(count);
        else writer.writeArrayLength(count);
        if (!sendMembers) return;
        for (const GroupMember& m : result.members) {
            if (flexible) writer.writeCompactString(m.memberID);
            else writer.writeString(m.memberID);
            if (version >= 5) {
                if (m.groupInstanceId.empty()) {
                    if (flexible) writer.writeCompactNullableString(nullptr);
                    else writer.writeNullableString(nullptr);
                } else if (flexible) {
                    writer.writeCompactNullableString(&m.groupInstanceId);
                } else {
                    writer.writeNullableString(&m.groupInstanceId);
                }
            }
            if (flexible) writer.writeCompactNullableBytes(&m.metadata);
            else writer.writeNullableBytes(&m.metadata);
            if (flexible) writer.writeUnsignedVarint(0);  // member tags
        }
    };
    try {
        // The single-protocol arguments are placeholders: the full list is the
        // only thing the coordinator reads.
        const JoinGroupResult groupResult = broker.joinGroupWith(
            group, memberID, clientID, clientHost, sessionTimeout, heartbeatInterval,
            protocolType, std::string(), rebalanceTimeout, std::vector<uint8_t>(), username,
            broker.delayedJoinWindowValue(), groupInstanceID, version >= 4, protocols,
            version >= 9);
        writeResponse(groupResult.error, groupResult);
    } catch (const BrokerError& error) {
        JoinGroupResult failure;
        failure.error = error.code;
        writeResponse(error.code, failure);
    }
    if (flexible) writer.writeUnsignedVarint(0);  // response tags
}

void handleHeartbeat(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                     const std::string& username) {
    // KIP-482: Heartbeat became flexible in v4; no field was added after v3.
    const bool flexible = version >= 4;
    const std::string group = flexible ? reader.readCompactString() : reader.readString();
    const int32_t generation = reader.readInt32();
    const std::string memberID = flexible ? reader.readCompactString() : reader.readString();
    // KIP-345 (v3+): the static member's durable instance id (null when dynamic).
    std::string groupInstanceID;
    if (version >= 3) {
        groupInstanceID = flexible ? reader.readCompactNullableString()
                                   : reader.readNullableString();
    }
    if (flexible) skipTags(reader, "heartbeat request");
    if (version >= 1) writer.writeInt32(0);  // throttle_time_ms
    try {
        broker.heartbeatGroup(group, memberID, generation, username, groupInstanceID);
        writer.writeInt16(Error::NONE);
    } catch (const BrokerError& error) {
        writer.writeInt16(error.code);
    }
    if (flexible) writer.writeUnsignedVarint(0);  // response tags
}

void handleLeaveGroup(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                      const std::string& username) {
    // KIP-482: LeaveGroup became flexible in v4. v5 (KIP-800) adds a per-member
    // Reason, which the coordinator only logs.
    const bool flexible = version >= 4;
    const std::string group = flexible ? reader.readCompactString() : reader.readString();
    std::vector<std::pair<std::string, std::string>> members;
    if (version >= 3) {
        // v3 batch form: each identity is (member id, optional instance id).
        const int32_t count =
            flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
        members.reserve(static_cast<size_t>(std::max(0, count)));
        for (int32_t i = 0; i < count; ++i) {
            const std::string memberID = flexible ? reader.readCompactString() : reader.readString();
            const std::string instanceID = flexible ? reader.readCompactNullableString()
                                                    : reader.readNullableString();
            // KIP-800: the reason has no wire effect on the outcome; Apache only
            // puts it in the coordinator's log line.
            if (version >= 5) {
                if (flexible) (void)reader.readCompactNullableString();
                else (void)reader.readNullableString();
            }
            if (flexible) skipTags(reader, "leave group member");
            members.emplace_back(memberID, instanceID);
        }
    } else {
        members.emplace_back(reader.readString(), std::string());
    }
    if (flexible) skipTags(reader, "leave group request");
    if (version >= 1) writer.writeInt32(0);  // throttle_time_ms
    try {
        const std::vector<LeaveMemberResult> results =
            broker.leaveGroupMembers(group, members, username);
        writer.writeInt16(Error::NONE);
        if (version >= 3) {
            if (flexible) writer.writeCompactArrayLength(results.size());
            else writer.writeArrayLength(results.size());
            for (const LeaveMemberResult& result : results) {
                if (flexible) writer.writeCompactString(result.memberID);
                else writer.writeString(result.memberID);
                if (result.groupInstanceId.empty()) {
                    if (flexible) writer.writeCompactNullableString(nullptr);
                    else writer.writeNullableString(nullptr);
                } else if (flexible) {
                    writer.writeCompactNullableString(&result.groupInstanceId);
                } else {
                    writer.writeNullableString(&result.groupInstanceId);
                }
                writer.writeInt16(result.error);
                if (flexible) writer.writeUnsignedVarint(0);  // member tags
            }
        }
    } catch (const BrokerError& error) {
        writer.writeInt16(error.code);
        if (version >= 3) {
            if (flexible) writer.writeCompactArrayLength(0);
            else writer.writeArrayLength(0);
        }
    }
    if (flexible) writer.writeUnsignedVarint(0);  // response tags
}

void handleSyncGroup(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                     const std::string& username) {
    // KIP-482: SyncGroup became flexible in v4 (compact strings/arrays/bytes,
    // a tag section per assignment and one for the frame).
    const bool flexible = version >= 4;
    const std::string group = flexible ? reader.readCompactString() : reader.readString();
    const int32_t generation = reader.readInt32();
    const std::string memberID = flexible ? reader.readCompactString() : reader.readString();
    // KIP-345 (v3+): the static member's durable instance id (null when dynamic).
    std::string groupInstanceID;
    if (version >= 3) {
        groupInstanceID = flexible ? reader.readCompactNullableString()
                                   : reader.readNullableString();
    }
    // KIP-559 (v5+): the client echoes the group's protocol type and name so the
    // coordinator can reject a member that disagrees about the selected
    // protocol. Both are mandatory from v5 on.
    std::string protocolType;
    std::string protocolName;
    bool protocolPresent = true;
    if (version >= 5) {
        std::string type;
        std::string name;
        const bool hasType = reader.readCompactNullableString(type);
        const bool hasName = reader.readCompactNullableString(name);
        if (hasType) protocolType = type;
        if (hasName) protocolName = name;
        protocolPresent = hasType && hasName;
    }
    const int32_t assignmentCount =
        flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    std::vector<std::pair<std::string, std::vector<uint8_t>>> assignments;
    assignments.reserve(static_cast<size_t>(std::max(0, assignmentCount)));
    for (int32_t i = 0; i < assignmentCount; ++i) {
        std::string member =
            flexible ? reader.readCompactString() : reader.readString();
        std::vector<uint8_t> assignment = flexible ? reader.readCompactNullableBytes()
                                                   : reader.readBytes();
        if (flexible) skipTags(reader, "sync group assignment");
        assignments.emplace_back(std::move(member), std::move(assignment));
    }
    if (flexible) skipTags(reader, "sync group request");
    if (version >= 1) writer.writeInt32(0);  // throttle_time_ms
    const std::vector<uint8_t> empty;
    try {
        // KafkaApis checks the mandatory protocol fields before authorizing, so
        // a v5 request missing either one never reaches the coordinator.
        if (!protocolPresent) {
            throw BrokerError(Error::INCONSISTENT_GROUP_PROTOCOL,
                              "protocol type and name are required from v5");
        }
        const SyncGroupResult result =
            broker.syncGroup(group, memberID, generation, std::move(assignments), username,
                             groupInstanceID, protocolType, protocolName);
        writer.writeInt16(Error::NONE);
        if (version >= 5) {
            if (result.protocolKnown) {
                writer.writeCompactNullableString(&result.protocolType);
                writer.writeCompactNullableString(&result.protocolName);
            } else {
                writer.writeCompactNullableString(nullptr);
                writer.writeCompactNullableString(nullptr);
            }
        }
        if (flexible) writer.writeCompactNullableBytes(&result.assignment);
        else writer.writeBytes(result.assignment);
    } catch (const BrokerError& error) {
        writer.writeInt16(error.code);
        if (version >= 5) {
            writer.writeCompactNullableString(nullptr);
            writer.writeCompactNullableString(nullptr);
        }
        // SyncGroupRequest.getErrorResponse keeps the default assignment, i.e.
        // a present-but-empty byte array rather than null.
        if (flexible) writer.writeCompactNullableBytes(&empty);
        else writer.writeBytes(empty);
    }
    if (flexible) writer.writeUnsignedVarint(0);  // response tags
}

void handleDescribeGroups(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                          const std::string& username) {
    // KIP-482: v5 is the first flexible version. The field set is unchanged
    // from v4, so only the encoding differs.
    const bool flexible = version >= 5;
    std::vector<std::string> groups;
    const int32_t groupCount = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    groups.reserve(static_cast<size_t>(std::max(groupCount, 0)));
    for (int32_t i = 0; i < groupCount; ++i) {
        groups.push_back(flexible ? reader.readCompactString() : reader.readString());
    }
    // v3+: the request optionally asks for the authorized-operations bitmask.
    const bool includeAuthorizedOps = version >= 3 ? reader.readBoolean() : false;
    if (flexible) skipTags(reader, "describe groups request");
    const std::vector<GroupDescription> descriptions = broker.describeGroups(groups, username);
    if (version >= 1) writer.writeInt32(0);
    if (flexible) writer.writeCompactArrayLength(descriptions.size());
    else writer.writeArrayLength(descriptions.size());
    for (const GroupDescription& group : descriptions) {
        writer.writeInt16(group.error);
        if (flexible) writer.writeCompactString(group.groupID);
        else writer.writeString(group.groupID);
        if (flexible) writer.writeCompactString(group.state);
        else writer.writeString(group.state);
        if (flexible) writer.writeCompactString(group.protocolType);
        else writer.writeString(group.protocolType);
        if (flexible) writer.writeCompactString(group.protocol);
        else writer.writeString(group.protocol);
        if (flexible) writer.writeCompactArrayLength(group.members.size());
        else writer.writeArrayLength(group.members.size());
        for (const GroupMember& member : group.members) {
            if (flexible) writer.writeCompactString(member.memberID);
            else writer.writeString(member.memberID);
            // v4+: the durable instance id of a static member (null if dynamic).
            if (version >= 4) {
                if (member.groupInstanceId.empty()) {
                    if (flexible) writer.writeCompactNullableString(nullptr);
                    else writer.writeNullableString(nullptr);
                } else if (flexible) {
                    writer.writeCompactNullableString(&member.groupInstanceId);
                } else {
                    writer.writeNullableString(&member.groupInstanceId);
                }
            }
            if (flexible) writer.writeCompactString(member.clientID);
            else writer.writeString(member.clientID);
            if (flexible) writer.writeCompactString(member.clientHost);
            else writer.writeString(member.clientHost);
            // Kafka's `bytes` type is length-prefixed with -1 for null in both
            // encodings; flexible only shrinks the length prefix to a varint.
            if (flexible) writer.writeCompactNullableBytes(&member.metadata);
            else writer.writeNullableBytes(&member.metadata);
            if (flexible) writer.writeCompactNullableBytes(nullptr);
            else writer.writeNullableBytes(nullptr);
            if (flexible) writer.writeUnsignedVarint(0);   // member tagged fields
        }
        // v3+: -2147483648 means "not requested", matching Kafka's default.
        if (version >= 3) {
            writer.writeInt32(includeAuthorizedOps && group.error == Error::NONE
                                  ? broker.groupAuthorizedOperations(group.groupID, username)
                                  : std::numeric_limits<int32_t>::min());
        }
        if (flexible) writer.writeUnsignedVarint(0);       // group tagged fields
    }
    if (flexible) writer.writeUnsignedVarint(0);           // response tagged fields
}

void handleOffsetDelete(Writer& writer, Broker& broker, Reader& reader,
                        const std::string& username) {
    const std::string group = reader.readString();
    struct TopicRequest {
        std::string name;
        std::vector<int32_t> partitions;
    };
    std::vector<TopicRequest> topics;
    const int32_t topicCount = reader.readArrayLength();
    for (int32_t i = 0; i < topicCount; ++i) {
        TopicRequest topic;
        topic.name = reader.readString();
        const int32_t partitionCount = reader.readArrayLength();
        for (int32_t p = 0; p < partitionCount; ++p) topic.partitions.push_back(reader.readInt32());
        topics.push_back(std::move(topic));
    }
    std::vector<std::pair<std::string, int32_t>> requested;
    for (const TopicRequest& topic : topics) {
        for (int32_t partition : topic.partitions) requested.emplace_back(topic.name, partition);
    }
    const Broker::OffsetDeleteResult result = broker.deleteGroupOffsets(group, requested, username);
    // OffsetDeleteResponse (v0): the group-level error code comes first, then
    // throttle_time_ms, then one entry per requested topic.
    writer.writeInt16(result.error);
    writer.writeInt32(0);
    writer.writeArrayLength(topics.size());
    for (const TopicRequest& topic : topics) {
        writer.writeString(topic.name);
        writer.writeArrayLength(topic.partitions.size());
        for (int32_t partition : topic.partitions) {
            const auto key = std::make_pair(topic.name, partition);
            auto found = result.partitions.find(key);
            writer.writeInt32(partition);
            writer.writeInt16(found == result.partitions.end() ? Error::UNKNOWN_SERVER_ERROR
                                                              : found->second);
        }
    }
}

void handleDeleteGroups(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                        const std::string& username) {
    // KIP-482: v2 is the first flexible version.
    const bool flexible = version >= 2;
    const int32_t count = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    std::vector<std::string> names;
    names.reserve(static_cast<size_t>(std::max(count, 0)));
    for (int32_t i = 0; i < count; ++i) {
        names.push_back(flexible ? reader.readCompactString() : reader.readString());
    }
    if (flexible) skipTags(reader, "delete groups request");
    const std::map<std::string, int16_t> results = broker.deleteGroups(names, username);
    // DeleteGroupsResponse carries throttle_time_ms in every version, then one
    // result per requested group.
    writer.writeInt32(0);
    if (flexible) writer.writeCompactArrayLength(names.size());
    else writer.writeArrayLength(names.size());
    for (const std::string& name : names) {
        if (flexible) writer.writeCompactString(name);
        else writer.writeString(name);
        auto found = results.find(name);
        writer.writeInt16(found == results.end() ? Error::UNKNOWN_SERVER_ERROR : found->second);
        if (flexible) writer.writeUnsignedVarint(0);   // result tagged fields
    }
    if (flexible) writer.writeUnsignedVarint(0);       // response tagged fields
}

void handleListGroups(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                      const std::string& username) {
    const bool flexible = version >= 3;
    std::vector<std::string> statesFilter;
    std::vector<std::string> typesFilter;
    if (version >= 4) {
        // KIP-518: an optional case-insensitive state filter. An unknown state
        // simply matches nothing (Kafka does not reject it).
        const int32_t count = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
        for (int32_t i = 0; i < count; ++i) {
            statesFilter.push_back(flexible ? reader.readCompactString() : reader.readString());
        }
        // KIP-848 (v5+): a case-insensitive group type filter.
        if (version >= 5) {
            const int32_t types = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
            for (int32_t i = 0; i < types; ++i) {
                typesFilter.push_back(flexible ? reader.readCompactString() : reader.readString());
            }
        }
    }
    if (flexible) skipTags(reader, "list groups request");
    auto lowercase = [](std::string value) {
        for (char& c : value) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        return value;
    };
    std::vector<std::string> wanted;
    wanted.reserve(statesFilter.size());
    for (const std::string& state : statesFilter) wanted.push_back(lowercase(state));
    // Kafka parses the type filter into Group.GroupType (unknown names map to
    // UNKNOWN) and then keeps a group only when the parsed set contains the
    // type it reports. Every group this broker serves is a classic group, so
    // the filter is satisfied iff it is empty or lists "classic" in any case.
    bool typesMatch = typesFilter.empty();
    for (const std::string& type : typesFilter) {
        if (lowercase(type) == "classic") {
            typesMatch = true;
            break;
        }
    }
    const std::vector<GroupDescription> groups = broker.describeGroups({}, username);
    std::vector<const GroupDescription*> listed;
    for (const GroupDescription& group : groups) {
        if (!typesMatch) continue;
        if (!wanted.empty()) {
            const std::string state = lowercase(group.state);
            bool match = false;
            for (const std::string& filter : wanted) {
                if (filter == state) { match = true; break; }
            }
            if (!match) continue;
        }
        listed.push_back(&group);
    }
    if (version >= 1) writer.writeInt32(0);
    writer.writeInt16(Error::NONE);
    if (flexible) writer.writeCompactArrayLength(listed.size());
    else writer.writeArrayLength(listed.size());
    for (const GroupDescription* group : listed) {
        if (flexible) {
            writer.writeCompactString(group->groupID);
            writer.writeCompactString(group->protocolType);
            if (version >= 4) writer.writeCompactString(group->state);
            // KIP-848 (v5+): the classic coordinator only knows classic groups.
            if (version >= 5) writer.writeCompactString("classic");
            writer.writeUnsignedVarint(0);   // group tagged fields
        } else {
            writer.writeString(group->groupID);
            writer.writeString(group->protocolType);
            if (version >= 4) writer.writeString(group->state);
        }
    }
    if (flexible) writer.writeUnsignedVarint(0);   // response tagged fields
}

void handleDeleteRecords(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                         const std::string& username) {
    struct PartResult {
        int32_t partition;
        OffsetResult result;
    };
    struct TopicResult {
        std::string topic;
        std::vector<PartResult> partitions;
    };
    // KIP-482: DeleteRecords became flexible in v2.
    const bool flexible = version >= 2;
    std::vector<TopicResult> topics;
    const int32_t topicCount =
        flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    for (int32_t i = 0; i < topicCount; ++i) {
        TopicResult topic;
        topic.topic = flexible ? reader.readCompactString() : reader.readString();
        const int32_t partitionCount =
            flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
        for (int32_t j = 0; j < partitionCount; ++j) {
            const int32_t partition = reader.readInt32();
            const int64_t offset = reader.readInt64();
            topic.partitions.push_back(
                {partition, broker.deleteRecords(topic.topic, partition, offset, username)});
            if (flexible) skipTags(reader, "delete records partition");
        }
        if (flexible) skipTags(reader, "delete records topic");
        topics.push_back(std::move(topic));
    }
    (void)reader.readInt32(); // timeout_ms
    if (flexible) skipTags(reader, "delete records request");
    writer.writeInt32(0);     // throttle_time_ms (v0+)
    if (flexible) writer.writeCompactArrayLength(topics.size());
    else writer.writeArrayLength(topics.size());
    for (const TopicResult& topic : topics) {
        if (flexible) writer.writeCompactString(topic.topic);
        else writer.writeString(topic.topic);
        if (flexible) writer.writeCompactArrayLength(topic.partitions.size());
        else writer.writeArrayLength(topic.partitions.size());
        for (const PartResult& partition : topic.partitions) {
            writer.writeInt32(partition.partition);
            // Apache's INVALID_LOW_WATERMARK: a failed partition reports -1.
            writer.writeInt64(partition.result.error == Error::NONE ? partition.result.offset : -1);
            writer.writeInt16(partition.result.error);
            if (flexible) writer.writeUnsignedVarint(0);   // partition result tags
        }
        if (flexible) writer.writeUnsignedVarint(0);       // topic result tags
    }
    if (flexible) writer.writeUnsignedVarint(0);           // response tags
}

//! ConfigType (int8) and documentation for the topic configs this broker knows.
//! Kafka reports both from its ConfigDef; UNKNOWN + null documentation is the
//! protocol-sanctioned answer for a key it has no metadata for.
struct TopicConfigDoc {
    int8_t type = 0;
    const char* documentation = nullptr;
};

TopicConfigDoc topicConfigDoc(const std::string& key) {
    // ConfigType: 1 BOOLEAN, 2 STRING, 3 INT, 4 SHORT, 5 LONG, 6 DOUBLE,
    // 7 LIST, 8 CLASS, 9 PASSWORD.
    if (key == "cleanup.policy") {
        return {7, "The retention policy to use on log segments: delete, compact, or both."};
    }
    if (key == "retention.ms") {
        return {5, "The maximum time a log segment is retained before it is deleted."};
    }
    if (key == "retention.bytes") {
        return {5, "The maximum size a partition may grow to before old segments are deleted."};
    }
    if (key == "segment.bytes") {
        return {3, "The maximum size of a single log segment file."};
    }
    if (key == "max.message.bytes") {
        return {3, "The largest record batch size allowed for a single partition."};
    }
    if (key == "min.insync.replicas") {
        return {3, "The minimum number of replicas that must acknowledge a write."};
    }
    if (key == "delete.retention.ms") {
        return {5, "How long tombstone markers are retained when cleanup.policy is compact."};
    }
    return {};
}

void handleDescribeConfigs(Writer& writer, Broker& broker, Reader& reader,
                           int16_t version, const std::string& username) {
    // KIP-482: DescribeConfigs became flexible in v4.
    const bool flexible = version >= 4;
    struct Resource {
        uint8_t type = 0;
        std::string name;
        std::vector<std::string> keys;
        bool allKeys = true;
    };
    std::vector<Resource> resources;
    const int32_t resourceCount =
        flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    for (int32_t i = 0; i < resourceCount; ++i) {
        Resource resource;
        resource.type = reader.readInt8();
        resource.name = flexible ? reader.readCompactString() : reader.readString();
        const int32_t keyCount = flexible ? reader.readCompactNullableArrayLength()
                                          : reader.readNullableArrayLength();
        resource.allKeys = keyCount < 0;
        for (int32_t k = 0; k < keyCount; ++k) {
            resource.keys.push_back(flexible ? reader.readCompactString() : reader.readString());
        }
        if (flexible) skipTags(reader, "describe configs resource");
        resources.push_back(std::move(resource));
    }
    if (version >= 1) (void)reader.readBoolean(); // include_synonyms
    const bool includeDocumentation = version >= 3 && reader.readBoolean();
    if (flexible) skipTags(reader, "describe configs request");

    writer.writeInt32(0); // throttle_time_ms (all versions)
    if (flexible) writer.writeCompactArrayLength(resources.size());
    else writer.writeArrayLength(resources.size());
    for (const Resource& resource : resources) {
        const int32_t topicType = 2; // ConfigResource.Type.TOPIC
        const std::vector<TopicMetadata> meta =
            resource.type == topicType
                ? broker.topics({resource.name}, false, username, false)
                : std::vector<TopicMetadata>{};
        const int16_t error = resource.type != topicType
                                  ? Error::INVALID_REQUEST
                                  : (meta.empty() ? Error::UNKNOWN_TOPIC_OR_PARTITION
                                                  : meta.front().error);
        writer.writeInt16(error);
        if (flexible) writer.writeCompactNullableString(nullptr);
        else writer.writeNullableString(nullptr);
        writer.writeInt8(resource.type);
        if (flexible) writer.writeCompactString(resource.name);
        else writer.writeString(resource.name);
        if (error != Error::NONE) {
            if (flexible) writer.writeCompactArrayLength(0);
            else writer.writeArrayLength(0);
            if (flexible) writer.writeUnsignedVarint(0); // result tagged fields
            continue;
        }
        const std::map<std::string, std::string>& overrides = meta.front().configs;
        // Report the full known-config universe so callers can discover keys they
        // have not overridden yet (kafka-python's alter_configs validates SET
        // keys against this set). Overridden keys are DYNAMIC_TOPIC_CONFIG;
        // everything else is DEFAULT_CONFIG with the broker default value.
        std::map<std::string, std::string> effective = Broker::defaultTopicConfigs();
        for (const auto& override : overrides) effective[override.first] = override.second;
        std::vector<std::string> names;
        if (resource.allKeys) {
            for (const auto& config : effective) names.push_back(config.first);
        } else {
            for (const std::string& key : resource.keys) {
                if (effective.find(key) != effective.end()) names.push_back(key);
            }
        }
        if (flexible) writer.writeCompactArrayLength(names.size());
        else writer.writeArrayLength(names.size());
        for (const std::string& key : names) {
            const auto override = overrides.find(key);
            const bool isDefault = override == overrides.end();
            const TopicConfigDoc doc = topicConfigDoc(key);
            if (flexible) writer.writeCompactString(key);
            else writer.writeString(key);
            if (flexible) writer.writeCompactNullableString(&effective[key]);
            else writer.writeNullableString(&effective[key]);
            writer.writeBoolean(false);            // read_only
            if (version == 0) writer.writeBoolean(isDefault); // is_default (v0 only)
            if (version >= 1) {
                // DEFAULT_CONFIG (5) when the topic falls back to the broker
                // default, DYNAMIC_TOPIC_CONFIG (1) when overridden.
                writer.writeInt8(isDefault ? 5 : 1);
            }
            writer.writeBoolean(false);            // is_sensitive
            if (version >= 1) {
                // Synonyms are not modelled; an empty array is legal.
                if (flexible) writer.writeCompactArrayLength(0);
                else writer.writeArrayLength(0);
            }
            if (version >= 3) {
                writer.writeInt8(static_cast<uint8_t>(doc.type)); // config_type
                const std::string documentation =
                    includeDocumentation && doc.documentation ? doc.documentation : std::string();
                const std::string* value =
                    includeDocumentation && doc.documentation ? &documentation : nullptr;
                // Documentation is a string field: compact in v4+.
                if (flexible) writer.writeCompactNullableString(value);
                else writer.writeNullableString(value);
            }
            if (flexible) writer.writeUnsignedVarint(0); // config tagged fields
        }
        if (flexible) writer.writeUnsignedVarint(0); // result tagged fields
    }
    if (flexible) writer.writeUnsignedVarint(0); // response tagged fields
}

//! AlterConfigs (API 33) and IncrementalAlterConfigs (API 44) share one request
//! shape; the incremental form adds a per-entry operation byte. A full replace
//! (33) validates every value first and then swaps the topic's whole config map,
//! while the incremental form (44) applies SET/DELETE per key. The response is
//! one result per resource, so a bad topic does not sink its siblings.
//! KIP-482: AlterConfigs became flexible in v2, IncrementalAlterConfigs in v1.
void handleAlterConfigs(Writer& writer, Broker& broker, Reader& reader,
                        int16_t version, const std::string& username, bool incremental) {
    const bool flexible = incremental ? version >= 1 : version >= 2;
    struct Resource {
        uint8_t type = 0;
        std::string name;
        std::vector<AlterConfigEntry> entries;
    };
    struct Result {
        uint8_t type = 0;
        std::string name;
        int16_t error = 0;
        std::string message;
    };
    std::vector<Resource> resources;
    const int32_t resourceCount =
        flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    for (int32_t i = 0; i < resourceCount; ++i) {
        Resource resource;
        resource.type = reader.readInt8();
        resource.name = flexible ? reader.readCompactString() : reader.readString();
        const int32_t configCount =
            flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
        for (int32_t c = 0; c < configCount; ++c) {
            AlterConfigEntry entry;
            entry.name = flexible ? reader.readCompactString() : reader.readString();
            if (incremental) entry.operation = static_cast<int8_t>(reader.readInt8());
            entry.value = flexible ? reader.readCompactNullableString() : reader.readNullableString();
            if (flexible) skipTags(reader, "alter configs entry");
            resource.entries.push_back(std::move(entry));
        }
        if (flexible) skipTags(reader, "alter configs resource");
        resources.push_back(std::move(resource));
    }
    const bool validateOnly = reader.readBoolean();
    if (flexible) skipTags(reader, "alter configs request");

    std::vector<Result> results;
    results.reserve(resources.size());
    for (const Resource& resource : resources) {
        Result result;
        result.type = resource.type;
        result.name = resource.name;
        if (resource.type != 2) { // ConfigResource.Type.TOPIC
            result.error = Error::INVALID_REQUEST;
            result.message = "only topic configs are supported";
        } else {
            try {
                if (incremental) {
                    broker.incrementTopicConfigs(resource.name, resource.entries,
                                                 validateOnly, username);
                } else {
                    broker.alterTopicConfigs(resource.name, resource.entries,
                                             validateOnly, username);
                }
            } catch (const BrokerError& error) {
                result.error = error.code;
                result.message = error.what();
            }
        }
        results.push_back(std::move(result));
    }

    writer.writeInt32(0); // throttle_time_ms (all versions)
    if (flexible) writer.writeCompactArrayLength(results.size());
    else writer.writeArrayLength(results.size());
    for (const Result& result : results) {
        writer.writeInt16(result.error);
        const std::string* message = result.message.empty() ? nullptr : &result.message;
        if (flexible) writer.writeCompactNullableString(message);
        else writer.writeNullableString(message);
        writer.writeInt8(result.type);
        if (flexible) writer.writeCompactString(result.name);
        else writer.writeString(result.name);
        if (flexible) writer.writeUnsignedVarint(0); // result tagged fields
    }
    if (flexible) writer.writeUnsignedVarint(0); // response tagged fields
}

//! DescribeTopicPartitions (API 75, KIP-966, flexible from v0). A paginated,
//! partition-level counterpart to Metadata. Topics are visited in name order;
//! `response_partition_limit` caps how many partitions one page carries, and a
//! non-null `next_cursor` names the first partition of the following page. The
//! cursor is inclusive, matching Apache: a page that ends at partition N of a
//! topic sets the cursor to N, and the next request starts there.
void handleDescribeTopicPartitions(Writer& writer, Broker& broker, Reader& reader,
                                   const std::string& username) {
    std::vector<std::string> requested;
    const int32_t topicCount = reader.readCompactArrayLength();
    for (int32_t i = 0; i < topicCount; ++i) {
        requested.push_back(reader.readCompactString());
        skipTags(reader, "describe topic partitions topic");
    }
    const int32_t requestedLimit = reader.readInt32();
    bool hasCursor = false;
    std::string cursorTopic;
    int32_t cursorPartition = 0;
    // The cursor is a nested nullable struct (KIP-893): 0xff = null, 0x01 = present.
    if (reader.readInt8() != 0xff) {
        hasCursor = true;
        cursorTopic = reader.readCompactString();
        cursorPartition = reader.readInt32();
        skipTags(reader, "describe topic partitions cursor");
    }
    skipTags(reader, "describe topic partitions request");

    const bool fetchAll = requested.empty();
    // Reject a malformed cursor the way Apache raises InvalidRequestException.
    // This API has no request-level error field, so answer with an empty page
    // rather than closing the connection (kafka-python never sends one).
    const bool cursorTopicKnown =
        hasCursor && (fetchAll ||
                      std::find(requested.begin(), requested.end(), cursorTopic) != requested.end());
    if (hasCursor && (cursorPartition < 0 || !cursorTopicKnown)) {
        writer.writeInt32(0);                           // throttle_time_ms
        writer.writeCompactArrayLength(0);              // topics
        writer.writeInt8(0xff);                         // next_cursor: null
        writer.writeUnsignedVarint(0);                  // response tagged fields
        return;
    }

    const int32_t limit = std::clamp<int32_t>(requestedLimit, 1, 2000);
    std::vector<TopicMetadata> meta = broker.topics(requested, false, username, fetchAll);
    std::sort(meta.begin(), meta.end(),
              [](const TopicMetadata& left, const TopicMetadata& right) {
                  return left.name < right.name;
              });
    meta.erase(std::unique(meta.begin(), meta.end(),
                           [](const TopicMetadata& left, const TopicMetadata& right) {
                               return left.name == right.name;
                           }),
               meta.end());

    struct TopicResult {
        int16_t error = 0;
        std::string name;
        std::vector<PartitionMetadata> partitions;
    };
    std::vector<TopicResult> topics;
    int32_t remaining = limit;
    bool haveNext = false;
    std::string nextTopic;
    int32_t nextPartition = 0;
    for (const TopicMetadata& topic : meta) {
        if (hasCursor && topic.name < cursorTopic) continue; // before the cursor
        if (remaining <= 0) {
            // Quota exhausted at a topic boundary: resume at this topic's start.
            haveNext = true;
            nextTopic = topic.name;
            nextPartition = 0;
            break;
        }
        TopicResult result;
        result.name = topic.name;
        if (topic.error != Error::NONE) {
            // A requested topic that does not exist: error entry, no quota used.
            // When fetching all topics this cannot happen (we only iterate existing).
            if (fetchAll) continue;
            result.error = topic.error;
            topics.push_back(std::move(result));
            continue;
        }
        const std::vector<PartitionMetadata> partitions = broker.partitions(topic.name);
        const int32_t size = static_cast<int32_t>(partitions.size());
        const int32_t start = (hasCursor && topic.name == cursorTopic) ? cursorPartition : 0;
        const int32_t upper = std::min(size, start + remaining);
        for (int32_t partition = start; partition < upper; ++partition) {
            result.partitions.push_back(partitions[partition]);
        }
        remaining -= static_cast<int32_t>(result.partitions.size());
        topics.push_back(std::move(result));
        if (upper < size) {
            // More partitions in this topic: the next page starts at `upper`.
            haveNext = true;
            nextTopic = topic.name;
            nextPartition = upper;
            break;
        }
    }

    auto writeInt32Array = [&writer](const std::vector<int32_t>& values) {
        writer.writeCompactArrayLength(values.size());
        for (int32_t value : values) writer.writeInt32(value);
    };

    writer.writeInt32(0);                          // throttle_time_ms
    writer.writeCompactArrayLength(topics.size());
    for (const TopicResult& topic : topics) {
        writer.writeInt16(topic.error);
        writer.writeCompactNullableString(&topic.name);
        const std::vector<uint8_t> id =
            topic.error == Error::NONE ? topicIDFor(topic.name) : std::vector<uint8_t>(16, 0);
        writer.writeRaw(id);
        writer.writeBoolean(false);                 // is_internal
        writer.writeCompactArrayLength(topic.partitions.size());
        for (const PartitionMetadata& partition : topic.partitions) {
            writer.writeInt16(0);                   // partition error_code
            writer.writeInt32(partition.partition);
            writer.writeInt32(partition.leader);
            writer.writeInt32(partition.leaderEpoch);
            writeInt32Array(partition.replicas);
            writeInt32Array(partition.isr);
            writer.writeUnsignedVarint(0);          // eligible_leader_replicas: null
            writer.writeUnsignedVarint(0);          // last_known_elr: null
            writeInt32Array({});                    // offline_replicas: none
            writer.writeUnsignedVarint(0);          // partition tagged fields
        }
        // No authorizer is configured; INT32_MIN is Kafka's "operations not
        // available" marker (same as DescribeCluster).
        writer.writeInt32(std::numeric_limits<int32_t>::min());
        writer.writeUnsignedVarint(0);              // topic tagged fields
    }
    if (haveNext) {
        writer.writeInt8(1);                        // next_cursor: present
        writer.writeCompactString(nextTopic);
        writer.writeInt32(nextPartition);
        writer.writeUnsignedVarint(0);              // cursor tagged fields
    } else {
        writer.writeInt8(0xff);                     // next_cursor: null
    }
    writer.writeUnsignedVarint(0);                  // response tagged fields
}

//! DescribeAcls (API 29, valid 0-3, flexible from v2). Returns every stored
//! binding matching the filter, grouped by resource pattern the way Apache
//! nests `resources[].acls[]`. v0 has no PatternType in either direction: it
//! filters on LITERAL and omits the field from the response.
void handleDescribeAcls(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                        const std::string& username) {
    const bool flexible = version >= 2;
    MQTT::Auth::AclFilter filter;
    filter.resourceType = static_cast<int8_t>(reader.readInt8());
    filter.resourceName = flexible ? reader.readCompactNullableString() : reader.readNullableString();
    // v0 had no PatternType: everything was a literal match, so the field's
    // protocol default (LITERAL = 3) applies when it is absent.
    if (version >= 1) filter.patternType = static_cast<int8_t>(reader.readInt8());
    else filter.patternType = MQTT::Auth::PATTERN_LITERAL;
    filter.principal = flexible ? reader.readCompactNullableString() : reader.readNullableString();
    filter.host = flexible ? reader.readCompactNullableString() : reader.readNullableString();
    filter.operation = static_cast<int8_t>(reader.readInt8());
    filter.permissionType = static_cast<int8_t>(reader.readInt8());
    if (flexible) skipTags(reader, "describe acls request");

    // Reading the ACL store is a cluster DESCRIBE operation. A denied caller
    // gets the request-level error, exactly as Apache answers.
    const bool forbidden =
        broker.aclClusterForbidden(username, MQTT::Auth::KafkaOperation::CLUSTER_DESCRIBE);
    const std::vector<MQTT::Auth::AclBinding> bindings =
        forbidden ? std::vector<MQTT::Auth::AclBinding>() : broker.describeAcls(filter);
    const int16_t error = forbidden ? Error::CLUSTER_AUTHORIZATION_FAILED : Error::NONE;
    const std::string message = forbidden ? std::string("not authorized to describe ACLs")
                                          : std::string();

    writer.writeInt32(0); // throttle_time_ms
    writer.writeInt16(error);
    if (message.empty()) {
        if (flexible) writer.writeCompactNullableString(nullptr);
        else writer.writeNullableString(nullptr);
    } else {
        if (flexible) writer.writeCompactNullableString(&message);
        else writer.writeNullableString(&message);
    }
    // Apache groups the flat binding list by resource pattern: one entry per
    // (resource type, name, pattern type) with its ACL entries nested.
    struct ResourceGroup {
        int8_t type = 0;
        std::string name;
        int8_t pattern = 0;
        std::vector<MQTT::Auth::AclBinding> acls;
    };
    std::vector<ResourceGroup> groups;
    for (const MQTT::Auth::AclBinding& binding : bindings) {
        bool appended = false;
        for (ResourceGroup& group : groups) {
            if (group.type == binding.resourceType && group.name == binding.resourceName &&
                group.pattern == binding.patternType) {
                group.acls.push_back(binding);
                appended = true;
                break;
            }
        }
        if (!appended) {
            ResourceGroup group;
            group.type = binding.resourceType;
            group.name = binding.resourceName;
            group.pattern = binding.patternType;
            group.acls.push_back(binding);
            groups.push_back(std::move(group));
        }
    }

    if (flexible) {
        writer.writeCompactArrayLength(groups.size());
        for (const ResourceGroup& group : groups) {
            writer.writeInt8(group.type);
            writer.writeCompactString(group.name);
            writer.writeInt8(group.pattern);   // v2+ always carries PatternType
            writer.writeCompactArrayLength(group.acls.size());
            for (const MQTT::Auth::AclBinding& binding : group.acls) {
                writer.writeCompactString(binding.principal);
                writer.writeCompactString(binding.host);
                writer.writeInt8(binding.operation);
                writer.writeInt8(binding.permissionType);
                writer.writeUnsignedVarint(0); // per-acl tagged fields
            }
            writer.writeUnsignedVarint(0);     // per-resource tagged fields
        }
        writer.writeUnsignedVarint(0);         // top-level tagged fields
    } else {
        writer.writeArrayLength(groups.size());
        for (const ResourceGroup& group : groups) {
            writer.writeInt8(group.type);
            writer.writeString(group.name);
            // PatternType only exists from v1; a v0 response has no such byte.
            if (version >= 1) writer.writeInt8(group.pattern);
            writer.writeArrayLength(group.acls.size());
            for (const MQTT::Auth::AclBinding& binding : group.acls) {
                writer.writeString(binding.principal);
                writer.writeString(binding.host);
                writer.writeInt8(binding.operation);
                writer.writeInt8(binding.permissionType);
            }
        }
    }
}

//! CreateAcls (API 30, valid 0-3, flexible from v2). v0 has no
//! ResourcePatternType, so a v0 creation is always LITERAL. Create is idempotent: a
//! duplicate binding is a per-creation success with no change, matching Kafka's
//! AclAuthorizer. Each request is first gated on cluster ALTER, like Apache.
void handleCreateAcls(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                      const std::string& username) {
    const bool flexible = version >= 2;
    struct Creation {
        MQTT::Auth::AclBinding binding;
        int16_t error = 0;
        std::string message;
    };
    std::vector<Creation> creations;
    const int32_t count = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    for (int32_t i = 0; i < count; ++i) {
        Creation creation;
        MQTT::Auth::AclBinding& binding = creation.binding;
        binding.resourceType = static_cast<int8_t>(reader.readInt8());
        binding.resourceName = flexible ? reader.readCompactNullableString() : reader.readNullableString();
        if (version >= 1) binding.patternType = static_cast<int8_t>(reader.readInt8());
        binding.principal = flexible ? reader.readCompactNullableString() : reader.readNullableString();
        binding.host = flexible ? reader.readCompactNullableString() : reader.readNullableString();
        binding.operation = static_cast<int8_t>(reader.readInt8());
        binding.permissionType = static_cast<int8_t>(reader.readInt8());
        if (flexible) skipTags(reader, "create acls creation");
        // Apache validates the binding shape before persisting anything.
        const std::string problem = MQTT::Auth::validateAclBinding(binding);
        if (!problem.empty()) {
            creation.error = Error::INVALID_REQUEST;
            creation.message = problem;
        }
        creations.push_back(std::move(creation));
    }
    if (flexible) skipTags(reader, "create acls request");

    // Cluster authorisation: a caller without CLUSTER ALTER gets every creation
    // reported as failed rather than the connection dropped.
    bool forbidden = false;
    if (broker.aclClusterForbidden(username, MQTT::Auth::KafkaOperation::CLUSTER_ADMIN)) {
        forbidden = true;
    }

    std::vector<MQTT::Auth::AclBinding> toCreate;
    if (!forbidden) {
        for (Creation& creation : creations) {
            if (creation.error == 0) toCreate.push_back(creation.binding);
        }
        broker.createAcls(toCreate);
    }

    writer.writeInt32(0);
    if (flexible) writer.writeCompactArrayLength(creations.size());
    else writer.writeArrayLength(creations.size());
    for (const Creation& creation : creations) {
        writer.writeInt16(forbidden ? Error::CLUSTER_AUTHORIZATION_FAILED : creation.error);
        const std::string& message = forbidden ? std::string("not authorized to create ACLs")
                                               : creation.message;
        if (message.empty()) {
            if (flexible) writer.writeCompactNullableString(nullptr);
            else writer.writeNullableString(nullptr);
        } else {
            if (flexible) writer.writeCompactNullableString(&message);
            else writer.writeNullableString(&message);
        }
        if (flexible) writer.writeUnsignedVarint(0); // per-creation tagged fields
    }
    if (flexible) writer.writeUnsignedVarint(0);     // top-level tagged fields
}

//! DeleteAcls (API 31, valid 0-3, flexible from v2). v0 filters on LITERAL and
//! omits PatternType from the echoed bindings. Removes every binding matching
//! each filter and echoes them back.
void handleDeleteAcls(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                      const std::string& username) {
    const bool flexible = version >= 2;
    std::vector<MQTT::Auth::AclFilter> filters;
    const int32_t count = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    for (int32_t i = 0; i < count; ++i) {
        MQTT::Auth::AclFilter filter;
        filter.resourceType = static_cast<int8_t>(reader.readInt8());
        filter.resourceName = flexible ? reader.readCompactNullableString() : reader.readNullableString();
        // v0 had no PatternType: match LITERAL, its protocol default.
        if (version >= 1) filter.patternType = static_cast<int8_t>(reader.readInt8());
        else filter.patternType = MQTT::Auth::PATTERN_LITERAL;
        filter.principal = flexible ? reader.readCompactNullableString() : reader.readNullableString();
        filter.host = flexible ? reader.readCompactNullableString() : reader.readNullableString();
        filter.operation = static_cast<int8_t>(reader.readInt8());
        filter.permissionType = static_cast<int8_t>(reader.readInt8());
        if (flexible) skipTags(reader, "delete acls filter");
        filters.push_back(filter);
    }
    if (flexible) skipTags(reader, "delete acls request");

    bool forbidden =
        broker.aclClusterForbidden(username, MQTT::Auth::KafkaOperation::CLUSTER_ADMIN);
    std::vector<MQTT::Auth::AclDeleteResult> results;
    if (forbidden) {
        results.resize(filters.size());
    } else {
        results = broker.deleteAcls(filters);
    }

    writer.writeInt32(0);
    if (flexible) writer.writeCompactArrayLength(results.size());
    else writer.writeArrayLength(results.size());
    for (size_t i = 0; i < results.size(); ++i) {
        const MQTT::Auth::AclDeleteResult& result = results[i];
        writer.writeInt16(forbidden ? Error::CLUSTER_AUTHORIZATION_FAILED : result.error);
        const std::string message = forbidden ? std::string("not authorized to delete ACLs")
                                              : std::string();
        if (message.empty()) {
            if (flexible) writer.writeCompactNullableString(nullptr);
            else writer.writeNullableString(nullptr);
        } else {
            if (flexible) writer.writeCompactNullableString(&message);
            else writer.writeNullableString(&message);
        }
        const std::vector<MQTT::Auth::AclBinding> matched =
            forbidden ? std::vector<MQTT::Auth::AclBinding>() : result.matched;
        if (flexible) writer.writeCompactArrayLength(matched.size());
        else writer.writeArrayLength(matched.size());
        for (const MQTT::Auth::AclBinding& binding : matched) {
            writer.writeInt16(0);                    // per-matching-acl error_code
            if (flexible) writer.writeCompactNullableString(nullptr);
            else writer.writeNullableString(nullptr);
            writer.writeInt8(binding.resourceType);
            if (flexible) {
                writer.writeCompactString(binding.resourceName);
                writer.writeInt8(binding.patternType);
                writer.writeCompactString(binding.principal);
                writer.writeCompactString(binding.host);
            } else {
                writer.writeString(binding.resourceName);
                // PatternType only exists from v1.
                if (version >= 1) writer.writeInt8(binding.patternType);
                writer.writeString(binding.principal);
                writer.writeString(binding.host);
            }
            writer.writeInt8(binding.operation);
            writer.writeInt8(binding.permissionType);
            if (flexible) writer.writeUnsignedVarint(0);
        }
        if (flexible) writer.writeUnsignedVarint(0); // per-filter tagged fields
    }
    if (flexible) writer.writeUnsignedVarint(0);     // top-level tagged fields
}

//! The effective config set of one topic: broker defaults merged with topic
//! overrides, in the shape CreateTopics v5+ returns under KIP-525. `source` is
//! 1 (DYNAMIC_TOPIC_CONFIG) for an override and 5 (DEFAULT_CONFIG) otherwise,
//! the same codes DescribeConfigs uses.
struct EffectiveTopicConfig {
    std::string name;
    std::string value;
    int8_t source = 5;
};

std::vector<EffectiveTopicConfig> effectiveTopicConfigs(Broker& broker, const std::string& topic,
                                                        const std::string& username) {
    std::vector<EffectiveTopicConfig> entries;
    const std::vector<TopicMetadata> meta = broker.topics({topic}, false, username, false);
    if (meta.empty() || meta.front().error != Error::NONE) return entries;
    std::map<std::string, std::string> effective = Broker::defaultTopicConfigs();
    for (const auto& entry : meta.front().configs) effective[entry.first] = entry.second;
    for (const auto& entry : effective) {
        const bool overridden = meta.front().configs.count(entry.first) != 0;
        entries.push_back({entry.first, entry.second, static_cast<int8_t>(overridden ? 1 : 5)});
    }
    return entries;
}

void handleCreatePartitions(Writer& writer, Broker& broker, Reader& reader,
                            int16_t version, const std::string& username) {
    // KIP-482: CreatePartitions became flexible in v2.
    const bool flexible = version >= 2;
    struct TopicRequest {
        std::string topic;
        int32_t newCount;
    };
    std::vector<TopicRequest> requests;
    const int32_t count = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    for (int32_t i = 0; i < count; ++i) {
        TopicRequest request;
        request.topic = flexible ? reader.readCompactString() : reader.readString();
        request.newCount = reader.readInt32();
        const int32_t assignmentCount = flexible ? reader.readCompactNullableArrayLength()
                                                 : reader.readNullableArrayLength();
        for (int32_t j = 0; j < assignmentCount; ++j) {
            const int32_t brokerCount =
                flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
            for (int32_t k = 0; k < brokerCount; ++k) (void)reader.readInt32();
            if (flexible) skipTags(reader, "create partitions assignment");
        }
        if (flexible) skipTags(reader, "create partitions topic");
        requests.push_back(std::move(request));
    }
    // As in CreateTopics: validate_only trails the topic array, so parsing must
    // finish before the first partition is opened.
    (void)reader.readInt32();                       // timeout_ms
    const bool validateOnly = reader.readBoolean(); // validate_only (since v0)
    if (flexible) skipTags(reader, "create partitions request");

    struct Result {
        std::string topic;
        int16_t error;
        std::string message;
    };
    std::vector<Result> results;
    for (const TopicRequest& request : requests) {
        try {
            broker.createPartitions(request.topic, request.newCount, username, validateOnly);
            results.push_back({request.topic, Error::NONE, {}});
        } catch (const BrokerError& error) {
            results.push_back({request.topic, error.code, error.what()});
        }
    }
    writer.writeInt32(0); // throttle_time_ms (present since v0)
    if (flexible) writer.writeCompactArrayLength(results.size());
    else writer.writeArrayLength(results.size());
    for (const Result& result : results) {
        if (flexible) writer.writeCompactString(result.topic);
        else writer.writeString(result.topic);
        writer.writeInt16(result.error);
        const std::string* message =
            (result.error == Error::NONE || result.message.empty()) ? nullptr : &result.message;
        if (flexible) writer.writeCompactNullableString(message);
        else writer.writeNullableString(message);
        if (flexible) writer.writeUnsignedVarint(0); // result tagged fields
    }
    if (flexible) writer.writeUnsignedVarint(0); // response tagged fields
}

void handleCreateTopics(Writer& writer, Broker& broker, Reader& reader,
                        int16_t version, const std::string& username) {
    // KIP-482: CreateTopics became flexible in v5, the same version that
    // returns topic configs (KIP-525).
    const bool flexible = version >= 5;
    struct TopicRequest {
        std::string topic;
        int32_t partitions;
        int16_t replicationFactor;
        int32_t assignments;
        std::map<std::string, std::string> configs;
    };
    std::vector<TopicRequest> requests;
    const int32_t count = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    for (int32_t i = 0; i < count; ++i) {
        TopicRequest request;
        request.topic = flexible ? reader.readCompactString() : reader.readString();
        request.partitions = reader.readInt32();
        request.replicationFactor = reader.readInt16();
        request.assignments =
            flexible ? reader.readCompactArrayLength() : reader.readNullableArrayLength();
        for (int32_t j = 0; j < request.assignments; ++j) {
            (void)reader.readInt32();
            const int32_t replicas =
                flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
            for (int32_t k = 0; k < replicas; ++k) (void)reader.readInt32();
            if (flexible) skipTags(reader, "create topics assignment");
        }
        const int32_t configCount =
            flexible ? reader.readCompactArrayLength() : reader.readNullableArrayLength();
        for (int32_t j = 0; j < configCount; ++j) {
            // Read in order: assignment evaluation order is right-to-left, so
            // inlining both calls would swap the name and the value.
            const std::string key =
                flexible ? reader.readCompactString() : reader.readString();
            const std::string value =
                flexible ? reader.readCompactNullableString() : reader.readNullableString();
            request.configs[key] = value;
            if (flexible) skipTags(reader, "create topics config");
        }
        if (flexible) skipTags(reader, "create topics topic");
        requests.push_back(std::move(request));
    }
    // timeout_ms and validate_only trail the topic array. They must be parsed
    // before any topic is created, otherwise validate_only is still unread when
    // the first createTopic call would already have written to disk.
    (void)reader.readInt32();
    const bool validateOnly = version >= 1 && reader.readBoolean();
    if (flexible) skipTags(reader, "create topics request");

    struct TopicResult {
        std::string topic;
        int16_t error = Error::NONE;
        std::string message;
        int32_t partitions = -1;
        int16_t replicationFactor = -1;
        std::vector<EffectiveTopicConfig> configs;
    };
    std::vector<TopicResult> results;
    for (const TopicRequest& request : requests) {
        TopicResult result;
        result.topic = request.topic;
        try {
            if (request.assignments > 0) {
                throw BrokerError(Error::INVALID_REPLICA_ASSIGNMENT,
                                  "manual replica assignment is unsupported");
            }
            int32_t partitions = request.partitions;
            int16_t replicationFactor = request.replicationFactor;
            // KIP-464 (v4): -1 means "use the broker default" (1 here), and is
            // only legal when no manual assignment is supplied.
            if (version >= 4 && request.assignments <= 0) {
                if (partitions == -1) partitions = 1;
                if (replicationFactor == -1) replicationFactor = 1;
            }
            broker.createTopic(request.topic, partitions, replicationFactor, request.configs,
                               username, validateOnly);
            result.partitions = partitions;
            result.replicationFactor = replicationFactor;
            // KIP-525: a real creation reports the effective config set. A dry
            // run leaves no topic behind, so there is nothing to describe.
            if (version >= 5 && !validateOnly) {
                result.configs = effectiveTopicConfigs(broker, request.topic, username);
            }
        } catch (const BrokerError& error) {
            result.error = error.code;
            result.message = error.what();
        }
        results.push_back(std::move(result));
    }
    if (version >= 2) writer.writeInt32(0); // throttle_time_ms
    if (flexible) writer.writeCompactArrayLength(results.size());
    else writer.writeArrayLength(results.size());
    for (const TopicResult& result : results) {
        if (flexible) writer.writeCompactString(result.topic);
        else writer.writeString(result.topic);
        if (version >= 7) {
            // The id only exists once the topic does; a failed or dry-run entry
            // keeps Kafka's ZERO_UUID default.
            const bool created = result.error == Error::NONE && !validateOnly;
            const std::vector<uint8_t> id =
                created ? topicIDFor(result.topic) : std::vector<uint8_t>(16, 0);
            writer.writeRaw(id);
        }
        writer.writeInt16(result.error);
        if (version >= 1) {
            const std::string* message =
                (result.error == Error::NONE || result.message.empty()) ? nullptr : &result.message;
            if (flexible) writer.writeCompactNullableString(message);
            else writer.writeNullableString(message);
        }
        if (version >= 5) {
            writer.writeInt32(result.partitions);     // NumPartitions
            writer.writeInt16(result.replicationFactor); // ReplicationFactor
            writer.writeCompactArrayLength(result.configs.size());
            for (const EffectiveTopicConfig& config : result.configs) {
                writer.writeCompactString(config.name);
                writer.writeCompactNullableString(&config.value);
                writer.writeBoolean(false);                      // read_only
                writer.writeInt8(static_cast<uint8_t>(config.source));
                writer.writeBoolean(false);                      // is_sensitive
                writer.writeUnsignedVarint(0);                   // config tagged fields
            }
        }
        if (flexible) writer.writeUnsignedVarint(0); // per-topic tagged fields
    }
    if (flexible) writer.writeUnsignedVarint(0); // response tagged fields
}

void handleDeleteTopics(Writer& writer, Broker& broker, Reader& reader,
                        int16_t version, const std::string& username) {
    // KIP-482: DeleteTopics became flexible in v4. v6 replaces the name array
    // with states that may address a topic by UUID instead of (or as well as)
    // by name.
    const bool flexible = version >= 4;
    const std::vector<uint8_t> zeroID(16, 0);
    struct TopicRequest {
        std::string name;
        bool hasName;
        std::vector<uint8_t> id;
    };
    std::vector<TopicRequest> requests;
    const int32_t count = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    if (version >= 6) {
        for (int32_t i = 0; i < count; ++i) {
            TopicRequest request{"", false, zeroID};
            std::string name;
            if (reader.readCompactNullableString(name)) {
                request.name = name;
                request.hasName = true;
            }
            request.id = reader.readRaw(16);
            skipTags(reader, "delete topics topic");
            requests.push_back(std::move(request));
        }
    } else {
        for (int32_t i = 0; i < count; ++i) {
            TopicRequest request{flexible ? reader.readCompactString() : reader.readString(), true,
                                 zeroID};
            requests.push_back(std::move(request));
        }
    }
    (void)reader.readInt32(); // timeout_ms
    if (flexible) skipTags(reader, "delete topics request");

    struct Result {
        std::string name;
        bool hasName;
        std::vector<uint8_t> id;
        int16_t error = Error::NONE;
        std::string message;
    };
    std::vector<Result> results;
    for (const TopicRequest& request : requests) {
        Result result{request.name, request.hasName, request.id, Error::NONE, {}};
        try {
            if (version >= 6) {
                // Apache rejects the whole request when a state carries both or
                // neither; per-topic INVALID_REQUEST keeps the siblings usable.
                const bool hasID = request.id != zeroID;
                if (result.hasName && hasID) {
                    throw BrokerError(Error::INVALID_REQUEST,
                                      "topic name and topic id cannot both be specified");
                }
                if (!result.hasName && !hasID) {
                    throw BrokerError(Error::INVALID_REQUEST,
                                      "one of topic name or topic id must be specified");
                }
                if (!result.hasName) {
                    const std::optional<std::string> resolved = broker.topicNameForID(result.id);
                    if (!resolved) {
                        // Name stays null in the response, as in Kafka.
                        result.error = Error::UNKNOWN_TOPIC_ID;
                        results.push_back(std::move(result));
                        continue;
                    }
                    result.name = *resolved;
                    result.hasName = true;
                }
            }
            broker.deleteTopic(result.name, username);
        } catch (const BrokerError& error) {
            result.error = error.code;
            result.message = error.what();
        }
        results.push_back(std::move(result));
    }
    if (version >= 1) writer.writeInt32(0); // throttle_time_ms
    if (flexible) writer.writeCompactArrayLength(results.size());
    else writer.writeArrayLength(results.size());
    for (const Result& result : results) {
        if (flexible) {
            if (result.hasName) writer.writeCompactNullableString(&result.name);
            else writer.writeCompactNullableString(nullptr);
        } else {
            writer.writeString(result.name);
        }
        if (version >= 6) writer.writeRaw(result.id);
        writer.writeInt16(result.error);
        if (version >= 5) {
            const std::string* message =
                (result.error == Error::NONE || result.message.empty()) ? nullptr : &result.message;
            if (flexible) writer.writeCompactNullableString(message);
            else writer.writeNullableString(message);
        }
        if (flexible) writer.writeUnsignedVarint(0); // per-topic tagged fields
    }
    if (flexible) writer.writeUnsignedVarint(0); // response tagged fields
}

void handleElectLeaders(Writer& writer, Broker& broker, Reader& reader,
                       int16_t version, const std::string& username) {
    // KIP-482: v2 is the first flexible version.
    const bool flexible = version >= 2;
    int8_t electionType = 0;
    if (version >= 1) electionType = reader.readInt8();
    struct TopicResult {
        std::string topic;
        std::vector<std::pair<int32_t, int16_t>> partitions;
    };
    std::vector<TopicResult> results;
    // TopicPartitions is nullable: a null array means "elect every partition".
    const int32_t topicCount =
        flexible ? reader.readCompactNullableArrayLength() : reader.readNullableArrayLength();
    for (int32_t i = 0; i < topicCount; ++i) {
        TopicResult topic;
        topic.topic = flexible ? reader.readCompactString() : reader.readString();
        const int32_t partitionCount =
            flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
        for (int32_t j = 0; j < partitionCount; ++j) {
            const int32_t partition = reader.readInt32();
            int16_t error = Error::NONE;
            try {
                if (electionType != 0) throw BrokerError(Error::INVALID_REQUEST,
                                                         "unclean election is unsupported");
                broker.validatePartitionElection(topic.topic, partition, username);
            } catch (const BrokerError& failure) {
                error = failure.code;
            }
            topic.partitions.emplace_back(partition, error);
        }
        if (flexible) skipTags(reader, "elect leaders topic");
        results.push_back(std::move(topic));
    }
    (void)reader.readInt32();   // timeout_ms
    if (flexible) skipTags(reader, "elect leaders request");
    writer.writeInt32(0);
    if (version >= 1) writer.writeInt16(Error::NONE);
    if (flexible) writer.writeCompactArrayLength(results.size());
    else writer.writeArrayLength(results.size());
    for (const TopicResult& topic : results) {
        if (flexible) writer.writeCompactString(topic.topic);
        else writer.writeString(topic.topic);
        if (flexible) writer.writeCompactArrayLength(topic.partitions.size());
        else writer.writeArrayLength(topic.partitions.size());
        for (const auto& partition : topic.partitions) {
            writer.writeInt32(partition.first);
            writer.writeInt16(partition.second);
            if (flexible) writer.writeCompactNullableString(nullptr);
            else writer.writeNullableString(nullptr);
            if (flexible) writer.writeUnsignedVarint(0);   // partition tagged fields
        }
        if (flexible) writer.writeUnsignedVarint(0);       // topic tagged fields
    }
    if (flexible) writer.writeUnsignedVarint(0);           // response tagged fields
}

void handleAlterPartitions(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                           const std::string& username) {
    // AlterPartition is flexible from v0 (KIP-482 / KIP-841): compact strings,
    // compact arrays and tagged fields everywhere. v1 adds LeaderRecoveryState
    // (KIP-704), v2 swaps TopicName for TopicId (KIP-841), and v3 replaces the
    // NewIsr[] of broker ids with NewIsrWithEpochs[] of (BrokerId, BrokerEpoch)
    // pairs (KIP-903).
    struct PartitionRequest {
        int32_t index = 0;
        int32_t leaderEpoch = -1;
        std::vector<int32_t> isr;
        int8_t leaderRecoveryState = 0;
        int32_t partitionEpoch = -1;
    };
    struct TopicRequest {
        std::string name;
        std::vector<uint8_t> id;
        std::vector<PartitionRequest> partitions;
    };
    struct PartitionResult {
        int32_t index = 0;
        int16_t error = Error::NONE;
        AlterPartitionResult state;
    };
    struct TopicResult {
        std::string name;
        std::vector<uint8_t> id;
        std::vector<PartitionResult> partitions;
    };

    const int32_t brokerID = reader.readInt32();
    const int64_t brokerEpoch = reader.readInt64();
    std::vector<TopicRequest> topics;
    const int32_t topicCount = reader.readCompactArrayLength();
    for (int32_t i = 0; i < topicCount; ++i) {
        TopicRequest topic;
        if (version >= 2) {
            topic.id = reader.readRaw(16);
        } else {
            topic.name = reader.readCompactString();
        }
        const int32_t partitionCount = reader.readCompactArrayLength();
        for (int32_t j = 0; j < partitionCount; ++j) {
            PartitionRequest partition;
            partition.index = reader.readInt32();
            partition.leaderEpoch = reader.readInt32();
            const int32_t replicaCount = reader.readCompactArrayLength();
            for (int32_t k = 0; k < replicaCount; ++k) {
                if (version >= 3) {
                    const int32_t replicaID = reader.readInt32();
                    (void)reader.readInt64();   // BrokerEpoch is informational here
                    partition.isr.push_back(replicaID);
                } else {
                    partition.isr.push_back(reader.readInt32());
                }
            }
            if (version >= 1) partition.leaderRecoveryState = reader.readInt8();
            partition.partitionEpoch = reader.readInt32();
            skipTags(reader, "alter partition partition");
            topic.partitions.push_back(std::move(partition));
        }
        skipTags(reader, "alter partition topic");
        topics.push_back(std::move(topic));
    }
    skipTags(reader, "alter partition request");

    // KafkaApis.authorizeClusterOperation(CLUSTER_ACTION) runs before the
    // controller sees the request, and a broker id/epoch this node no longer is
    // gets a top-level STALE_BROKER_EPOCH with no topic results.
    int16_t topLevelError = Error::NONE;
    if (broker.aclClusterForbidden(username, MQTT::Auth::KafkaOperation::CLUSTER_ACTION)) {
        topLevelError = Error::CLUSTER_AUTHORIZATION_FAILED;
    } else if (brokerID != broker.brokerID() || brokerEpoch != 0) {
        topLevelError = Error::STALE_BROKER_EPOCH;
    }

    std::vector<TopicResult> results;
    if (topLevelError == Error::NONE) {
        for (const TopicRequest& topic : topics) {
            TopicResult result;
            result.name = topic.name;
            result.id = topic.id;
            std::optional<std::string> resolved;
            if (version >= 2) {
                resolved = broker.topicNameForID(topic.id);
            } else {
                resolved = topic.name;
            }
            for (const PartitionRequest& partition : topic.partitions) {
                PartitionResult entry;
                entry.index = partition.index;
                if (!resolved) {
                    // KIP-516: v2+ names a topic by id, so an id this broker does
                    // not know is UNKNOWN_TOPIC_ID rather than a missing name.
                    entry.error = Error::UNKNOWN_TOPIC_ID;
                } else {
                    entry.state = broker.alterPartition(
                        *resolved, partition.index, partition.leaderEpoch, partition.isr,
                        partition.leaderRecoveryState, partition.partitionEpoch, version,
                        username);
                    entry.error = entry.state.error;
                }
                result.partitions.push_back(std::move(entry));
            }
            results.push_back(std::move(result));
        }
    }

    auto writeIsr = [&](const std::vector<int32_t>& isr) {
        writer.writeCompactArrayLength(static_cast<int32_t>(isr.size()));
        for (int32_t replica : isr) writer.writeInt32(replica);
    };

    writer.writeInt32(0);   // throttle
    writer.writeInt16(topLevelError);
    writer.writeCompactArrayLength(static_cast<int32_t>(results.size()));
    for (const TopicResult& topic : results) {
        if (version >= 2) {
            const std::vector<uint8_t> zeroID(16, 0);
            writer.writeRaw(topic.id.empty() ? zeroID : topic.id);
        } else {
            writer.writeCompactString(topic.name);
        }
        writer.writeCompactArrayLength(static_cast<int32_t>(topic.partitions.size()));
        for (const PartitionResult& partition : topic.partitions) {
            writer.writeInt32(partition.index);
            writer.writeInt16(partition.error);
            if (partition.error == Error::NONE) {
                writer.writeInt32(partition.state.leader);
                writer.writeInt32(partition.state.leaderEpoch);
                writeIsr(partition.state.isr);
                if (version >= 1) {
                    writer.writeInt8(static_cast<uint8_t>(partition.state.leaderRecoveryState));
                }
                writer.writeInt32(partition.state.partitionEpoch);
            } else {
                // Schema defaults for the error branch; clients read ErrorCode
                // and ignore the rest.
                writer.writeInt32(0);   // LeaderId
                writer.writeInt32(0);   // LeaderEpoch
                writeIsr({});
                if (version >= 1) writer.writeInt8(0);
                writer.writeInt32(0);   // PartitionEpoch
            }
            writer.writeUnsignedVarint(0);      // partition tagged fields
        }
        writer.writeUnsignedVarint(0);          // topic tagged fields
    }
    writer.writeUnsignedVarint(0);              // response tagged fields
}

void handleInitProducerID(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                          const std::string& clientID, const std::string& username) {
    const bool flexible = version >= 2;
    std::string transactionalID;
    const bool hasTransactionalID =
        flexible ? reader.readCompactNullableString(transactionalID)
                 : reader.readNullableString(transactionalID);
    const int32_t timeout = reader.readInt32();
    // KIP-360 (v3+): the producer may present the id and epoch it already holds.
    int64_t expectedProducerID = -1;
    int16_t expectedEpoch = -1;
    if (version >= 3) {
        expectedProducerID = reader.readInt64();
        expectedEpoch = reader.readInt16();
    }
    if (flexible) skipTags(reader, "init producer id request");
    auto write = [&](int16_t error, int64_t producerID, int16_t epoch) {
        writer.writeInt32(0);   // throttle
        writer.writeInt16(error);
        writer.writeInt64(producerID);
        writer.writeInt16(epoch);
        if (flexible) writer.writeUnsignedVarint(0);
    };
    // KafkaApis rejects a half-specified (id, epoch) pair outright, and an
    // empty (non-null) transactional id is INVALID_REQUEST; a null id is the
    // idempotent producer and is always accepted.
    if ((expectedProducerID == -1) != (expectedEpoch == -1) ||
        (hasTransactionalID && transactionalID.empty())) {
        write(Error::INVALID_REQUEST, -1, -1);
        return;
    }
    InitProducerResult result;
    try {
        result = broker.initProducerID(transactionalID, timeout, clientID, username,
                                       expectedProducerID, expectedEpoch);
    } catch (const BrokerError& failure) {
        // The coordinator can refuse before the KIP-360 logic runs (e.g. the
        // implicit abort of a transaction whose topic was deleted). Answer
        // with the error instead of dropping the connection.
        result = {failure.code, -1, -1};
    }
    int16_t error = result.error;
    // KIP-360 renamed INVALID_PRODUCER_EPOCH to PRODUCER_FENCED; clients older
    // than v4 do not know the new code and keep the old handling.
    if (version < 4 && error == Error::PRODUCER_FENCED) error = Error::INVALID_PRODUCER_EPOCH;
    write(error, result.producerID, result.producerEpoch);
}

void handleAddPartitionsToTxn(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                              const std::string& username) {
    // KIP-482: flexible from v3. KIP-890 part 2 (v4) replaces the single inline
    // transaction with a batch of Transactions entries, each carrying its own
    // VerifyOnly flag, and adds a top-level ErrorCode to the response.
    const bool flexible = version >= 3;
    struct Transaction {
        std::string transactionalID;
        int64_t producerID = -1;
        int16_t producerEpoch = -1;
        bool verifyOnly = false;
        std::vector<std::pair<std::string, std::vector<int32_t>>> partitions;
    };
    auto readTopics = [&]() {
        std::vector<std::pair<std::string, std::vector<int32_t>>> topics;
        const int32_t topicCount =
            flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
        for (int32_t i = 0; i < topicCount; ++i) {
            std::string topic = flexible ? reader.readCompactString() : reader.readString();
            const int32_t partitionCount =
                flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
            std::vector<int32_t> partitions;
            for (int32_t j = 0; j < partitionCount; ++j) partitions.push_back(reader.readInt32());
            if (flexible) skipTags(reader, "add partitions topic");
            topics.emplace_back(std::move(topic), std::move(partitions));
        }
        return topics;
    };
    std::vector<Transaction> transactions;
    if (version >= 4) {
        const int32_t count = reader.readCompactArrayLength();
        for (int32_t i = 0; i < count; ++i) {
            Transaction transaction;
            transaction.transactionalID = reader.readCompactString();
            transaction.producerID = reader.readInt64();
            transaction.producerEpoch = reader.readInt16();
            transaction.verifyOnly = reader.readBoolean();
            transaction.partitions = readTopics();
            skipTags(reader, "add partitions transaction");
            transactions.push_back(std::move(transaction));
        }
        skipTags(reader, "add partitions request");
    } else {
        Transaction transaction;
        transaction.transactionalID = flexible ? reader.readCompactString() : reader.readString();
        transaction.producerID = reader.readInt64();
        transaction.producerEpoch = reader.readInt16();
        transaction.partitions = readTopics();
        if (flexible) skipTags(reader, "add partitions request");
        transactions.push_back(std::move(transaction));
    }

    // A v4+ request is broker-to-broker, so Kafka gates it on cluster ACTION
    // instead of the per-transactional-id and per-topic WRITE checks.
    int16_t topLevelError = Error::NONE;
    if (version >= 4 &&
        broker.aclClusterForbidden(username, MQTT::Auth::KafkaOperation::CLUSTER_ACTION)) {
        topLevelError = Error::CLUSTER_AUTHORIZATION_FAILED;
        transactions.clear();
    }

    struct TransactionResult {
        std::string transactionalID;
        std::vector<std::pair<std::string, std::vector<int32_t>>> partitions;
        std::map<std::pair<std::string, int32_t>, int16_t> errors;
    };
    std::vector<TransactionResult> results;
    for (const Transaction& transaction : transactions) {
        TransactionResult result;
        result.transactionalID = transaction.transactionalID;
        result.partitions = transaction.partitions;
        try {
            result.errors =
                transaction.verifyOnly
                    ? broker.verifyPartitionsInTxn(transaction.transactionalID,
                                                   transaction.producerID,
                                                   transaction.producerEpoch,
                                                   transaction.partitions, username, version >= 4)
                    : broker.addPartitionsToTxn(transaction.transactionalID,
                                                transaction.producerID,
                                                transaction.producerEpoch,
                                                transaction.partitions, username, version >= 4);
        } catch (const BrokerError& error) {
            int16_t code = error.code;
            // KIP-360 error-code compatibility: v2+ knows PRODUCER_FENCED.
            if (version < 2 && code == Error::PRODUCER_FENCED) {
                code = Error::INVALID_PRODUCER_EPOCH;
            }
            for (const auto& topic : transaction.partitions) {
                for (int32_t partition : topic.second) result.errors[{topic.first, partition}] = code;
            }
        }
        results.push_back(std::move(result));
    }

    auto writeTopicResults = [&](const std::pair<std::string, std::vector<int32_t>>* topics,
                                 size_t topicCount,
                                 const std::map<std::pair<std::string, int32_t>, int16_t>& errors) {
        if (flexible) writer.writeCompactArrayLength(static_cast<int32_t>(topicCount));
        else writer.writeArrayLength(static_cast<int32_t>(topicCount));
        for (size_t i = 0; i < topicCount; ++i) {
            const auto& topic = topics[i];
            if (flexible) writer.writeCompactString(topic.first);
            else writer.writeString(topic.first);
            if (flexible) writer.writeCompactArrayLength(static_cast<int32_t>(topic.second.size()));
            else writer.writeArrayLength(static_cast<int32_t>(topic.second.size()));
            for (int32_t partition : topic.second) {
                writer.writeInt32(partition);
                auto found = errors.find({topic.first, partition});
                writer.writeInt16(found == errors.end() ? Error::UNKNOWN_SERVER_ERROR : found->second);
                if (flexible) writer.writeUnsignedVarint(0);    // partition tags
            }
            if (flexible) writer.writeUnsignedVarint(0);        // topic tags
        }
    };

    writer.writeInt32(0);   // throttle
    if (version >= 4) {
        writer.writeInt16(topLevelError);
        writer.writeCompactArrayLength(static_cast<int32_t>(results.size()));
        for (const TransactionResult& result : results) {
            writer.writeCompactString(result.transactionalID);
            writeTopicResults(result.partitions.data(), result.partitions.size(), result.errors);
            writer.writeUnsignedVarint(0);                      // transaction tags
        }
        writer.writeUnsignedVarint(0);                          // response tags
    } else {
        const TransactionResult& result = results.front();
        writeTopicResults(result.partitions.data(), result.partitions.size(), result.errors);
        if (flexible) writer.writeUnsignedVarint(0);             // response tags
    }
}

void handleAddOffsetsToTxn(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                           const std::string& username) {
    // KIP-482: flexible from v3; v4 only adds the TRANSACTION_ABORTABLE code.
    const bool flexible = version >= 3;
    const std::string transactionalID = flexible ? reader.readCompactString() : reader.readString();
    const int64_t producerID = reader.readInt64();
    const int16_t producerEpoch = reader.readInt16();
    const std::string group = flexible ? reader.readCompactString() : reader.readString();
    if (flexible) skipTags(reader, "add offsets to txn request");
    writer.writeInt32(0);
    try {
        broker.addOffsetsToTxn(transactionalID, producerID, producerEpoch, group, username);
        writer.writeInt16(Error::NONE);
    } catch (const BrokerError& error) {
        int16_t code = error.code;
        if (version < 2 && code == Error::PRODUCER_FENCED) code = Error::INVALID_PRODUCER_EPOCH;
        writer.writeInt16(code);
    }
    if (flexible) writer.writeUnsignedVarint(0);
}

void handleTxnOffsetCommit(Writer& writer, Broker& broker, Reader& reader,
                           int16_t version, const std::string& username) {
    // KIP-482: flexible from v3, the same version that adds the consumer group
    // identity (generation id, member id, static group instance id).
    const bool flexible = version >= 3;
    const std::string transactionalID = flexible ? reader.readCompactString() : reader.readString();
    const std::string group = flexible ? reader.readCompactString() : reader.readString();
    const int64_t producerID = reader.readInt64();
    const int16_t producerEpoch = reader.readInt16();
    int32_t generation = -1;
    std::string memberID;
    std::string groupInstanceID;
    if (version >= 3) {
        generation = reader.readInt32();
        memberID = flexible ? reader.readCompactString() : reader.readString();
        groupInstanceID = flexible ? reader.readCompactNullableString() : reader.readNullableString();
    }
    struct TopicResult {
        std::string topic;
        std::vector<std::pair<int32_t, int16_t>> partitions;
    };
    std::vector<TopicResult> results;
    const int32_t topicCount = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    for (int32_t i = 0; i < topicCount; ++i) {
        TopicResult topic;
        topic.topic = flexible ? reader.readCompactString() : reader.readString();
        const int32_t partitionCount =
            flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
        for (int32_t j = 0; j < partitionCount; ++j) {
            const int32_t partition = reader.readInt32();
            const int64_t offset = reader.readInt64();
            // KIP-320 (v2+): the leader epoch the offset was committed against.
            const int32_t leaderEpoch = version >= 2 ? reader.readInt32() : -1;
            if (flexible) (void)reader.readCompactNullableString();
            else (void)reader.readNullableString();
            if (flexible) skipTags(reader, "txn offset commit partition");
            // A single-node broker always reports epoch 0, so any other epoch
            // is stale.
            if (leaderEpoch != -1 && leaderEpoch != 0) {
                topic.partitions.push_back({partition, Error::FENCED_LEADER_EPOCH});
                continue;
            }
            try {
                broker.txnOffsetCommit(transactionalID, producerID, producerEpoch, generation,
                                       memberID, groupInstanceID, group, topic.topic, partition,
                                       offset, username);
                topic.partitions.push_back({partition, Error::NONE});
            } catch (const BrokerError& error) {
                topic.partitions.push_back({partition, error.code});
            }
        }
        if (flexible) skipTags(reader, "txn offset commit topic");
        results.push_back(std::move(topic));
    }
    if (flexible) skipTags(reader, "txn offset commit request");

    writer.writeInt32(0);
    if (flexible) writer.writeCompactArrayLength(static_cast<int32_t>(results.size()));
    else writer.writeArrayLength(static_cast<int32_t>(results.size()));
    for (const TopicResult& topic : results) {
        if (flexible) writer.writeCompactString(topic.topic);
        else writer.writeString(topic.topic);
        if (flexible) writer.writeCompactArrayLength(static_cast<int32_t>(topic.partitions.size()));
        else writer.writeArrayLength(static_cast<int32_t>(topic.partitions.size()));
        for (const auto& partition : topic.partitions) {
            writer.writeInt32(partition.first);
            writer.writeInt16(partition.second);
            if (flexible) writer.writeUnsignedVarint(0);        // partition tags
        }
        if (flexible) writer.writeUnsignedVarint(0);            // topic tags
    }
    if (flexible) writer.writeUnsignedVarint(0);                // response tags
}

void handleEndTxn(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                  const std::string& username) {
    // KIP-482: flexible from v3; v4 only adds the TRANSACTION_ABORTABLE code.
    const bool flexible = version >= 3;
    const std::string transactionalID = flexible ? reader.readCompactString() : reader.readString();
    const int64_t producerID = reader.readInt64();
    const int16_t producerEpoch = reader.readInt16();
    const bool commit = reader.readBoolean();
    if (flexible) skipTags(reader, "end txn request");
    writer.writeInt32(0);
    try {
        broker.endTxn(transactionalID, producerID, producerEpoch, commit, username);
        writer.writeInt16(Error::NONE);
    } catch (const BrokerError& error) {
        int16_t code = error.code;
        if (version < 2 && code == Error::PRODUCER_FENCED) code = Error::INVALID_PRODUCER_EPOCH;
        writer.writeInt16(code);
    }
    if (flexible) writer.writeUnsignedVarint(0);
}

void handleWriteTxnMarkers(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                           const std::string& username) {
    // KIP-482: flexible from v1.
    const bool flexible = version >= 1;
    struct Marker {
        int64_t producerID;
        int16_t producerEpoch;
        int32_t coordinatorEpoch;
        bool commit;
        std::vector<std::pair<std::string, std::vector<int32_t>>> partitions;
        std::map<std::pair<std::string, int32_t>, int16_t> errors;
    };
    std::vector<Marker> markers;
    const int32_t markerCount = flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
    for (int32_t i = 0; i < markerCount; ++i) {
        Marker marker;
        marker.producerID = reader.readInt64();
        marker.producerEpoch = reader.readInt16();
        marker.commit = reader.readBoolean();
        const int32_t topicCount =
            flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
        for (int32_t j = 0; j < topicCount; ++j) {
            std::string topic = flexible ? reader.readCompactString() : reader.readString();
            const int32_t partitionCount =
                flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
            std::vector<int32_t> partitions;
            for (int32_t k = 0; k < partitionCount; ++k) partitions.push_back(reader.readInt32());
            if (flexible) skipTags(reader, "txn marker topic");
            marker.partitions.emplace_back(std::move(topic), std::move(partitions));
        }
        try {
            marker.coordinatorEpoch = reader.readInt32();
            marker.errors = broker.writeTxnMarkers(marker.producerID, marker.producerEpoch,
                                                   marker.coordinatorEpoch, marker.commit, marker.partitions,
                                                   username);
        } catch (const BrokerError& error) {
            for (const auto& topic : marker.partitions) {
                for (int32_t partition : topic.second) marker.errors[{topic.first, partition}] = error.code;
            }
        }
        if (flexible) skipTags(reader, "txn marker");
        markers.push_back(std::move(marker));
    }
    if (flexible) skipTags(reader, "write txn markers request");

    if (flexible) writer.writeCompactArrayLength(static_cast<int32_t>(markers.size()));
    else writer.writeArrayLength(static_cast<int32_t>(markers.size()));
    for (const Marker& marker : markers) {
        writer.writeInt64(marker.producerID);
        if (flexible) writer.writeCompactArrayLength(static_cast<int32_t>(marker.partitions.size()));
        else writer.writeArrayLength(static_cast<int32_t>(marker.partitions.size()));
        for (const auto& topic : marker.partitions) {
            if (flexible) writer.writeCompactString(topic.first);
            else writer.writeString(topic.first);
            if (flexible) writer.writeCompactArrayLength(static_cast<int32_t>(topic.second.size()));
            else writer.writeArrayLength(static_cast<int32_t>(topic.second.size()));
            for (int32_t partition : topic.second) {
                writer.writeInt32(partition);
                writer.writeInt16(marker.errors.at({topic.first, partition}));
                if (flexible) writer.writeUnsignedVarint(0);    // partition tags
            }
            if (flexible) writer.writeUnsignedVarint(0);        // topic tags
        }
        if (flexible) writer.writeUnsignedVarint(0);            // marker tags
    }
    if (flexible) writer.writeUnsignedVarint(0);                // response tags
}

//! KIP-784 (DescribeLogDirs v4) reports the size of the volume behind each log
//! directory. Apache asks the filesystem, which is statvfs(3) here; a failure
//! means "unknown" and is encoded as the schema default (-1).
std::pair<int64_t, int64_t> volumeSpace(const std::string& path) {
    struct statvfs stats {};
    if (::statvfs(path.c_str(), &stats) != 0) return {-1, -1};
    return {static_cast<int64_t>(stats.f_blocks) * static_cast<int64_t>(stats.f_frsize),
            static_cast<int64_t>(stats.f_bavail) * static_cast<int64_t>(stats.f_frsize)};
}

void handleDescribeLogDirs(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                           const std::string& username) {
    // KIP-482: DescribeLogDirs became flexible in v2. v3 adds a top-level error
    // code for cluster-level failures; v4 (KIP-784) adds the volume sizes.
    const bool flexible = version >= 2;
    // A null topic array means "every topic"; an explicit topic with an empty
    // partition list means every partition of that topic.
    const int32_t topicCount = flexible ? reader.readCompactNullableArrayLength()
                                        : reader.readNullableArrayLength();
    const bool allTopics = topicCount < 0;
    std::map<std::string, std::vector<int32_t>> requested;
    for (int32_t index = 0; index < topicCount; ++index) {
        const std::string topic = flexible ? reader.readCompactString() : reader.readString();
        const int32_t partitionCount =
            flexible ? reader.readCompactArrayLength() : reader.readArrayLength();
        std::vector<int32_t>& partitions = requested[topic];
        for (int32_t partitionIndex = 0; partitionIndex < partitionCount; ++partitionIndex) {
            partitions.push_back(reader.readInt32());
        }
        if (flexible) skipTags(reader, "describe log dirs topic");
    }
    if (flexible) skipTags(reader, "describe log dirs request");
    // DESCRIBE on the cluster gates the whole response: Apache answers an empty
    // result list, and from v3 it can also say why.
    const bool denied =
        broker.aclClusterForbidden(username, MQTT::Auth::KafkaOperation::CLUSTER_DESCRIBE);
    std::map<std::string, std::vector<const LogDirPartitionInfo*>> byTopic;
    if (!denied) {
        const std::vector<LogDirPartitionInfo> info =
            broker.logDirInfo(requested, allTopics, username);
        for (const LogDirPartitionInfo& entry : info) byTopic[entry.topic].push_back(&entry);
    }
    writer.writeInt32(0);       // throttle_time_ms (all versions)
    if (version >= 3) writer.writeInt16(denied ? Error::CLUSTER_AUTHORIZATION_FAILED : Error::NONE);
    const int32_t resultCount = denied ? 0 : 1;  // every partition shares one log root
    if (flexible) writer.writeCompactArrayLength(resultCount);
    else writer.writeArrayLength(resultCount);
    if (resultCount == 1) {
        writer.writeInt16(Error::NONE);
        if (flexible) writer.writeCompactString(broker.logDirectory());
        else writer.writeString(broker.logDirectory());
        if (flexible) writer.writeCompactArrayLength(byTopic.size());
        else writer.writeArrayLength(byTopic.size());
        for (const auto& topic : byTopic) {
            if (flexible) writer.writeCompactString(topic.first);
            else writer.writeString(topic.first);
            if (flexible) writer.writeCompactArrayLength(topic.second.size());
            else writer.writeArrayLength(topic.second.size());
            for (const LogDirPartitionInfo* entry : topic.second) {
                writer.writeInt32(entry->partition);
                writer.writeInt64(entry->size);
                writer.writeInt64(entry->offsetLag);
                writer.writeBoolean(false); // is_future_key
                if (flexible) writer.writeUnsignedVarint(0);   // partition tags
            }
            if (flexible) writer.writeUnsignedVarint(0);       // topic tags
        }
        if (version >= 4) {
            const std::pair<int64_t, int64_t> space = volumeSpace(broker.logDirectory());
            writer.writeInt64(space.first);
            writer.writeInt64(space.second);
        }
        if (flexible) writer.writeUnsignedVarint(0);           // result tags
    }
    if (flexible) writer.writeUnsignedVarint(0);               // response tags
}

//! DescribeCluster (API 60, flexible from v0). Answers with this broker as the
//! only node and as the controller, which is what AdminClient's
//! cluster discovery and controller routing need.
void handleDescribeCluster(Writer& writer, Broker& broker, Reader& reader, int16_t version,
                           const std::string& username) {
    // v0 carries a single flag: include_cluster_authorized_operations; v1 adds
    // the endpoint type the caller asked about.
    const bool includeOperations = reader.readBoolean();
    if (version >= 1) (void)reader.readInt8();
    skipTags(reader, "describe cluster request");
    writer.writeInt32(0);                          // throttle_time_ms
    writer.writeInt16(Error::NONE);                // error_code
    writer.writeCompactNullableString(nullptr);    // error_message
    // 1 = EndpointType.BROKER: this broker answers as itself.
    if (version >= 1) writer.writeInt8(1);
    writer.writeCompactString(broker.clusterID());
    writer.writeInt32(broker.brokerID());          // controller_id: this broker
    writer.writeCompactArrayLength(1);
    writer.writeInt32(broker.brokerID());
    writer.writeCompactString(broker.advertisedHost());
    writer.writeInt32(broker.advertisedPort());
    writer.writeCompactNullableString(nullptr);    // rack: none
    writer.writeUnsignedVarint(0);                 // broker tagged fields
    // KIP-430: the cluster bitfield. A caller that asks for it but may not
    // DESCRIBE the cluster sees 0, and one that does not ask sees the schema
    // default (INT32_MIN = "operations unavailable"), exactly like KafkaApis'
    // computeDescribeClusterResponse.
    int32_t operations = std::numeric_limits<int32_t>::min();
    if (includeOperations) {
        operations = broker.aclClusterForbidden(username,
                                                MQTT::Auth::KafkaOperation::CLUSTER_DESCRIBE)
                         ? 0
                         : broker.aclAuthorizedOperations(username, MQTT::Auth::RESOURCE_CLUSTER,
                                                          "kafka-cluster");
    }
    writer.writeInt32(operations);
    writer.writeUnsignedVarint(0);                 // response tagged fields
}

//! ListPartitionReassignments (API 46, flexible from v0). This broker never
//! moves replicas, so the answer is always "nothing in flight"; the request is
//! still parsed in full so the stream stays aligned.
void handleListPartitionReassignments(Writer& writer, Broker& broker, Reader& reader) {
    (void)broker; // no reassignment bookkeeping exists
    (void)reader.readInt32(); // timeout_ms: nothing to wait for
    const int32_t topicCount = reader.readCompactNullableArrayLength();
    for (int32_t topicIndex = 0; topicIndex < topicCount; ++topicIndex) {
        (void)reader.readCompactString();
        const int32_t partitionCount = reader.readCompactArrayLength();
        for (int32_t partitionIndex = 0; partitionIndex < partitionCount; ++partitionIndex) {
            (void)reader.readInt32();
        }
        skipTags(reader, "list partition reassignments topic");
    }
    skipTags(reader, "list partition reassignments request");
    writer.writeInt32(0);                          // throttle_time_ms
    writer.writeInt16(Error::NONE);                // error_code
    writer.writeCompactNullableString(nullptr);    // error_message
    writer.writeCompactArrayLength(0);             // ongoing reassignments
    writer.writeUnsignedVarint(0);                 // response tagged fields
}

//! DescribeProducers (API 61, flexible from v0). Reports the producers that
//! recently wrote to the requested partitions, newest first, so tooling can
//! spot a producer whose transaction never completed.
void handleDescribeProducers(Writer& writer, Broker& broker, Reader& reader,
                             const std::string& username) {
    struct TopicRequest {
        std::string topic;
        std::vector<int32_t> partitions;
    };
    std::vector<TopicRequest> requests;
    const int32_t topicCount = reader.readCompactArrayLength();
    for (int32_t index = 0; index < topicCount; ++index) {
        TopicRequest request;
        request.topic = reader.readCompactString();
        const int32_t partitionCount = reader.readCompactArrayLength();
        for (int32_t partitionIndex = 0; partitionIndex < partitionCount; ++partitionIndex) {
            request.partitions.push_back(reader.readInt32());
        }
        skipTags(reader, "describe producers topic");
        requests.push_back(std::move(request));
    }
    skipTags(reader, "describe producers request");
    writer.writeInt32(0); // throttle_time_ms
    writer.writeCompactArrayLength(requests.size());
    for (const TopicRequest& request : requests) {
        // The response echoes the request shape, one partition entry per
        // requested partition, in order.
        const std::vector<PartitionProducers> partitions =
            broker.describeProducers(request.topic, request.partitions, username);
        writer.writeCompactString(request.topic);
        writer.writeCompactArrayLength(partitions.size());
        for (const PartitionProducers& partition : partitions) {
            writer.writeInt32(partition.partition);
            writer.writeInt16(partition.error);
            if (partition.errorMessage.empty()) {
                writer.writeCompactNullableString(nullptr);
            } else {
                writer.writeCompactNullableString(&partition.errorMessage);
            }
            writer.writeCompactArrayLength(partition.activeProducers.size());
            for (const PartitionProducerState& producer : partition.activeProducers) {
                writer.writeInt64(producer.producerID);
                // The schema widens producer_epoch to int32 for this API.
                writer.writeInt32(producer.producerEpoch);
                writer.writeInt32(producer.lastSequence);
                writer.writeInt64(producer.lastTimestamp);
                writer.writeInt32(producer.coordinatorEpoch);
                writer.writeInt64(producer.currentTxnStartOffset);
                writer.writeUnsignedVarint(0); // producer tagged fields
            }
            writer.writeUnsignedVarint(0); // partition tagged fields
        }
        writer.writeUnsignedVarint(0); // topic tagged fields
    }
    writer.writeUnsignedVarint(0); // response tagged fields
}

//! DescribeTransactions (API 65, flexible from v0). One result per requested
//! transactional id; an unknown id answers TRANSACTIONAL_ID_NOT_FOUND rather
//! than failing the whole request, exactly like Kafka's coordinator.
void handleDescribeTransactions(Writer& writer, Broker& broker, Reader& reader,
                                const std::string& username) {
    std::vector<TransactionDescription> descriptions;
    const int32_t count = reader.readCompactArrayLength();
    for (int32_t i = 0; i < count; ++i) {
        const std::string transactionalID = reader.readCompactString();
        descriptions.push_back(broker.describeTransaction(transactionalID, username));
    }
    skipTags(reader, "describe transactions request");
    writer.writeInt32(0); // throttle_time_ms
    writer.writeCompactArrayLength(descriptions.size());
    for (const TransactionDescription& description : descriptions) {
        writer.writeInt16(description.error);
        writer.writeCompactString(description.transactionalID);
        writer.writeCompactString(description.state);
        writer.writeInt32(description.transactionTimeoutMs);
        writer.writeInt64(description.transactionStartTimeMs);
        writer.writeInt64(description.producerID);
        writer.writeInt16(description.producerEpoch);
        writer.writeCompactArrayLength(description.topics.size());
        for (const auto& topic : description.topics) {
            writer.writeCompactString(topic.first);
            writer.writeCompactArrayLength(topic.second.size());
            for (int32_t partition : topic.second) writer.writeInt32(partition);
            writer.writeUnsignedVarint(0); // topic tagged fields
        }
        writer.writeUnsignedVarint(0); // state tagged fields
    }
    writer.writeUnsignedVarint(0); // response tagged fields
}

//! ListTransactions (API 66, flexible from v0). Reports the coordinator's
//! known transactional ids with their state; unsupported state filters come
//! back in unknown_state_filters and make the call INVALID_REQUEST, which is
//! what Apache Kafka does too.
void handleListTransactions(Writer& writer, Broker& broker, Reader& reader,
                            int16_t version, const std::string& username) {
    std::vector<std::string> stateFilters;
    const int32_t stateCount = reader.readCompactArrayLength();
    for (int32_t i = 0; i < stateCount; ++i) stateFilters.push_back(reader.readCompactString());
    std::vector<int64_t> producerIDFilters;
    const int32_t producerCount = reader.readCompactArrayLength();
    for (int32_t i = 0; i < producerCount; ++i) producerIDFilters.push_back(reader.readInt64());
    // KIP-994 (v1): keep only transactions that have been running for at least
    // this many milliseconds; -1 disables the filter.
    const int64_t durationFilterMs = version >= 1 ? reader.readInt64() : -1;
    skipTags(reader, "list transactions request");
    std::vector<std::string> unknownStateFilters;
    const std::vector<TransactionSummary> summaries =
        broker.listTransactions(stateFilters, producerIDFilters, durationFilterMs,
                                unknownStateFilters, username);
    writer.writeInt32(0); // throttle_time_ms
    writer.writeInt16(unknownStateFilters.empty() ? Error::NONE : Error::INVALID_REQUEST);
    writer.writeCompactArrayLength(unknownStateFilters.size());
    for (const std::string& filter : unknownStateFilters) writer.writeCompactString(filter);
    writer.writeCompactArrayLength(summaries.size());
    for (const TransactionSummary& summary : summaries) {
        writer.writeCompactString(summary.transactionalID);
        writer.writeInt64(summary.producerID);
        writer.writeCompactString(summary.state);
        writer.writeUnsignedVarint(0); // state tagged fields
    }
    writer.writeUnsignedVarint(0); // response tagged fields
}

//! The mechanisms this listener can authenticate with. Kafka answers a
//! SaslHandshake with the enabled list on both the success and failure path.
//! SCRAM needs a stored password to derive a credential from, so it is only
//! offered when a user database exists - unlike PLAIN, which treats a broker
//! without one as open.
std::vector<std::string> enabledSaslMechanisms(const MQTT::Auth* auth) {
    if (auth != nullptr && auth->authRequired()) {
        return {"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"};
    }
    return {"PLAIN"};
}

//! One SaslAuthenticate response body. v0 ends after AuthBytes, v1 appends
//! SessionLifetimeMs (KIP-368) and v2 makes every field compact and adds the
//! KIP-482 tagged fields. A failed exchange - and an intermediate SCRAM round -
//! carries no token and a session lifetime of 0; the final successful round
//! carries the lifetime the broker computed for this session.
void writeSaslAuthenticate(Writer& writer, int16_t version, int16_t error,
                           const std::string* message, const std::vector<uint8_t>* token,
                           int64_t sessionLifetimeMs = 0) {
    writer.writeInt16(error);
    if (version >= 2) {
        writer.writeCompactNullableString(message);
        writer.writeCompactNullableBytes(token);
    } else {
        writer.writeNullableString(message);
        writer.writeNullableBytes(token);
    }
    if (version >= 1) writer.writeInt64(sessionLifetimeMs);
    if (version >= 2) writer.writeUnsignedVarint(0);
}

//! KIP-368: on a successful authentication, fix the session lifetime the broker
//! advertises and the deadline after which the client must have re-authenticated.
//! Apache Kafka caps this by any delegation-token credential expiry; this broker
//! has no tokens, so the lifetime is exactly connections.max.reauth.ms.
int64_t beginSession(Session& session) {
    if (session.reauthMs <= 0) {
        session.sessionLifetimeMs = 0;
        return 0;
    }
    session.sessionLifetimeMs = session.reauthMs;
    session.sessionExpiry = std::chrono::steady_clock::now() +
                            std::chrono::milliseconds(session.reauthMs);
    return session.sessionLifetimeMs;
}

//! Kafka's principal-change guard for re-authentication. The message mirrors
//! SaslServerAuthenticator.ReauthInfo.ensurePrincipalUnchanged.
std::string principalChangeMessage(const std::string& previous, const std::string& current) {
    return "Cannot change principals during re-authentication from User." + previous + ": User." +
           current;
}

//! Split a SASL/PLAIN initial response the way PlainSaslServer.extractTokens
//! does: up to three NUL-separated tokens (authzid, authcid, passwd). A
//! trailing NUL yields a fourth empty token instead of being ignored, so
//! "user\0pass\0" fails exactly as it does in Apache Kafka.
std::vector<std::string> splitPlainTokens(const std::vector<uint8_t>& token) {
    std::vector<std::string> tokens;
    const char* base = token.empty() ? "" : reinterpret_cast<const char*>(token.data());
    size_t start = 0;
    for (int i = 0; i < 4; ++i) {
        size_t end = start;
        while (end < token.size() && token[end] != 0) ++end;
        tokens.emplace_back(base + start, end - start);
        if (end == token.size()) break;
        start = end + 1;
    }
    return tokens;
}

void handleSASLHandshake(Writer& writer, Reader& reader, Session& session, MQTT::Auth* auth) {
    const std::string mechanism = reader.readString();
    const std::vector<std::string> enabled = enabledSaslMechanisms(auth);
    // KIP-368: a SaslHandshake on an already-authenticated session starts a
    // re-authentication. It must reuse the original mechanism; a different one
    // is Kafka's REAUTH_BAD_MECHANISM: the handshake still answers successfully
    // (the mechanism is enabled) but the connection is then torn down.
    const bool reauth = session.authenticated && session.sessionLifetimeMs > 0;
    if (reauth && mechanism != session.saslMechanism) {
        MQTT::logDebug("Kafka re-authentication requested with mechanism %s, different from %s",
                       mechanism.c_str(), session.saslMechanism.c_str());
        writer.writeInt16(Error::NONE);
        writer.writeStringArray(enabled);
        session.saslHandshakeComplete = false;
        session.authenticationFailed = true;
        return;
    }
    // SaslHandshake declares flexibleVersions "none", so v0 and v1 share one
    // schema and never carry tagged fields.
    if (std::find(enabled.begin(), enabled.end(), mechanism) != enabled.end()) {
        session.saslHandshakeComplete = true;
        session.saslMechanism = mechanism;
        session.scram.reset();
        if (reauth) {
            // Snapshot the principal now: the completion path compares against it
            // and rejects a different user (Kafka's ensurePrincipalUnchanged).
            session.reauthenticating = true;
            session.reauthPreviousUser = session.user;
            MQTT::logDebug("Kafka re-authentication started for user %s",
                           session.user.c_str());
        }
        writer.writeInt16(Error::NONE);
    } else {
        // Kafka answers with the enabled mechanisms and then closes the
        // connection: the client has no way to recover on this connection.
        session.saslHandshakeComplete = false;
        session.saslMechanism.clear();
        session.scram.reset();
        session.authenticationFailed = true;
        writer.writeInt16(Error::UNSUPPORTED_SASL_MECHANISM);
    }
    writer.writeStringArray(enabled);
}

//! One SASL/SCRAM round trip (RFC 5802). The exchange needs two of them, so the
//! server object lives on the session; a failure ends the connection like any
//! other authentication failure.
void handleScramStep(Writer& writer, Session& session, MQTT::Auth& auth,
                     const std::vector<uint8_t>& token, int16_t version) {
    if (!session.scram) {
        session.scram = std::make_unique<ScramServer>(
            session.saslMechanism, [&auth](const std::string& username, bool sha512,
                                           ScramCredential* credential) {
                return auth.scramIngredients(username, sha512, &credential->salt,
                                             &credential->iterations,
                                             &credential->saltedPassword);
            });
    }
    std::string reply;
    try {
        reply = session.scram->step(std::string(token.begin(), token.end()));
    } catch (const ScramClientError& error) {
        // Kafka forwards SaslAuthenticationException text (an authzid mismatch).
        const std::string message = error.what();
        session.authenticationFailed = true;
        writeSaslAuthenticate(writer, version, Error::SASL_AUTHENTICATION_FAILED, &message,
                              nullptr);
        return;
    } catch (const ScramError&) {
        // Everything else is a SaslException, whose detail SaslServerAuthenticator
        // replaces with one generic sentence so a probe learns nothing.
        const std::string message =
            "Authentication failed during authentication due to invalid credentials with SASL "
            "mechanism " + session.saslMechanism;
        session.authenticationFailed = true;
        writeSaslAuthenticate(writer, version, Error::SASL_AUTHENTICATION_FAILED, &message,
                              nullptr);
        return;
    }
    if (session.scram->complete()) {
        const std::string username = session.scram->username();
        if (session.reauthenticating && username != session.reauthPreviousUser) {
            // Kafka verifies the principal after the final token and, on a
            // change, answers SASL_AUTHENTICATION_FAILED with the original text
            // (rather than the generic "invalid credentials"), then closes.
            const std::string message =
                principalChangeMessage(session.reauthPreviousUser, username);
            session.reauthenticating = false;
            session.authenticationFailed = true;
            writeSaslAuthenticate(writer, version, Error::SASL_AUTHENTICATION_FAILED, &message,
                                  nullptr);
            return;
        }
        session.authenticated = true;
        session.user = username;
        if (session.reauthenticating) {
            MQTT::logDebug("Kafka re-authentication succeeded for user %s", username.c_str());
        }
        session.reauthenticating = false;
    }
    const std::vector<uint8_t> replyBytes(reply.begin(), reply.end());
    writeSaslAuthenticate(writer, version, Error::NONE, nullptr, &replyBytes,
                          session.scram->complete() ? beginSession(session) : 0);
}

void handleSASLAuthenticate(Writer& writer, Reader& reader, MQTT::Auth* auth, Session& session,
                            int16_t version) {
    // The request schema is read first, in every state, so a rejected token
    // never leaves unread body bytes behind.
    const std::vector<uint8_t> token =
        version >= 2 ? reader.readCompactNullableBytes() : reader.readNullableBytes();
    if (version >= 2) skipTags(reader, "sasl authenticate request");
    if (!session.saslHandshakeComplete) {
        // SaslServerAuthenticator only accepts SASL_AUTHENTICATE once a
        // SaslHandshake named a mechanism; anything else is ILLEGAL_SASL_STATE
        // and ends the connection after the error frame.
        const std::string message = "Unexpected SASL_AUTHENTICATE before SASL_HANDSHAKE";
        session.authenticationFailed = true;
        writeSaslAuthenticate(writer, version, Error::ILLEGAL_SASL_STATE, &message, nullptr);
        return;
    }
    if (session.saslMechanism != "PLAIN") {
        if (auth != nullptr) {
            handleScramStep(writer, session, *auth, token, version);
            return;
        }
        // Unreachable in practice: SCRAM is only advertised with a user database.
        const std::string message = "Authentication failed: Invalid user credentials";
        session.authenticationFailed = true;
        writeSaslAuthenticate(writer, version, Error::SASL_AUTHENTICATION_FAILED, &message,
                              nullptr);
        return;
    }

    std::string failure;
    std::string identity;
    const std::vector<std::string> tokens = splitPlainTokens(token);
    if (tokens.size() != 3) {
        failure = "Invalid SASL/PLAIN response: expected 3 tokens, got " +
                  std::to_string(tokens.size());
    } else if (tokens[1].empty()) {
        failure = "Authentication failed: username not specified";
    } else if (tokens[2].empty()) {
        failure = "Authentication failed: password not specified";
    } else {
        identity = tokens[1];
        // A null Auth means SASL is not configured for this listener; like the
        // rest of the broker that is an open door, so every credential passes.
        if (auth != nullptr && !auth->authenticate(identity, tokens[2])) {
            // Same text for an unknown user and a wrong password, so the
            // message cannot be used to enumerate accounts.
            failure = "Authentication failed: Invalid username or password";
        } else if (!tokens[0].empty() && tokens[0] != identity) {
            failure = "Authentication failed: Client requested an authorization id that is "
                      "different from username";
        }
    }
    if (!failure.empty()) {
        session.authenticationFailed = true;
        session.reauthenticating = false;
        writeSaslAuthenticate(writer, version, Error::SASL_AUTHENTICATION_FAILED, &failure,
                              nullptr);
        return;
    }
    if (session.reauthenticating && identity != session.reauthPreviousUser) {
        const std::string message = principalChangeMessage(session.reauthPreviousUser, identity);
        session.reauthenticating = false;
        session.authenticationFailed = true;
        writeSaslAuthenticate(writer, version, Error::SASL_AUTHENTICATION_FAILED, &message,
                              nullptr);
        return;
    }
    session.authenticated = true;
    session.user = identity;
    if (session.reauthenticating) {
        MQTT::logDebug("Kafka re-authentication succeeded for user %s", identity.c_str());
    }
    session.reauthenticating = false;
    // PLAIN completes in one round trip and answers with an empty token.
    const std::vector<uint8_t> empty;
    writeSaslAuthenticate(writer, version, Error::NONE, nullptr, &empty, beginSession(session));
}

void writeUnsupported(Writer& writer, const RequestHeader& header) {
    // A version outside the supported range must be reported with the
    // UNSUPPORTED_VERSION (35) error code inside a body that matches the
    // *requested* version's response schema. Returning a well-formed but
    // successful-looking empty response (e.g. a Metadata response with zero
    // brokers) sends the client down a misleading path; writing a bare error
    // code without the surrounding per-partition/topic entries misaligns the
    // schema and corrupts the stream for every request that follows.
    switch (header.apiKey) {
    case METADATA:
        writer.writeArrayLength(0);
        if (header.apiVersion >= 1) writer.writeInt32(-1);
        writer.writeArrayLength(0);
        break;
    case FETCH:
        // FetchResponse: throttle, optional top-level error/session, then the
        // responses array; v12+ adds trailing tags.
        if (header.apiVersion >= 1) writer.writeInt32(0);
        if (header.apiVersion >= 7) {
            writer.writeInt16(Error::NONE);
            writer.writeInt32(0);
        }
        if (header.apiVersion >= 12) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case PRODUCE:
        // ProduceResponse writes the responses array first, then throttle.
        if (header.apiVersion >= 9) {
            writer.writeCompactArrayLength(0);
            if (header.apiVersion >= 1) writer.writeInt32(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
            if (header.apiVersion >= 1) writer.writeInt32(0);
        }
        break;
    case LIST_OFFSETS:
        if (header.apiVersion >= 2) writer.writeInt32(0);
        if (header.apiVersion >= 6) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case OFFSET_COMMIT:
        // OffsetCommitResponse: throttle (v3+), then the topics array; v8+ is
        // flexible and ends with tagged fields.
        if (header.apiVersion >= 3) writer.writeInt32(0);
        if (header.apiVersion >= 8) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case OFFSET_FETCH:
        if (header.apiVersion >= 3) writer.writeInt32(0);
        if (header.apiVersion >= 8) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else if (header.apiVersion >= 6) {
            writer.writeCompactArrayLength(0);
            // v2-v7 also carry a top-level error code after the topics array.
            writer.writeInt16(Error::NONE);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
            if (header.apiVersion >= 2) writer.writeInt16(Error::NONE);
        }
        break;
    case HEARTBEAT:
        // HeartbeatResponse: throttle (v1+), then the error code.
        if (header.apiVersion >= 1) writer.writeInt32(0);
        writer.writeInt16(Error::UNSUPPORTED_VERSION);
        if (header.apiVersion >= 4) writer.writeUnsignedVarint(0);
        break;
    case JOIN_GROUP:
        // JoinGroupResponse: throttle (v2+), error, generation, the v7 protocol
        // echo, leader, the v9 skip-assignment flag, member id, members.
        if (header.apiVersion >= 2) writer.writeInt32(0);
        writer.writeInt16(Error::UNSUPPORTED_VERSION);
        writer.writeInt32(-1);
        if (header.apiVersion >= 7) {
            writer.writeCompactNullableString(nullptr);
            writer.writeCompactNullableString(nullptr);
        } else if (header.apiVersion >= 6) {
            writer.writeCompactString(std::string());
        } else {
            writer.writeString(std::string());
        }
        if (header.apiVersion >= 6) writer.writeCompactString(std::string());
        else writer.writeString(std::string());
        if (header.apiVersion >= 9) writer.writeBoolean(false);
        if (header.apiVersion >= 6) writer.writeCompactString(std::string());
        else writer.writeString(std::string());
        if (header.apiVersion >= 6) writer.writeCompactArrayLength(0);
        else writer.writeArrayLength(0);
        if (header.apiVersion >= 6) writer.writeUnsignedVarint(0);
        break;
    case SYNC_GROUP:
        // SyncGroupResponse: throttle (v1+), error, the v5 protocol echo (null
        // on an error), then the assignment bytes.
        if (header.apiVersion >= 1) writer.writeInt32(0);
        writer.writeInt16(Error::UNSUPPORTED_VERSION);
        if (header.apiVersion >= 5) {
            writer.writeCompactNullableString(nullptr);
            writer.writeCompactNullableString(nullptr);
        }
        {
            // getErrorResponse leaves Assignment at its default: present but
            // zero length, not null.
            const std::vector<uint8_t> empty;
            if (header.apiVersion >= 4) writer.writeCompactNullableBytes(&empty);
            else writer.writeBytes(empty);
        }
        if (header.apiVersion >= 4) writer.writeUnsignedVarint(0);
        break;
    case LEAVE_GROUP:
        // LeaveGroupResponse: throttle (v1+), error, then the per-member
        // results (v3+).
        if (header.apiVersion >= 1) writer.writeInt32(0);
        writer.writeInt16(Error::UNSUPPORTED_VERSION);
        if (header.apiVersion >= 3) {
            if (header.apiVersion >= 4) writer.writeCompactArrayLength(0);
            else writer.writeArrayLength(0);
        }
        if (header.apiVersion >= 4) writer.writeUnsignedVarint(0);
        break;
    case DELETE_RECORDS:
        // DeleteRecordsResponse: throttle, then the per-topic results; v2 adds
        // a tag section to every struct.
        writer.writeInt32(0);
        if (header.apiVersion >= 2) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case DESCRIBE_LOG_DIRS:
        // DescribeLogDirsResponse: throttle, optional top-level error (v3+),
        // then the per-directory results; v2+ adds trailing tags per struct.
        writer.writeInt32(0);
        if (header.apiVersion >= 3) writer.writeInt16(Error::UNSUPPORTED_VERSION);
        if (header.apiVersion >= 2) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case FIND_COORDINATOR:
        // FindCoordinatorResponse: throttle (v1+), then either the single
        // coordinator (v0-v3) or the per-key array (v4+).
        if (header.apiVersion >= 1) writer.writeInt32(0);
        if (header.apiVersion >= 4) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeInt16(Error::UNSUPPORTED_VERSION);
            if (header.apiVersion >= 1) writer.writeNullableString(nullptr);
            writer.writeInt32(-1);
            if (header.apiVersion >= 3) writer.writeCompactString("");
            else writer.writeString("");
            writer.writeInt32(-1);
            if (header.apiVersion >= 3) writer.writeUnsignedVarint(0);
        }
        break;
    case CREATE_TOPICS:
        if (header.apiVersion >= 2) writer.writeInt32(0);
        if (header.apiVersion >= 5) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case DELETE_TOPICS:
        if (header.apiVersion >= 1) writer.writeInt32(0);
        if (header.apiVersion >= 4) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case CREATE_PARTITIONS:
        writer.writeInt32(0);
        if (header.apiVersion >= 2) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case DESCRIBE_CONFIGS:
        writer.writeInt32(0);
        if (header.apiVersion >= 4) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case ALTER_CONFIGS:
    case INCREMENTAL_ALTER_CONFIGS: {
        // 33 is flexible from v2, 44 from v1.
        const bool flexible = header.apiKey == ALTER_CONFIGS ? header.apiVersion >= 2
                                                             : header.apiVersion >= 1;
        writer.writeInt32(0);
        if (flexible) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    }
    case OFFSET_FOR_LEADER_EPOCH:
        // OffsetForLeaderEpochResponse: throttle (v2+), then the topics array.
        if (header.apiVersion >= 2) writer.writeInt32(0);
        if (header.apiVersion >= 4) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case DESCRIBE_GROUPS:
        // DescribeGroupsResponse: throttle (v1+), then the groups array.
        if (header.apiVersion >= 1) writer.writeInt32(0);
        if (header.apiVersion >= 5) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case LIST_GROUPS:
        // ListGroupsResponse: throttle (v1+), the top-level error, then groups.
        if (header.apiVersion >= 1) writer.writeInt32(0);
        writer.writeInt16(Error::UNSUPPORTED_VERSION);
        if (header.apiVersion >= 3) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case DELETE_GROUPS:
        // DeleteGroupsResponse: throttle, then the per-group results array.
        writer.writeInt32(0);
        if (header.apiVersion >= 2) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case ELECT_LEADERS:
        // ElectLeadersResponse: throttle, optional top-level error (v1+), then
        // the per-topic results.
        writer.writeInt32(0);
        if (header.apiVersion >= 1) writer.writeInt16(Error::UNSUPPORTED_VERSION);
        if (header.apiVersion >= 2) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case LIST_TRANSACTIONS:
        // ListTransactionsResponse: throttle, top-level error, unknown state
        // filters, transaction states; flexible from v0.
        writer.writeInt32(0);
        writer.writeInt16(Error::UNSUPPORTED_VERSION);
        writer.writeCompactArrayLength(0);   // unknown state filters
        writer.writeCompactArrayLength(0);   // transaction states
        writer.writeUnsignedVarint(0);
        break;
    case INIT_PRODUCER_ID:
        // InitProducerIdResponse: throttle, error, producer id/epoch; flexible
        // from v2 (v5 only adds the TRANSACTION_ABORTABLE error code).
        writer.writeInt32(0);
        writer.writeInt16(Error::UNSUPPORTED_VERSION);
        writer.writeInt64(-1);
        writer.writeInt16(-1);
        if (header.apiVersion >= 2) writer.writeUnsignedVarint(0);
        break;
    case DESCRIBE_ACLS:
        // DescribeAclsResponse: throttle, error, nullable message, resources.
        writer.writeInt32(0);
        writer.writeInt16(Error::UNSUPPORTED_VERSION);
        if (header.apiVersion >= 2) {
            writer.writeCompactNullableString(nullptr);
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeNullableString(nullptr);
            writer.writeArrayLength(0);
        }
        break;
    case CREATE_ACLS:
        // CreateAclsResponse: throttle, then the per-creation results.
        writer.writeInt32(0);
        if (header.apiVersion >= 2) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case DELETE_ACLS:
        // DeleteAclsResponse: throttle, then the per-filter results.
        writer.writeInt32(0);
        if (header.apiVersion >= 2) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case ADD_PARTITIONS_TO_TXN:
        // AddPartitionsToTxnResponse: throttle, then either the v4+ top-level
        // error plus ResultsByTransaction or the v3-and-below topic results.
        writer.writeInt32(0);
        if (header.apiVersion >= 4) {
            writer.writeInt16(Error::UNSUPPORTED_VERSION);
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else if (header.apiVersion >= 3) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case ADD_OFFSETS_TO_TXN:
    case END_TXN:
        // AddOffsetsToTxnResponse / EndTxnResponse: throttle + error code.
        writer.writeInt32(0);
        writer.writeInt16(Error::UNSUPPORTED_VERSION);
        if (header.apiVersion >= 3) writer.writeUnsignedVarint(0);
        break;
    case TXN_OFFSET_COMMIT:
        // TxnOffsetCommitResponse: throttle, then the topic results.
        writer.writeInt32(0);
        if (header.apiVersion >= 3) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case WRITE_TXN_MARKERS:
        // WriteTxnMarkersResponse: the per-marker results, flexible from v1.
        if (header.apiVersion >= 1) {
            writer.writeCompactArrayLength(0);
            writer.writeUnsignedVarint(0);
        } else {
            writer.writeArrayLength(0);
        }
        break;
    case ALTER_PARTITIONS:
        // AlterPartitionResponse: flexible from v0, so throttle + a top-level
        // error and an empty compact topic array.
        writer.writeInt32(0);
        writer.writeInt16(Error::UNSUPPORTED_VERSION);
        writer.writeCompactArrayLength(0);
        writer.writeUnsignedVarint(0);
        break;
    case SASL_HANDSHAKE:
        // SaslHandshakeResponse: error code plus the enabled mechanisms, which
        // Kafka leaves empty for an unsupported version. Non-flexible at every
        // version.
        writer.writeInt16(Error::UNSUPPORTED_VERSION);
        writer.writeArrayLength(0);
        break;
    case SASL_AUTHENTICATE:
        // SaslAuthenticateResponse: no token, no error message, and the same
        // field set the requested version would carry.
        writeSaslAuthenticate(writer, header.apiVersion, Error::UNSUPPORTED_VERSION, nullptr,
                              nullptr);
        break;
    default:
        // Unknown API key or an API whose supported range is version-gated
        // elsewhere: there is no response schema to fill, so the error code
        // stands alone after the correlation id.
        writer.writeInt16(Error::UNSUPPORTED_VERSION);
        break;
    }
}

} // namespace

Connection::Connection(int socket, Broker* broker, std::shared_ptr<MQTT::TLSContext> TLS,
                       int writeTimeoutMs, size_t maxRequestBytes, MQTT::Auth* auth,
                       bool authenticationRequired, int64_t reauthMs)
    : descriptor(socket), broker(broker), TLS(std::move(TLS)),
      transport(std::make_unique<MQTT::SecureTransport>(socket, TLS, writeTimeoutMs)),
      maxRequestBytes(maxRequestBytes), auth(auth) {
    session.authenticationRequired = authenticationRequired;
    session.reauthMs = reauthMs;
}

Connection::~Connection() {
    close();
}

void Connection::shutdown() {
    std::lock_guard<std::mutex> lock(closeMutex);
    if (descriptor >= 0) ::shutdown(descriptor, SHUT_RDWR);
}

void Connection::close() {
    std::lock_guard<std::mutex> lock(closeMutex);
    if (closed.exchange(true)) return;
    if (descriptor >= 0) ::shutdown(descriptor, SHUT_RDWR);
    if (transport) transport->teardown();
    if (descriptor >= 0) {
        ::close(descriptor);
        descriptor = -1;
    }
}

bool Connection::readExact(uint8_t* data, size_t size) {
    size_t offset = 0;
    while (offset < size && !closed.load()) {
        const ssize_t count = transport->readSome(data + offset, size - offset);
        if (count > 0) {
            offset += static_cast<size_t>(count);
        } else if (count == 0 || (count < 0 && errno != EINTR)) {
            return false;
        }
    }
    return offset == size;
}

bool Connection::writeAll(const uint8_t* data, size_t size) {
    return !closed.load() && transport->writeAll(data, size);
}

void Connection::run() {
    std::string error;
    if (!transport->handshake(&error)) return;
    while (!closed.load()) {
        uint8_t lengthBytes[4];
        if (!readExact(lengthBytes, sizeof(lengthBytes))) return;
        Reader lengthReader(std::vector<uint8_t>(lengthBytes, lengthBytes + 4));
        const int32_t length = lengthReader.readInt32();
        if (length < 8 || static_cast<size_t>(length) > maxRequestBytes) {
            throw ProtocolError("invalid Kafka request size");
        }
        std::vector<uint8_t> body(static_cast<size_t>(length));
        if (!readExact(body.data(), body.size())) return;
        Reader reader(std::move(body));
        const RequestHeader header = parseRequestHeader(reader);
        std::vector<uint8_t> response;
        try {
            response = dispatch(header, reader);
            if (reader.remaining() != 0) throw ProtocolError("trailing request data");
        } catch (const std::exception& error) {
            throw ProtocolError("Kafka API " + std::to_string(header.apiKey) +
                                " version " + std::to_string(header.apiVersion) + ": " + error.what());
        }
        if (session.suppressResponse) {
            session.suppressResponse = false;
            // An expired session is dropped with no response; only a real
            // acks=0 produce (authenticationFailed == false) keeps the loop.
            if (session.authenticationFailed) return;
            continue;
        }
        if (response.size() > std::numeric_limits<int32_t>::max()) {
            throw ProtocolError("Kafka response is too large");
        }
        Writer prefix;
        prefix.writeInt32(static_cast<int32_t>(response.size()));
        std::vector<uint8_t> frame = prefix.finish();
        frame.insert(frame.end(), response.begin(), response.end());
        // One write per response: splitting the 4-byte length prefix from the
        // body invites a Nagle/delayed-ACK stall on the peer.
        if (!writeAll(frame.data(), frame.size())) return;
        if (session.authenticationFailed) return;
    }
}

std::vector<uint8_t> Connection::dispatch(const RequestHeader& header, Reader& reader) {
    return handleRequest(*broker, auth, session, descriptor, header, reader);
}

RequestHeader parseRequestHeader(Reader& reader) {
    RequestHeader header;
    header.apiKey = reader.readInt16();
    header.apiVersion = reader.readInt16();
    header.correlationID = reader.readInt32();
    // Apache RequestHeader v2: ClientId remains NULLABLE_STRING (KIP-482).
    header.clientID = reader.readNullableString();
    if (hasFlexibleRequestHeader(header)) skipTags(reader, "request header");
    if (header.clientID.size() > 256) throw ProtocolError("Kafka client id is too long");
    return header;
}

bool hasFlexibleRequestHeader(const RequestHeader& header) {
    return isFlexible(header.apiKey, header.apiVersion);
}

//! Response header v1 adds tagged fields; ApiVersions is the exception, whose
//! response header stays v0 (KIP-511).
bool hasFlexibleResponseHeader(const RequestHeader& header) {
    return isFlexible(header.apiKey, header.apiVersion) && header.apiKey != API_VERSIONS;
}

std::vector<uint8_t> handleRequest(Broker& broker, MQTT::Auth* auth, Session& session,
                                   int descriptor, const RequestHeader& header, Reader& reader) {
    session.suppressResponse = false;
    session.authenticationFailed = false;
    if (session.authenticationRequired && !session.authenticated &&
        header.apiKey != API_VERSIONS && header.apiKey != SASL_HANDSHAKE &&
        header.apiKey != SASL_AUTHENTICATE) {
        throw ProtocolError("Kafka authentication required");
    }
    // KIP-368: once the advertised session lifetime has elapsed, a SaslHandshake -
    // the re-authentication entry point - is still honoured, and so are the
    // SaslAuthenticate tokens that follow it while a re-authentication is in
    // progress (Apache Kafka swaps the authenticator in at the handshake and
    // never runs the expiry check on the tokens). Every other request makes the
    // broker drop the connection without a response, as
    // SocketServer.processCompletedReceives does (close, not an error frame).
    const bool reauthToken = session.reauthenticating && header.apiKey == SASL_AUTHENTICATE;
    if (session.authenticated && session.sessionLifetimeMs > 0 &&
        header.apiKey != SASL_HANDSHAKE && !reauthToken &&
        std::chrono::steady_clock::now() > session.sessionExpiry) {
        reader.skipRemaining();
        session.suppressResponse = true;
        session.authenticationFailed = true;
        MQTT::logDebug("Kafka session expired for user %s; closing connection",
                       session.user.c_str());
        return {};
    }
    Writer writer;
    writer.writeInt32(header.correlationID);
    // KIP-511: ApiVersions always uses response header v0, even for v3+.
    if (hasFlexibleResponseHeader(header)) writer.writeUnsignedVarint(0);
    if (!supported(header) && header.apiKey != API_VERSIONS) {
        // Answer UNSUPPORTED_VERSION (35) instead of dropping the connection:
        // probing clients (AdminClient tooling) would otherwise disconnect and
        // reconnect in a loop. The unread request body is skipped - requests
        // are framed by their size prefix, so the next request in the stream
        // still starts at the right offset.
        reader.skipRemaining();
        writeUnsupported(writer, header);
        return writer.finish();
    }
    switch (header.apiKey) {
    case API_VERSIONS: {
        if (!supported(header)) {
            // KIP-511: an unsupported version is answered with the *v0* schema
            // and only the ApiVersions entry, so the client learns which version
            // to retry with without parsing a body shape it does not know.
            reader.skipRemaining();
            const std::vector<APIRange> only = apiVersionsEntry();
            writeApiVersions(writer, 0, Error::UNSUPPORTED_VERSION, &only);
            break;
        }
        // v3 adds the client software name/version (KIP-511). Apache parses them
        // whether or not they validate, then answers INVALID_REQUEST with an
        // empty ApiKeys list.
        bool valid = true;
        if (header.apiVersion >= 3) {
            const std::string name = reader.readCompactString();
            const std::string softwareVersion = reader.readCompactString();
            skipTags(reader, "api versions request");
            valid = validSoftwareName(name) && validSoftwareName(softwareVersion);
        }
        const std::vector<APIRange> none;
        writeApiVersions(writer, header.apiVersion,
                         valid ? Error::NONE : Error::INVALID_REQUEST,
                         valid ? nullptr : &none);
        break;
    }
    case METADATA:
        writeMetadata(writer, broker, reader, header.apiVersion, session.user);
        break;
    case PRODUCE:
        handleProduce(writer, broker, reader, header.apiVersion, session.user,
                      session.suppressResponse);
        break;
    case FETCH:
        handleFetch(writer, broker, reader, header.apiVersion, session.user);
        break;
    case LIST_OFFSETS:
        handleListOffsets(writer, broker, reader, header.apiVersion, session.user);
        break;
    case OFFSET_FOR_LEADER_EPOCH:
        handleOffsetForLeaderEpoch(writer, broker, reader, header.apiVersion, session.user);
        break;
    case OFFSET_COMMIT:
        handleOffsetCommit(writer, broker, reader, header.apiVersion, session.user);
        break;
    case OFFSET_FETCH:
        handleOffsetFetch(writer, broker, reader, header.apiVersion, session.user);
        break;
    case FIND_COORDINATOR:
        handleFindCoordinator(writer, broker, reader, header.apiVersion, session.user);
        break;
    case JOIN_GROUP:
        handleJoinGroup(writer, broker, reader, header.apiVersion, descriptor, header.clientID, session.user);
        break;
    case HEARTBEAT:
        handleHeartbeat(writer, broker, reader, header.apiVersion, session.user);
        break;
    case LEAVE_GROUP:
        handleLeaveGroup(writer, broker, reader, header.apiVersion, session.user);
        break;
    case SYNC_GROUP:
        handleSyncGroup(writer, broker, reader, header.apiVersion, session.user);
        break;
    case DESCRIBE_GROUPS:
        handleDescribeGroups(writer, broker, reader, header.apiVersion, session.user);
        break;
    case LIST_GROUPS:
        handleListGroups(writer, broker, reader, header.apiVersion, session.user);
        break;
    case DELETE_GROUPS:
        handleDeleteGroups(writer, broker, reader, header.apiVersion, session.user);
        break;
    case OFFSET_DELETE:
        handleOffsetDelete(writer, broker, reader, session.user);
        break;
    case CREATE_TOPICS:
        handleCreateTopics(writer, broker, reader, header.apiVersion, session.user);
        break;
    case DELETE_TOPICS:
        handleDeleteTopics(writer, broker, reader, header.apiVersion, session.user);
        break;
    case DELETE_RECORDS:
        handleDeleteRecords(writer, broker, reader, header.apiVersion, session.user);
        break;
    case DESCRIBE_CONFIGS:
        handleDescribeConfigs(writer, broker, reader, header.apiVersion, session.user);
        break;
    case DESCRIBE_LOG_DIRS:
        handleDescribeLogDirs(writer, broker, reader, header.apiVersion, session.user);
        break;
    case DESCRIBE_CLUSTER:
        handleDescribeCluster(writer, broker, reader, header.apiVersion, session.user);
        break;
    case LIST_PARTITION_REASSIGNMENTS:
        handleListPartitionReassignments(writer, broker, reader);
        break;
    case DESCRIBE_PRODUCERS:
        handleDescribeProducers(writer, broker, reader, session.user);
        break;
    case DESCRIBE_TRANSACTIONS:
        handleDescribeTransactions(writer, broker, reader, session.user);
        break;
    case LIST_TRANSACTIONS:
        handleListTransactions(writer, broker, reader, header.apiVersion, session.user);
        break;
    case CREATE_PARTITIONS:
        handleCreatePartitions(writer, broker, reader, header.apiVersion, session.user);
        break;
    case SASL_HANDSHAKE:
        handleSASLHandshake(writer, reader, session, auth);
        break;
    case SASL_AUTHENTICATE:
        handleSASLAuthenticate(writer, reader, auth, session, header.apiVersion);
        break;
    case INIT_PRODUCER_ID:
        handleInitProducerID(writer, broker, reader, header.apiVersion, header.clientID, session.user);
        break;
    case ADD_PARTITIONS_TO_TXN:
        handleAddPartitionsToTxn(writer, broker, reader, header.apiVersion, session.user);
        break;
    case ADD_OFFSETS_TO_TXN:
        handleAddOffsetsToTxn(writer, broker, reader, header.apiVersion, session.user);
        break;
    case TXN_OFFSET_COMMIT:
        handleTxnOffsetCommit(writer, broker, reader, header.apiVersion, session.user);
        break;
    case END_TXN:
        handleEndTxn(writer, broker, reader, header.apiVersion, session.user);
        break;
    case WRITE_TXN_MARKERS:
        handleWriteTxnMarkers(writer, broker, reader, header.apiVersion, session.user);
        break;
    case ELECT_LEADERS:
        handleElectLeaders(writer, broker, reader, header.apiVersion, session.user);
        break;
    case ALTER_PARTITIONS:
        handleAlterPartitions(writer, broker, reader, header.apiVersion, session.user);
        break;
    case DESCRIBE_TOPIC_PARTITIONS:
        handleDescribeTopicPartitions(writer, broker, reader, session.user);
        break;
    case DESCRIBE_ACLS:
        handleDescribeAcls(writer, broker, reader, header.apiVersion, session.user);
        break;
    case CREATE_ACLS:
        handleCreateAcls(writer, broker, reader, header.apiVersion, session.user);
        break;
    case DELETE_ACLS:
        handleDeleteAcls(writer, broker, reader, header.apiVersion, session.user);
        break;
    case ALTER_CONFIGS:
        handleAlterConfigs(writer, broker, reader, header.apiVersion, session.user, false);
        break;
    case INCREMENTAL_ALTER_CONFIGS:
        handleAlterConfigs(writer, broker, reader, header.apiVersion, session.user, true);
        break;
    default:
        writeUnsupported(writer, header);
        break;
    }
    return writer.finish();
}

} // namespace Kafka
