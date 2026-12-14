#include "KafkaBroker.h"
#include "KafkaErrors.h"
#include "KafkaWire.h"
#include "Log.h"
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <limits>
#include <random>
#include <sstream>
#include <sys/stat.h>
#include <unistd.h>

namespace Kafka {
namespace {

constexpr int32_t STATE_MAGIC = 0x4B464D34;      // v1: metadata + inline records
constexpr int32_t STATE_MAGIC_V2 = 0x4B464D35;   // v2: metadata only, records live in the log
constexpr int32_t STATE_MAGIC_V3 = 0x4B464D37;   // v3: per-partition leader epoch cache
constexpr int32_t STATE_MAGIC_V4 = 0x4B464D38;   // v4: producer transactional flag
constexpr int32_t STATE_MAGIC_V5 = 0x4B464D39;   // v5: Kafka ACL bindings appended
constexpr int32_t STATE_MAGIC_V6 = 0x4B464D3A;   // v6: committed offsets carry a leader epoch
constexpr int32_t OFFSET_CHECKPOINT_MAGIC = 0x4B464D36; // v1: per-partition offsets, written in place
constexpr size_t MAX_TOPICS = 10000;
constexpr size_t MAX_PARTITIONS = 10000;
constexpr int64_t MAX_STATE_BYTES = 2LL * 1024 * 1024 * 1024;
constexpr size_t MAX_ACL_BINDINGS = 100000;

// Consumer protocol metadata (KIP-35), the payload a consumer puts in its
// JoinGroup protocol list: version, subscribed topics, user data. Only the
// topic list matters here; a malformed payload yields no subscriptions rather
// than failing the join, which is how Kafka treats it.
std::vector<std::string> parseSubscriptionTopics(const std::vector<uint8_t>& metadata) {
    std::vector<std::string> topics;
    try {
        Reader reader(metadata);
        (void)reader.readInt16();
        const int32_t count = reader.readArrayLength();
        for (int32_t i = 0; i < count; ++i) topics.push_back(reader.readString());
    } catch (const std::exception&) {
        topics.clear();
    }
    return topics;
}

int64_t nowMillis() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

//! Wire names of Kafka's TransactionState, i.e. what ListTransactions accepts
//! as a state filter. This broker only ever produces `Empty` and `Ongoing`, but
//! the other coordinator states are still valid filters (they just match
//! nothing here).
bool isKnownTransactionState(const std::string& state) {
    static const std::set<std::string> known = {
        "Empty", "Ongoing", "PrepareCommit", "PrepareAbort",
        "CompleteCommit", "CompleteAbort", "Dead", "PrepareEpochFence",
    };
    return known.count(state) != 0;
}

bool validTopicName(const std::string& name) {    if (name.empty() || name.size() > 249 || name == "." || name == "..") return false;
    for (unsigned char ch : name) {
        if (!((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
              (ch >= '0' && ch <= '9') || ch == '.' || ch == '_' || ch == '-')) {
            return false;
        }
    }
    return true;
}

int64_t configInteger(const std::map<std::string, std::string>& configs,
                      const std::string& key, int64_t fallback) {
    auto found = configs.find(key);
    if (found == configs.end()) return fallback;
    try {
        size_t consumed = 0;
        long long value = std::stoll(found->second, &consumed);
        if (consumed != found->second.size()) throw std::invalid_argument("trailing data");
        return value;
    } catch (const std::exception&) {
        throw BrokerError(Error::INVALID_CONFIG, "invalid numeric topic configuration");
    }
}

bool topicCompacts(const std::map<std::string, std::string>& configs) {
    auto found = configs.find("cleanup.policy");
    return found != configs.end() && found->second.find("compact") != std::string::npos;
}

//! Validate one topic config key/value pair. Shared by CreateTopics (initial
//! config), AlterConfigs (full replace) and IncrementalAlterConfigs (SET). Any
//! unsupported key or out-of-range value throws INVALID_CONFIG, exactly as the
//! broker rejects a bad CreateTopics config.
void validateTopicConfig(const std::string& key, const std::string& value) {
    if (key == "cleanup.policy") {
        if (value != "delete" && value != "compact" &&
            value != "compact,delete" && value != "delete,compact") {
            throw BrokerError(Error::INVALID_CONFIG, "unsupported cleanup policy");
        }
    } else if (key == "retention.ms" || key == "retention.bytes" ||
               key == "max.message.bytes" || key == "segment.bytes" ||
               key == "delete.retention.ms") {
        const int64_t parsed = configInteger({{key, value}}, key, -1);
        if (parsed < -1 || (key == "max.message.bytes" && parsed < 1) ||
            (key == "segment.bytes" && parsed < 1024) ||
            (key == "delete.retention.ms" && parsed < 0)) {
            throw BrokerError(Error::INVALID_CONFIG, "invalid topic configuration");
        }
    } else if (key == "min.insync.replicas") {
        if (configInteger({{key, value}}, key, 1) != 1) {
            throw BrokerError(Error::INVALID_CONFIG, "min.insync.replicas must be 1");
        }
    } else {
        throw BrokerError(Error::INVALID_CONFIG, "unsupported topic configuration");
    }
}

std::string randomSuffix() {
    std::random_device random;
    std::ostringstream output;
    output << std::hex << random() << random();
    return output.str();
}

void writeRecord(Writer& writer, const Record& record) {
    writer.writeInt64(record.offset);
    writer.writeInt64(record.timestamp);
    writer.writeBoolean(record.key.has_value());
    writer.writeNullableBytes(record.key ? &*record.key : nullptr);
    writer.writeBoolean(record.value.has_value());
    writer.writeNullableBytes(record.value ? &*record.value : nullptr);
    writer.writeArrayLength(record.headers.size());
    for (const RecordHeader& header : record.headers) {
        const std::vector<uint8_t> key(header.key.begin(), header.key.end());
        writer.writeBytes(key);
        writer.writeBytes(header.value);
    }
    writer.writeBoolean(record.transactional);
    writer.writeBoolean(record.control);
    writer.writeBoolean(record.controlCommit);
    writer.writeString(record.transactionalID);
    writer.writeInt64(record.producerID);
    writer.writeInt16(record.producerEpoch);
    writer.writeInt32(record.sequence);
}

Record readRecord(Reader& reader) {
    Record record;
    record.offset = reader.readInt64();
    record.timestamp = reader.readInt64();
    const bool hasKey = reader.readBoolean();
    std::vector<uint8_t> key = reader.readNullableBytes();
    if (hasKey) record.key = std::move(key);
    const bool hasValue = reader.readBoolean();
    std::vector<uint8_t> value = reader.readNullableBytes();
    if (hasValue) record.value = std::move(value);
    const int32_t headers = reader.readArrayLength();
    for (int32_t i = 0; i < headers; ++i) {
        RecordHeader header;
        const std::vector<uint8_t> key = reader.readBytes();
        header.key.assign(key.begin(), key.end());
        header.value = reader.readBytes();
        record.headers.push_back(std::move(header));
    }
    record.transactional = reader.readBoolean();
    record.control = reader.readBoolean();
    record.controlCommit = reader.readBoolean();
    record.transactionalID = reader.readString();
    record.producerID = reader.readInt64();
    record.producerEpoch = reader.readInt16();
    record.sequence = reader.readInt32();
    return record;
}

void validateMemberAssignment(const std::vector<uint8_t>& bytes) {
    Reader reader(bytes);
    if (reader.readInt16() != 0) throw BrokerError(Error::INCONSISTENT_GROUP_PROTOCOL,
                                                 "unsupported member assignment version");
    const int32_t topics = reader.readArrayLength();
    for (int32_t topic = 0; topic < topics; ++topic) {
        (void)reader.readString();
        const int32_t partitions = reader.readArrayLength();
        for (int32_t partition = 0; partition < partitions; ++partition) (void)reader.readInt32();
    }
    (void)reader.readNullableBytes();
    if (reader.remaining() != 0) throw BrokerError(Error::INCONSISTENT_GROUP_PROTOCOL,
                                                   "trailing member assignment data");
}

std::vector<uint8_t> emptyAssignment() {
    Writer writer;
    writer.writeInt16(0);
    writer.writeArrayLength(0);
    writer.writeNullableBytes(nullptr);
    return writer.finish();
}

} // namespace

Broker::Broker(MQTT::Auth* auth, int32_t brokerID, std::string stateFile,
               size_t maxMessageBytes, size_t maxLogBytes,
               const std::string& advertisedHost, uint16_t advertisedPort,
               bool allowTopicAutoCreate)
    : auth(auth), id(brokerID), stateFile(std::move(stateFile)),
      maxMessageSize(std::max<size_t>(maxMessageBytes, 1)),
      maxLogSize(std::max<size_t>(maxLogBytes, 1)), host(advertisedHost), port(advertisedPort),
      allowTopicAutoCreate(allowTopicAutoCreate) {}

void Broker::checkWritePermission(const std::string& topic, const std::string& username) const {
    if (auth && auth->isKafkaTopicForbidden(username, topic,
                                            MQTT::Auth::KafkaTopicOperation::WRITE)) {
        throw BrokerError(Error::TOPIC_AUTHORIZATION_FAILED, "topic write denied");
    }
}

void Broker::checkReadPermission(const std::string& topic, const std::string& username) const {
    if (auth && auth->isKafkaTopicForbidden(username, topic,
                                            MQTT::Auth::KafkaTopicOperation::READ)) {
        throw BrokerError(Error::TOPIC_AUTHORIZATION_FAILED, "topic read denied");
    }
}

void Broker::checkDeletePermission(const std::string& topic, const std::string& username) const {
    if (auth && auth->isKafkaTopicForbidden(username, topic,
                                            MQTT::Auth::KafkaTopicOperation::DELETE)) {
        throw BrokerError(Error::TOPIC_AUTHORIZATION_FAILED, "topic delete denied");
    }
}

void Broker::checkGroupPermission(const std::string& group, const std::string& username,
                                  MQTT::Auth::KafkaOperation operation) const {
    if (group.empty()) throw BrokerError(Error::INVALID_GROUP_ID, "empty group id");
    if (auth && auth->isKafkaForbidden(username, group, operation)) {
        throw BrokerError(Error::GROUP_AUTHORIZATION_FAILED, "group access denied");
    }
}

void Broker::checkClusterPermission(const std::string& username) const {
    if (auth && auth->isKafkaForbidden(username, "cluster",
                                      MQTT::Auth::KafkaOperation::CLUSTER_ADMIN)) {
        throw BrokerError(Error::CLUSTER_AUTHORIZATION_FAILED, "cluster administration denied");
    }
}

void Broker::validatePartitionElection(const std::string& topic, int32_t partition,
                                       const std::string& username) {
    checkClusterPermission(username);
    std::lock_guard<std::mutex> lock(mutex);
    auto found = topicMap.find(topic);
    if (found == topicMap.end() || found->second.partitions.count(partition) == 0) {
        throw BrokerError(Error::UNKNOWN_TOPIC_OR_PARTITION, "unknown topic partition");
    }
    // A single-node partition is already led by its only ISR member; election is a no-op.
}

AlterPartitionResult Broker::alterPartition(
    const std::string& topic, int32_t partition, int32_t leaderEpoch,
    const std::vector<int32_t>& isr, int8_t leaderRecoveryState, int32_t partitionEpoch,
    int16_t requestVersion, const std::string& username) {
    (void)username;
    AlterPartitionResult result;
    std::lock_guard<std::mutex> lock(mutex);
    auto found = topicMap.find(topic);
    if (found == topicMap.end() || found->second.partitions.count(partition) == 0) {
        result.error = Error::UNKNOWN_TOPIC_OR_PARTITION;
        return result;
    }
    Partition& state = found->second.partitions.at(partition);
    // KafkaController.tryProcessAlterPartition's ordering: a request ahead of
    // our epochs means this node stopped being the controller, a request behind
    // our leader epoch is fenced.
    if (leaderEpoch > state.leaderEpoch || partitionEpoch > state.partitionEpoch) {
        result.error = Error::NOT_CONTROLLER;
        return result;
    }
    if (leaderEpoch < state.leaderEpoch) {
        result.error = Error::FENCED_LEADER_EPOCH;
        return result;
    }
    // equalsAllowStalePartitionEpoch: the same leader/ISR/recovery state is an
    // idempotent success even when the request carries an older partition
    // epoch, so a retried AlterPartition does not bump the version twice.
    const std::vector<int32_t> currentIsr{brokerID()};
    if (leaderEpoch == state.leaderEpoch && isr == currentIsr &&
        leaderRecoveryState == state.leaderRecoveryState) {
        result.leader = brokerID();
        result.leaderEpoch = state.leaderEpoch;
        result.isr = currentIsr;
        result.leaderRecoveryState = state.leaderRecoveryState;
        result.partitionEpoch = state.partitionEpoch;
        return result;
    }
    if (partitionEpoch < state.partitionEpoch) {
        result.error = Error::INVALID_UPDATE_VERSION;
        return result;
    }
    // KIP-704: a recovering leader owns a single-replica ISR, and a partition
    // that already recovered cannot go back to recovering.
    if (leaderRecoveryState == 1 && isr.size() > 1) {
        result.error = Error::INVALID_REQUEST;
        return result;
    }
    if (state.leaderRecoveryState == 0 && leaderRecoveryState == 1) {
        result.error = Error::INVALID_REQUEST;
        return result;
    }
    // KIP-841: every replica added to the ISR must be online. This broker is the
    // only live one, so any other member is ineligible; v2+ names the code and
    // v0/v1 reports the older OPERATION_NOT_ATTEMPTED the leader retries. An
    // empty ISR leaves the partition leaderless, which the same set-difference
    // argument makes ineligible here.
    if (isr.empty()) {
        result.error = requestVersion > 1 ? Error::INELIGIBLE_REPLICA
                                          : Error::OPERATION_NOT_ATTEMPTED;
        return result;
    }
    for (int32_t replica : isr) {
        if (replica != brokerID()) {
            result.error = requestVersion > 1 ? Error::INELIGIBLE_REPLICA
                                              : Error::OPERATION_NOT_ATTEMPTED;
            return result;
        }
    }
    state.leaderEpoch = leaderEpoch;
    // KIP-841: the controller CASes the partition's version, so an accepted
    // update bumps partitionEpoch by one. The response reports the new version,
    // which the leader uses for its next request.
    state.partitionEpoch = partitionEpoch + 1;
    state.leaderRecoveryState = leaderRecoveryState;
    result.leader = brokerID();
    result.leaderEpoch = leaderEpoch;
    result.isr = isr;
    result.leaderRecoveryState = leaderRecoveryState;
    result.partitionEpoch = state.partitionEpoch;
    return result;
}

void Broker::createTopic(const std::string& name, int32_t partitions,
                         int16_t replicationFactor,
                         const std::map<std::string, std::string>& configs,
                         const std::string& username, bool validateOnly) {
    if (!validTopicName(name)) throw BrokerError(Error::INVALID_TOPIC, "invalid topic name");
    if (partitions < 1 || static_cast<size_t>(partitions) > MAX_PARTITIONS) {
        throw BrokerError(Error::INVALID_PARTITIONS, "invalid partition count");
    }
    if (replicationFactor != 1) {
        throw BrokerError(Error::INVALID_REPLICATION_FACTOR,
                          "single-node broker supports replication factor 1");
    }
    for (const auto& config : configs) {
        validateTopicConfig(config.first, config.second);
    }
    checkClusterPermission(username);
    checkWritePermission(name, username);
    std::lock_guard<std::mutex> lock(mutex);
    if (topicMap.find(name) != topicMap.end()) {
        throw BrokerError(Error::TOPIC_ALREADY_EXISTS, "topic already exists");
    }
    if (topicMap.size() >= MAX_TOPICS) {
        throw BrokerError(Error::UNKNOWN_SERVER_ERROR, "topic limit reached");
    }
    size_t partitionCount = 0;
    for (const auto& entry : topicMap) partitionCount += entry.second.partitions.size();
    if (partitionCount + static_cast<size_t>(partitions) > MAX_PARTITIONS) {
        throw BrokerError(Error::UNKNOWN_SERVER_ERROR, "partition limit reached");
    }
    // CreateTopics v1 validate_only: every check above ran, but nothing is
    // created. Kafka validates the whole request before mutating state, so
    // returning here matches its "dry run" semantics exactly.
    if (validateOnly) return;
    Topic topic;
    topic.name = name;
    topic.configs = configs;
    if (!openNewPartitions(topic, 0, partitions)) {
        removeTopicLogs(topic);
        throw BrokerError(Error::UNKNOWN_SERVER_ERROR, "cannot create partition log");
    }
    topicMap.emplace(name, std::move(topic));
    dirty = true;
    if (!flushLocked()) {
        topicMap.erase(name);
        throw BrokerError(Error::UNKNOWN_SERVER_ERROR, "cannot persist topic creation");
    }
}

void Broker::deleteTopic(const std::string& name, const std::string& username) {
    checkClusterPermission(username);
    checkWritePermission(name, username);
    std::lock_guard<std::mutex> lock(mutex);
    auto found = topicMap.find(name);
    if (found == topicMap.end()) {
        throw BrokerError(Error::UNKNOWN_TOPIC_OR_PARTITION, "unknown topic");
    }
    std::map<std::string, std::map<std::pair<std::string, int32_t>, CommittedOffset>> originalOffsets;
    std::map<std::string, ProducerState> originalProducers;
    std::vector<std::pair<std::tuple<std::string, int32_t, int64_t>, SequenceState>> originalSequences;
    for (auto& group : groups) {
        auto& offsets = group.second.offsets;
        if (offsets.empty()) continue;
        originalOffsets[group.first] = offsets;
        for (auto offset = offsets.begin(); offset != offsets.end();) {
            if (offset->first.first == name) offset = offsets.erase(offset);
            else ++offset;
        }
    }
    for (auto& entry : producerStates) {
        ProducerState& producer = entry.second;
        bool changed = false;
        for (auto offset = producer.partitionOffsets.begin(); offset != producer.partitionOffsets.end();) {
            if (offset->first.first == name) { offset = producer.partitionOffsets.erase(offset); changed = true; }
            else ++offset;
        }
        for (auto partition = producer.addedPartitions.begin(); partition != producer.addedPartitions.end();) {
            if (partition->first == name) { partition = producer.addedPartitions.erase(partition); changed = true; }
            else ++partition;
        }
        for (auto offset = producer.pendingOffsets.begin(); offset != producer.pendingOffsets.end();) {
            if (std::get<1>(offset->first) == name) { offset = producer.pendingOffsets.erase(offset); changed = true; }
            else ++offset;
        }
        if (changed) originalProducers[entry.first] = producer;
    }
    for (auto sequence = sequences.begin(); sequence != sequences.end();) {
        if (std::get<0>(sequence->first) == name) {
            originalSequences.emplace_back(sequence->first, sequence->second);
            sequence = sequences.erase(sequence);
        } else ++sequence;
    }
    // A Partition owns an open log, so the topic node is moved out of the map
    // instead of copied; re-inserting it restores the exact same partitions.
    auto node = topicMap.extract(found);
    dirty = true;
    if (!flushLocked()) {
        topicMap.insert(std::move(node));
        for (auto& offsets : originalOffsets) groups[offsets.first].offsets = std::move(offsets.second);
        for (auto& producer : originalProducers) producerStates[producer.first] = std::move(producer.second);
        for (auto& sequence : originalSequences) sequences[sequence.first] = std::move(sequence.second);
        throw BrokerError(Error::UNKNOWN_SERVER_ERROR, "cannot persist topic deletion");
    }
    removeTopicLogs(node.mapped());
}

std::vector<TopicMetadata> Broker::topics(const std::vector<std::string>& requested,
                                          bool allowAutoCreate,
                                          const std::string& username, bool allTopics) {
    std::lock_guard<std::mutex> lock(mutex);
    std::vector<TopicMetadata> result;
    auto describable = [&](const std::string& name) {
        return !auth || !auth->isKafkaTopicForbidden(
                            username, name, MQTT::Auth::KafkaTopicOperation::DESCRIBE);
    };
    if (requested.empty()) {
        if (!allTopics) return result;
        for (const auto& entry : topicMap) {
            // With no topic named explicitly, Kafka omits the topics the caller
            // may not describe rather than admitting they exist.
            if (describable(entry.first)) {
                result.push_back({entry.first, entry.second.configs, Error::NONE});
            }
        }
        return result;
    }
    for (const std::string& name : requested) {
        auto found = topicMap.find(name);
        // Auto-creation is a CREATE on the topic, not a write (KafkaApis falls
        // back to TOPIC CREATE when the caller has no cluster-wide CREATE).
        if (found == topicMap.end() && allowAutoCreate && allowTopicAutoCreate &&
            validTopicName(name) && topicMap.size() < MAX_TOPICS &&
            (!auth || !auth->isKafkaTopicForbidden(
                          username, name, MQTT::Auth::KafkaTopicOperation::CREATE))) {
            Topic topic;
            topic.name = name;
            if (!openNewPartitions(topic, 0, 1)) continue;
            found = topicMap.emplace(name, std::move(topic)).first;
            dirty = true;
            if (!flushLocked()) {
                topicMap.erase(found);
                found = topicMap.end();
            }
        }
        if (found == topicMap.end()) {
            result.push_back({name, {}, Error::UNKNOWN_TOPIC_OR_PARTITION});
        } else if (!describable(name)) {
            // A named topic the caller may not describe is reported as
            // unauthorized, not as missing: Kafka only hides existence in the
            // "all topics" listing above.
            result.push_back({name, {}, Error::TOPIC_AUTHORIZATION_FAILED});
        } else {
            result.push_back({name, found->second.configs, Error::NONE});
        }
    }
    return result;
}

std::vector<uint8_t> topicIDFor(const std::string& name) {
    uint64_t hi = 1469598103934665603ULL; // FNV-1a offset basis
    uint64_t lo = 1099511628211ULL;       // a different seed for the low half
    for (unsigned char ch : name) {
        hi = (hi ^ ch) * 1099511628211ULL;
        lo = (lo ^ static_cast<unsigned char>(ch + 0x9e)) * 1099511628211ULL;
    }
    std::vector<uint8_t> id(16);
    for (int i = 0; i < 8; ++i) {
        id[i] = static_cast<uint8_t>(hi >> (8 * (7 - i)));
        id[8 + i] = static_cast<uint8_t>(lo >> (8 * (7 - i)));
    }
    id[6] = static_cast<uint8_t>((id[6] & 0x0f) | 0x40); // version 4
    id[8] = static_cast<uint8_t>((id[8] & 0x3f) | 0x80); // RFC 4122 variant
    return id;
}

std::optional<std::string> Broker::topicNameForID(const std::vector<uint8_t>& id) const {
    std::lock_guard<std::mutex> lock(mutex);
    for (const auto& entry : topicMap) {
        if (topicIDFor(entry.first) == id) return entry.first;
    }
    return std::nullopt;
}

int32_t Broker::aclAuthorizedOperations(const std::string& username, int8_t resourceType,
                                        const std::string& resourceName) const {
    // Without an auth store there is no authorizer, and Kafka's AuthHelper then
    // reports every operation the resource type supports.
    return auth ? auth->kafkaAuthorizedOperations(username, resourceType, resourceName)
                : MQTT::Auth::allAclOperations(resourceType);
}

const std::string& Broker::clusterID() const {
    static const std::string id = "flowmq-cluster";
    return id;
}

const std::map<std::string, std::string>& Broker::defaultTopicConfigs() {
    // The full set of topic config keys this broker understands, with Apache
    // Kafka's documented defaults. DescribeConfigs reports a key the topic has
    // not overridden with this value and config_source=DEFAULT, which is what
    // kafka-python's alter_configs(raise_on_unknown=True) validates against.
    static const std::map<std::string, std::string> defaults = {
        {"cleanup.policy", "delete"},
        {"retention.ms", "604800000"},
        {"retention.bytes", "-1"},
        {"segment.bytes", "1073741824"},
        {"max.message.bytes", "1048588"},
        {"min.insync.replicas", "1"},
        {"delete.retention.ms", "86400000"},
    };
    return defaults;
}

std::vector<PartitionMetadata> Broker::partitions(const std::string& topic) const {
    std::lock_guard<std::mutex> lock(mutex);
    std::vector<PartitionMetadata> result;
    auto found = topicMap.find(topic);
    if (found == topicMap.end()) return result;
    for (const auto& entry : found->second.partitions) {
        PartitionMetadata metadata;
        metadata.topic = topic;
        metadata.partition = entry.first;
        metadata.leader = id;
        metadata.replicas = {id};
        metadata.isr = {id};
        metadata.error = Error::NONE;
        metadata.leaderEpoch = entry.second.leaderEpoch;
        // offlineReplicas stays empty: the sole replica is this broker.
        result.push_back(std::move(metadata));
    }
    return result;
}

Broker::Topic& Broker::requireTopic(const std::string& name, const std::string& username, bool write) {
    if (write) checkWritePermission(name, username);
    else checkReadPermission(name, username);
    auto found = topicMap.find(name);
    if (found == topicMap.end()) {
        // auto.create.topics.enable: gated by allowTopicAutoCreate (see the
        // member comment). With the knob off, Produce to an unknown topic
        // answers UNKNOWN_TOPIC_OR_PARTITION instead of creating it.
        if (write && allowTopicAutoCreate && validTopicName(name) && topicMap.size() < MAX_TOPICS) {
            Topic topic;
            topic.name = name;
            // The auto-created partition needs an opened log: a default
            // PartitionLog has no segment to append to.
            if (!openNewPartitions(topic, 0, 1)) {
                throw BrokerError(Error::UNKNOWN_SERVER_ERROR, "cannot open topic log");
            }
            found = topicMap.emplace(name, std::move(topic)).first;
            dirty = true;
        } else {
            throw BrokerError(Error::UNKNOWN_TOPIC_OR_PARTITION, "unknown topic");
        }
    }
    return found->second;
}

void Broker::enforceRetentionLocked(Topic& topic, Partition& partition,
                                    std::vector<Record>* removed) {
    const int64_t retentionMs = configInteger(topic.configs, "retention.ms", -1);
    const int64_t retentionBytes = configInteger(topic.configs, "retention.bytes", -1);
    const int64_t stableOffset = lastStableOffsetLocked(topic, partition);
    int64_t cut = partition.log.logStartOffset();
    if ((retentionMs >= 0 || retentionBytes >= 0) && cut < stableOffset) {
        const int64_t now = nowMillis();
        int64_t remaining = partition.log.bytes();
        std::vector<Record> scanned;
        bool stop = false;
        while (!stop && cut < stableOffset) {
            std::vector<Record> batch;
            std::string error;
            if (partition.log.read(cut, stableOffset, 64 * 1024, batch, &error) !=
                    PartitionLog::Status::OK ||
                batch.empty()) {
                break;
            }
            for (size_t i = 0; i < batch.size(); ++i) {
                const Record& record = batch[i];
                const bool expired = retentionMs >= 0 && now - record.timestamp >= retentionMs;
                const bool overflow = retentionBytes >= 0 && remaining > retentionBytes;
                if (!expired && !overflow) { stop = true; break; }
                remaining -= static_cast<int64_t>(recordBytes(record));
                cut = record.offset + 1; // offsets can have gaps after compaction
                if (removed != nullptr) scanned.push_back(record);
            }
        }
        if (cut > partition.log.logStartOffset()) {
            std::string error;
            partition.log.deleteBefore(cut, &error);
            // A partial segment may survive the purge; the logical start has to
            // advance regardless so readers never see the deleted offsets.
            partition.log.setLogStartOffset(cut);
            if (removed != nullptr) *removed = std::move(scanned);
            dirty = true;
        }
    }
    while (!partition.abortedTransactions.empty() &&
           partition.abortedTransactions.front().firstOffset < partition.log.logStartOffset()) {
        partition.abortedTransactions.erase(partition.abortedTransactions.begin());
        dirty = true;
    }
}

ProduceResult Broker::produce(const std::string& topicName, int32_t partitionID,
                              std::vector<ProducedRecord>& records, int16_t requiredAcks,
                              const std::string& username, const std::string& transactionalID) {
    if (requiredAcks != -1 && requiredAcks != 0 && requiredAcks != 1) {
        return {Error::INVALID_REQUIRED_ACKS, -1, 0};
    }
    if (records.empty()) return {Error::INVALID_RECORD, -1, 0};
    std::lock_guard<std::mutex> lock(mutex);
    expireTransactionsLocked();
    try {
        Topic& topic = requireTopic(topicName, username, true);
        auto partitionFound = topic.partitions.find(partitionID);
        if (partitionFound == topic.partitions.end()) return {Error::UNKNOWN_TOPIC_OR_PARTITION, -1, 0};
        Partition& partition = partitionFound->second;
        int64_t duplicateBaseOffset = -1;
        const int16_t sequenceError = checkSequenceLocked(topicName, partitionID, records,
                                                           duplicateBaseOffset);
        if (sequenceError != Error::NONE) {
            return {sequenceError, duplicateBaseOffset, partition.log.logStartOffset()};
        }
        if (duplicateBaseOffset >= 0) {
            return {Error::NONE, duplicateBaseOffset, partition.log.logStartOffset()};
        }
        // A checkpoint only remembers the tail position, so undoing a failed
        // flush costs O(appended) rather than copying the whole partition.
        const PartitionLog::Checkpoint checkpoint = partition.log.checkpoint();
        const int64_t timestampBefore = partition.timestamp;
        const int64_t logStartBefore = partition.log.logStartOffset();
        std::vector<AbortedTransaction> abortedBefore = partition.abortedTransactions;
        const std::map<int64_t, PartitionProducerState> producersBefore = partition.producerStates;
        const auto sequenceKey = std::make_tuple(topicName, partitionID, records.front().producerID);
        const auto oldSequence = sequences.find(sequenceKey);
        const std::optional<SequenceState> originalSequence = oldSequence == sequences.end()
            ? std::nullopt : std::optional<SequenceState>(oldSequence->second);
        std::optional<ProducerState> originalProducer;
        ProducerState* producer = nullptr;
        if (!transactionalID.empty()) {
            producer = &requireProducerLocked(transactionalID, records.front().producerID,
                                              records.front().producerEpoch, username);
            if (producer->stage != ProducerState::Stage::ONGOING) {
                return {Error::INVALID_TXN_STATE, -1, 0};
            }
            if (producer->addedPartitions.count({topicName, partitionID}) == 0) {
                // KIP-890 part 1: the transaction is live but this partition was
                // never added to it. Produce v11 reports TRANSACTION_ABORTABLE;
                // the handler folds that back to INVALID_TXN_STATE for v10 and
                // below, which is exactly what Apache's AddPartitionsToTxnManager
                // does for pre-3.8 clients.
                return {Error::TRANSACTION_ABORTABLE, -1, 0};
            }
            if (producer->partitionOffsets.count({topicName, partitionID}) == 0 &&
                producer->partitionOffsets.size() >= 10000) {
                return {Error::CONCURRENT_TRANSACTIONS, -1, 0};
            }
            originalProducer = *producer;
        }
        ProduceResult result = appendLocked(topic, partition, records, transactionalID);
        if (result.error != Error::NONE) return result;
        if (producer) producer->partitionOffsets.emplace(std::make_pair(topicName, partitionID), result.baseOffset);
        recordSequenceLocked(topicName, partitionID, records, result.baseOffset);
        if (requiredAcks != 0 && !flushLocked()) {
            partition.log.rollback(checkpoint, checkpoint.nextOffset);
            partition.log.setLogStartOffset(logStartBefore);
            partition.abortedTransactions = std::move(abortedBefore);
            partition.producerStates = producersBefore;
            partition.timestamp = timestampBefore;
            if (originalSequence) sequences[sequenceKey] = *originalSequence;
            else sequences.erase(sequenceKey);
            if (producer) *producer = std::move(*originalProducer);
            dirty = true;
            return {Error::UNKNOWN_SERVER_ERROR, -1, 0};
        }
        // Retention only runs once the append is durable, so a failed flush can
        // never leave the log holding trimmed-but-uncommitted records.
        enforceRetentionLocked(topic, partition, nullptr);
        result.logStartOffset = partition.log.logStartOffset();
        return result;
    } catch (const BrokerError& error) {
        return {error.code, -1, 0};
    }
}

ProduceResult Broker::appendLocked(Topic& topic, Partition& partition,
                                   std::vector<ProducedRecord>& records,
                                   const std::string& transactionalID) {
    const size_t topicLimit = static_cast<size_t>(configInteger(topic.configs, "max.message.bytes",
                                                                static_cast<int64_t>(maxMessageSize)));
    size_t incomingBytes = 0;
    for (const ProducedRecord& input : records) {
        Record record;
        record.timestamp = input.timestamp < 0 ? nowMillis() : input.timestamp;
        record.key = input.key;
        record.value = input.value;
        record.headers = input.headers;
        record.producerID = input.producerID;
        record.producerEpoch = input.producerEpoch;
        record.sequence = input.sequence;
        record.transactional = !transactionalID.empty();
        record.transactionalID = transactionalID;
        const size_t recordSize = recordBytes(record);
        if (recordSize > maxMessageSize || recordSize > topicLimit) {
            return {Error::MESSAGE_TOO_LARGE, -1, 0};
        }
        incomingBytes += recordSize;
    }
    if (incomingBytes > maxLogSize ||
        partition.log.bytes() + static_cast<int64_t>(incomingBytes) > maxLogSize) {
        return {Error::RECORD_LIST_TOO_LARGE, -1, 0};
    }
    const int64_t baseOffset = partition.log.nextOffset();
    // Idempotent/transactional batches need the pre-existing producer state
    // before the first append folds into it; plain batches have none.
    if (records.front().producerID >= 0) loadProducerStatesLocked(partition);
    for (ProducedRecord& input : records) {
        Record record;
        record.offset = partition.log.nextOffset();
        record.timestamp = input.timestamp < 0 ? nowMillis() : input.timestamp;
        record.key = input.key;
        record.value = input.value;
        record.headers = input.headers;
        record.producerID = input.producerID;
        record.producerEpoch = input.producerEpoch;
        record.sequence = input.sequence;
        record.transactional = !transactionalID.empty();
        record.transactionalID = transactionalID;
        if (partition.log.append(record, nullptr) != PartitionLog::Status::OK) {
            return {Error::UNKNOWN_SERVER_ERROR, -1, 0};
        }
        partition.timestamp = std::max(partition.timestamp, record.timestamp);
        noteProducerRecordLocked(partition, record);
    }
    dirty = true;
    return {Error::NONE, baseOffset, partition.log.logStartOffset()};
}

int16_t Broker::checkSequenceLocked(const std::string& topic, int32_t partition,
                                    const std::vector<ProducedRecord>& records,
                                    int64_t& duplicateBaseOffset) {
    if (records.front().producerID < 0) {
        for (const ProducedRecord& record : records) {
            if (record.producerID >= 0 || record.producerEpoch != -1 || record.sequence != -1) {
                return Error::INVALID_RECORD;
            }
        }
        return Error::NONE;
    }
    if (records.front().producerEpoch < 0 || records.front().sequence < 0) return Error::INVALID_RECORD;
    auto key = std::make_tuple(topic, partition, records.front().producerID);
    auto found = sequences.find(key);
    const auto producer = producerEpochs.find(records.front().producerID);
    if (producer == producerEpochs.end()) return Error::UNKNOWN_PRODUCER_ID;
    // Validate the epoch BEFORE touching the map: inserting a SequenceState
    // first and only then rejecting the epoch left a state row behind for a
    // producer that never successfully wrote (it also re-serialised on every
    // snapshot).
    const int16_t expectedEpoch = found != sequences.end() ? found->second.producerEpoch
                                                           : producer->second;
    if (records.front().producerEpoch != expectedEpoch) return Error::INVALID_PRODUCER_EPOCH;
    if (found == sequences.end()) {
        found = sequences.emplace(key, SequenceState{producer->second, 0, {}}).first;
    }
    SequenceState& state = found->second;
    // Sequences are int32 with producer-side wraparound; a batch that would
    // cross INT32_MAX cannot be a valid run. Compute in int64 so comparing
    // near the boundary is not signed-overflow UB.
    const int64_t firstSequence = records.front().sequence;
    auto sequenceAt = [firstSequence](size_t index) {
        return firstSequence + static_cast<int64_t>(index);
    };
    if (firstSequence < state.nextSequence) {
        auto previous = state.offsets.find(firstSequence);
        if (previous == state.offsets.end()) return Error::OUT_OF_ORDER_SEQUENCE_NUMBER;
        for (size_t i = 0; i < records.size(); ++i) {
            if (sequenceAt(i) > std::numeric_limits<int32_t>::max()) {
                return Error::INVALID_RECORD;
            }
            auto offset = state.offsets.find(static_cast<int32_t>(sequenceAt(i)));
            if (offset == state.offsets.end()) return Error::OUT_OF_ORDER_SEQUENCE_NUMBER;
            if (i == 0) duplicateBaseOffset = offset->second;
        }
        return Error::NONE;
    }
    if (firstSequence != state.nextSequence) return Error::OUT_OF_ORDER_SEQUENCE_NUMBER;
    for (size_t i = 0; i < records.size(); ++i) {
        const ProducedRecord& record = records[i];
        if (record.producerID != records.front().producerID ||
            record.producerEpoch != records.front().producerEpoch ||
            sequenceAt(i) > std::numeric_limits<int32_t>::max() ||
            record.sequence != static_cast<int32_t>(sequenceAt(i))) {
            return Error::INVALID_RECORD;
        }
    }
    return Error::NONE;
}

void Broker::recordSequenceLocked(const std::string& topic, int32_t partition,
                                  const std::vector<ProducedRecord>& records,
                                  int64_t baseOffset) {
    if (records.empty() || records.front().producerID < 0) return;
    auto key = std::make_tuple(topic, partition, records.front().producerID);
    SequenceState& state = sequences[key];
    if (state.producerEpoch != records.front().producerEpoch) {
        state.producerEpoch = records.front().producerEpoch;
        state.nextSequence = 0;
        state.offsets.clear();
    }
    for (size_t i = 0; i < records.size(); ++i) {
        state.offsets[records[i].sequence] = baseOffset + static_cast<int64_t>(i);
        state.nextSequence = records[i].sequence + 1;
    }
    dirty = true;
}

Broker::ProducerState& Broker::requireProducerLocked(const std::string& transactionalID,
                                             int64_t producerID, int16_t producerEpoch,
                                             const std::string& username) {
    if (auth && auth->isKafkaForbidden(username, transactionalID,
                                       MQTT::Auth::KafkaOperation::TRANSACTIONAL_ID_WRITE)) {
        throw BrokerError(Error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
                          "transactional id authorization failed");
    }
    auto found = producerStates.find(transactionalID);
    if (found == producerStates.end() || found->second.producerID != producerID) {
        throw BrokerError(Error::UNKNOWN_PRODUCER_ID, "unknown producer");
    }
    if (found->second.producerEpoch != producerEpoch) {
        throw BrokerError(Error::PRODUCER_FENCED, "producer epoch mismatch");
    }
    return found->second;
}

Broker::ProducerState& Broker::findTransactionProducerLocked(
    const std::string& transactionalID, int64_t producerID, int16_t producerEpoch) {
    auto found = producerStates.find(transactionalID);
    // TransactionCoordinator treats both a missing id and a producer id it never
    // handed out as INVALID_PRODUCER_ID_MAPPING, not UNKNOWN_PRODUCER_ID.
    if (found == producerStates.end() || found->second.producerID != producerID) {
        throw BrokerError(Error::INVALID_PRODUCER_ID_MAPPING, "invalid producer id mapping");
    }
    if (found->second.producerEpoch != producerEpoch) {
        throw BrokerError(Error::PRODUCER_FENCED, "producer epoch mismatch");
    }
    return found->second;
}

Broker::ProducerState& Broker::requireTransactionProducerLocked(
    const std::string& transactionalID, int64_t producerID, int16_t producerEpoch,
    const std::string& username) {
    if (auth && auth->isKafkaForbidden(username, transactionalID,
                                       MQTT::Auth::KafkaOperation::TRANSACTIONAL_ID_WRITE)) {
        throw BrokerError(Error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
                          "transactional id authorization failed");
    }
    return findTransactionProducerLocked(transactionalID, producerID, producerEpoch);
}

InitProducerResult Broker::initProducerID(const std::string& transactionalID,
                                          int32_t transactionTimeoutMs,
                                          const std::string& clientID,
                                          const std::string& username,
                                          int64_t expectedProducerID,
                                          int16_t expectedEpoch) {
    if (!transactionalID.empty() && auth &&
        auth->isKafkaForbidden(username, transactionalID, MQTT::Auth::KafkaOperation::TRANSACTIONAL_ID_WRITE)) {
        return {Error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED, -1, -1};
    }
    if (transactionTimeoutMs < 0 || transactionTimeoutMs > 2147483647 ||
        (!transactionalID.empty() && transactionTimeoutMs == 0)) {
        return {Error::INVALID_TXN_TIMEOUT, -1, -1};
    }
    std::lock_guard<std::mutex> lock(mutex);
    const bool idempotent = transactionalID.empty();
    const std::string key = idempotent ? "client:" + clientID : transactionalID;
    auto resetSequences = [&](int64_t producerID, int16_t epoch) {
        for (auto& entry : sequences) {
            if (std::get<2>(entry.first) != producerID) continue;
            entry.second.producerEpoch = epoch;
            entry.second.nextSequence = 0;
            entry.second.offsets.clear();
        }
    };
    auto dropSequences = [&](int64_t producerID) {
        // A rotated-out producer id is never reusable, so its cached per
        // partition sequences can go entirely. Keeping them with a sentinel
        // epoch would make the persisted snapshot unloadable (the loader
        // rejects negative epochs) and would grow the state without bound.
        for (auto entry = sequences.begin(); entry != sequences.end();) {
            if (std::get<2>(entry->first) == producerID) entry = sequences.erase(entry);
            else ++entry;
        }
    };
    auto rotate = [&](ProducerState& state) {
        // Allocate a brand-new producer id, exactly as Kafka does when the
        // current epoch is exhausted or a client asks for a fresh id.
        if (state.producerID >= 0) dropSequences(state.producerID);
        state.producerID = nextProducerID++;
        state.producerEpoch = 0;
        producerEpochs[state.producerID] = 0;
        for (const auto& topic : topicMap) {
            for (const auto& partition : topic.second.partitions) {
                SequenceState sequence;
                sequence.producerEpoch = 0;
                sequences[std::make_tuple(topic.first, partition.first, state.producerID)] = sequence;
            }
        }
    };

    // An idempotent producer never carries state across initialisations: Kafka
    // hands out a new producer id on every InitProducerId with a null id.
    if (idempotent) {
        ProducerState& state = producerStates[key];
        if (state.stage == ProducerState::Stage::ONGOING) finishTxnLocked(key, state, false);
        state.transactional = false;
        rotate(state);
        state.transactionTimeoutMs = transactionTimeoutMs;
        state.stage = ProducerState::Stage::EMPTY;
        state.partitionOffsets.clear();
        state.pendingGroups.clear();
        state.pendingOffsets.clear();
        dirty = true;
        return {Error::NONE, state.producerID, state.producerEpoch};
    }

    auto found = producerStates.find(key);
    if (found == producerStates.end()) {
        ProducerState& state = producerStates[key];
        state.transactional = true;
        rotate(state);
        state.transactionTimeoutMs = transactionTimeoutMs;
        state.stage = ProducerState::Stage::EMPTY;
        dirty = true;
        return {Error::NONE, state.producerID, state.producerEpoch};
    }

    ProducerState& state = found->second;
    // KIP-360: a producer that presents its id and epoch is resuming after a
    // recoverable error. Only the current (id, epoch) pair may bump; anything
    // else is a stale incarnation and gets fenced, without touching the txn.
    if (expectedProducerID != -1 &&
        (expectedProducerID != state.producerID || expectedEpoch != state.producerEpoch)) {
        return {Error::PRODUCER_FENCED, -1, -1};
    }
    if (state.stage == ProducerState::Stage::ONGOING) finishTxnLocked(key, state, false);
    state.transactional = true;
    state.transactionTimeoutMs = transactionTimeoutMs;
    state.stage = ProducerState::Stage::EMPTY;
    state.partitionOffsets.clear();
    state.pendingGroups.clear();
    state.pendingOffsets.clear();
    if (state.producerEpoch >= std::numeric_limits<int16_t>::max()) {
        // Epoch space exhausted: roll to a new producer id, epoch 0.
        rotate(state);
    } else {
        // Bump in place and reset this producer's per-partition sequences so
        // the new epoch starts again at sequence 0.
        ++state.producerEpoch;
        producerEpochs[state.producerID] = state.producerEpoch;
        resetSequences(state.producerID, state.producerEpoch);
    }
    dirty = true;
    return {Error::NONE, state.producerID, state.producerEpoch};
}

std::map<std::pair<std::string, int32_t>, int16_t>
Broker::addPartitionsToTxn(const std::string& transactionalID, int64_t producerID,
                           int16_t producerEpoch,
                           const std::vector<std::pair<std::string, std::vector<int32_t>>>& partitions,
                           const std::string& username, bool internal) {
    if (transactionalID.empty()) throw BrokerError(Error::INVALID_REQUEST, "transactional id required");
    std::lock_guard<std::mutex> lock(mutex);
    expireTransactionsLocked();
    ProducerState& producer =
        internal ? findTransactionProducerLocked(transactionalID, producerID, producerEpoch)
                 : requireTransactionProducerLocked(transactionalID, producerID, producerEpoch, username);
    std::map<std::pair<std::string, int32_t>, int16_t> results;
    for (const auto& topic : partitions) {
        auto found = topicMap.find(topic.first);
        for (int32_t partition : topic.second) {
            int16_t error = Error::NONE;
            if (!internal && auth && auth->isKafkaTopicForbidden(
                                          username, topic.first,
                                          MQTT::Auth::KafkaTopicOperation::WRITE)) {
                error = Error::TOPIC_AUTHORIZATION_FAILED;
            } else if (found == topicMap.end() || found->second.partitions.count(partition) == 0) {
                error = Error::UNKNOWN_TOPIC_OR_PARTITION;
            } else {
                producer.addedPartitions.emplace(topic.first, partition);
            }
            results[{topic.first, partition}] = error;
        }
    }
    if (producer.stage == ProducerState::Stage::EMPTY &&
        std::any_of(results.begin(), results.end(), [](const auto& entry) { return entry.second == Error::NONE; })) {
        producer.stage = ProducerState::Stage::ONGOING;
        producer.transactionStartedAt = nowMillis();
    }
    dirty = true;
    return results;
}

void Broker::addOffsetsToTxn(const std::string& transactionalID, int64_t producerID,
                             int16_t producerEpoch, const std::string& group,
                             const std::string& username) {
    if (transactionalID.empty()) throw BrokerError(Error::INVALID_REQUEST, "transactional id required");
    std::lock_guard<std::mutex> lock(mutex);
    expireTransactionsLocked();
    ProducerState& producer =
        requireTransactionProducerLocked(transactionalID, producerID, producerEpoch, username);
    checkGroupPermission(group, username, MQTT::Auth::KafkaOperation::GROUP_WRITE);
    if (producer.stage == ProducerState::Stage::EMPTY) producer.transactionStartedAt = nowMillis();
    producer.stage = ProducerState::Stage::ONGOING;
    producer.pendingGroups.insert(group);
    dirty = true;
}

void Broker::txnOffsetCommit(const std::string& transactionalID, int64_t producerID,
                             int16_t producerEpoch, int32_t generation,
                             const std::string& memberID, const std::string& groupInstanceID,
                             const std::string& group,
                             const std::string& topic, int32_t partition, int64_t offset,
                             const std::string& username) {
    if (transactionalID.empty()) throw BrokerError(Error::INVALID_REQUEST, "transactional id required");
    std::lock_guard<std::mutex> lock(mutex);
    expireTransactionsLocked();
    ProducerState& producer =
        requireTransactionProducerLocked(transactionalID, producerID, producerEpoch, username);
    if (producer.stage != ProducerState::Stage::ONGOING) throw BrokerError(Error::INVALID_TXN_STATE, "inactive transaction");
    checkGroupPermission(group, username, MQTT::Auth::KafkaOperation::GROUP_READ);
    if (producer.pendingGroups.count(group) == 0) {
        throw BrokerError(Error::INVALID_TXN_STATE, "group was not added to transaction");
    }
    auto found = topicMap.find(topic);
    if (found == topicMap.end() || found->second.partitions.count(partition) == 0) {
        throw BrokerError(Error::UNKNOWN_TOPIC_OR_PARTITION, "unknown offset partition");
    }
    (void)requireTopic(topic, username, false);
    // GroupCoordinator.validateOffsetCommit with isTransactional = true: a dead
    // group is unavailable, an empty group accepts an untagged commit, and an
    // identified commit checks the member (including a static instance id) and
    // the generation. Unlike the consumer path it does not require STABLE, and
    // it does not reject an anonymous commit to a non-empty group.
    auto groupFound = groups.find(group);
    const bool known = groupFound != groups.end();
    if (known && groupFound->second.state == Group::State::DEAD) {
        throw BrokerError(Error::COORDINATOR_NOT_AVAILABLE, "group is dead");
    }
    if (generation < 0 && (!known || groupFound->second.members.empty())) {
        // anonymous commit against an empty group: allowed
    } else if (generation >= 0 || !memberID.empty() || !groupInstanceID.empty()) {
        if (!known) throw BrokerError(Error::UNKNOWN_MEMBER_ID, "unknown group member");
        int16_t validation = validateCurrentMemberLocked(groupFound->second, memberID, groupInstanceID);
        if (validation == Error::NONE && groupFound->second.generation != generation) {
            validation = Error::ILLEGAL_GENERATION;
        }
        if (validation != Error::NONE) {
            throw BrokerError(validation, "transactional offset commit rejected by the coordinator");
        }
    }
    if (offset < -1) throw BrokerError(Error::INVALID_COMMIT_OFFSET_SIZE, "invalid offset");
    producer.pendingOffsets[{group, topic, partition}] = offset;
}

std::map<std::pair<std::string, int32_t>, int16_t> Broker::verifyPartitionsInTxn(
    const std::string& transactionalID, int64_t producerID, int16_t producerEpoch,
    const std::vector<std::pair<std::string, std::vector<int32_t>>>& partitions,
    const std::string& username, bool internal) {
    std::map<std::pair<std::string, int32_t>, int16_t> results;
    // TransactionCoordinator.handleVerifyPartitionsInTransaction: every
    // partition of the transaction gets the same transaction-level error when
    // the id/epoch does not line up, and TRANSACTION_ABORTABLE when the
    // partition is not part of the transaction.
    auto fill = [&](int16_t error) {
        for (const auto& topic : partitions) {
            for (int32_t partition : topic.second) results[{topic.first, partition}] = error;
        }
    };
    if (transactionalID.empty()) {
        fill(Error::INVALID_REQUEST);
        return results;
    }
    std::lock_guard<std::mutex> lock(mutex);
    expireTransactionsLocked();
    if (!internal && auth &&
        auth->isKafkaForbidden(username, transactionalID,
                               MQTT::Auth::KafkaOperation::TRANSACTIONAL_ID_WRITE)) {
        fill(Error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED);
        return results;
    }
    auto found = producerStates.find(transactionalID);
    if (found == producerStates.end() || found->second.producerID != producerID) {
        fill(Error::INVALID_PRODUCER_ID_MAPPING);
        return results;
    }
    const ProducerState& producer = found->second;
    if (producer.producerEpoch != producerEpoch) {
        fill(Error::PRODUCER_FENCED);
        return results;
    }
    for (const auto& topic : partitions) {
        auto topicFound = topicMap.find(topic.first);
        for (int32_t partition : topic.second) {
            int16_t error = Error::NONE;
            if (topicFound == topicMap.end() || topicFound->second.partitions.count(partition) == 0) {
                error = Error::UNKNOWN_TOPIC_OR_PARTITION;
            } else if (producer.addedPartitions.count({topic.first, partition}) == 0) {
                error = Error::TRANSACTION_ABORTABLE;
            }
            results[{topic.first, partition}] = error;
        }
    }
    return results;
}

int64_t Broker::lastStableOffsetLocked(const Topic& topic, const Partition& partition) const {
    int64_t stable = partition.log.nextOffset();
    for (const auto& entry : producerStates) {
        const ProducerState& producer = entry.second;
        if (producer.stage != ProducerState::Stage::ONGOING) continue;
        for (const auto& offset : producer.partitionOffsets) {
            if (offset.first.first == topic.name && offset.first.second >= 0 &&
                topic.partitions.count(offset.first.second) &&
                &topic.partitions.at(offset.first.second) == &partition) {
                stable = std::min(stable, offset.second);
            }
        }
    }
    return stable;
}

void Broker::appendTxnMarkerLocked(Topic& topic, Partition& partition,
                                   const ProducerState& producer, const std::string& transactionalID,
                                   int64_t firstOffset, bool commit) {
    Record marker;
    marker.offset = partition.log.nextOffset();
    marker.timestamp = nowMillis();
    marker.producerID = producer.producerID;
    marker.producerEpoch = producer.producerEpoch;
    marker.transactional = true;
    marker.control = true;
    marker.controlCommit = commit;
    marker.transactionalID = transactionalID;
    partition.log.append(marker, nullptr);
    partition.timestamp = std::max(partition.timestamp, marker.timestamp);
    noteProducerRecordLocked(partition, marker);
    if (!commit) partition.abortedTransactions.push_back({producer.producerID, firstOffset});
}

void Broker::finishTxnLocked(const std::string& transactionalID, ProducerState& producer, bool commit,
                             const std::set<std::pair<std::string, int32_t>>* selected) {
    std::vector<std::pair<std::string, int32_t>> completed;
    for (const auto& entry : producer.partitionOffsets) {
        if (!selected || selected->count(entry.first)) completed.push_back(entry.first);
    }
    struct PartitionBackup {
        Partition* partition;
        PartitionLog::Checkpoint checkpoint;
        size_t abortedCount;
        int64_t timestamp;
        std::map<int64_t, PartitionProducerState> producerStates;
    };
    std::vector<PartitionBackup> backups;
    std::map<std::string, std::map<std::pair<std::string, int32_t>, CommittedOffset>> oldOffsets;
    for (const auto& key : completed) {
        auto found = topicMap.find(key.first);
        if (found == topicMap.end() || found->second.partitions.count(key.second) == 0) {
            throw BrokerError(Error::UNKNOWN_TOPIC_OR_PARTITION, "transaction topic was deleted");
        }
        Topic& topic = found->second;
        Partition& partition = topic.partitions.at(key.second);
        if (partition.log.bytes() + static_cast<int64_t>(recordBytes(Record{})) > maxLogSize) {
            throw BrokerError(Error::RECORD_LIST_TOO_LARGE, "transaction marker exceeds log limit");
        }
        backups.push_back({&partition, partition.log.checkpoint(),
                           partition.abortedTransactions.size(), partition.timestamp,
                           partition.producerStates});
    }
    // Only a commit writes group offsets. Aborting (including the implicit
    // abort an InitProducerId performs on a live transaction) must never look
    // at the groups: the producer may have named a group that never joined,
    // and that must not prevent the abort marker from being written.
    if (commit && (completed.empty() || completed.size() == producer.partitionOffsets.size())) {
        for (const auto& entry : producer.pendingOffsets) {
            const std::string& group = std::get<0>(entry.first);
            // Reject before mutating anything: addOffsetsToTxn accepts any
            // group name, and materialising an unknown group here left a
            // phantom behind in DescribeGroups and the snapshot forever.
            // Kafka rejects the commit instead.
            if (groups.find(group) == groups.end()) {
                throw BrokerError(Error::INVALID_GROUP_ID,
                                  "transactional offsets for unknown group");
            }
            oldOffsets[group] = groups[group].offsets;
        }
    }
    const ProducerState original = producer;
    for (const auto& key : completed) {
        appendTxnMarkerLocked(topicMap.at(key.first), topicMap.at(key.first).partitions.at(key.second),
                              producer, transactionalID, producer.partitionOffsets.at(key), commit);
        producer.partitionOffsets.erase(key);
        producer.addedPartitions.erase(key);
    }
    if (producer.partitionOffsets.empty()) {
        if (commit) {
            for (const auto& entry : producer.pendingOffsets) {
                const auto& key = entry.first;
                if (entry.second == -1) groups[std::get<0>(key)].offsets.erase({std::get<1>(key), std::get<2>(key)});
                else groups[std::get<0>(key)].offsets[{std::get<1>(key), std::get<2>(key)}] = {entry.second, -1};
            }
        }
        producer.stage = ProducerState::Stage::EMPTY;
        producer.addedPartitions.clear();
        producer.pendingGroups.clear();
        producer.pendingOffsets.clear();
        producer.transactionStartedAt = 0;
    }
    dirty = true;
    if (flushLocked()) return;
    for (const PartitionBackup& backup : backups) {
        backup.partition->log.rollback(backup.checkpoint, backup.checkpoint.nextOffset);
        backup.partition->abortedTransactions.resize(backup.abortedCount);
        backup.partition->timestamp = backup.timestamp;
        backup.partition->producerStates = backup.producerStates;
    }
    for (const auto& entry : oldOffsets) groups[entry.first].offsets = entry.second;
    producer = std::move(original);
    throw BrokerError(Error::UNKNOWN_SERVER_ERROR, "cannot persist transaction completion");
}

void Broker::endTxn(const std::string& transactionalID, int64_t producerID,
                    int16_t producerEpoch, bool commit, const std::string& username) {
    if (transactionalID.empty()) throw BrokerError(Error::INVALID_REQUEST, "transactional id required");
    std::lock_guard<std::mutex> lock(mutex);
    expireTransactionsLocked();
    ProducerState& producer =
        requireTransactionProducerLocked(transactionalID, producerID, producerEpoch, username);
    if (producer.stage != ProducerState::Stage::ONGOING) throw BrokerError(Error::INVALID_TXN_STATE, "inactive transaction");
    finishTxnLocked(transactionalID, producer, commit);
}

std::map<std::pair<std::string, int32_t>, int16_t> Broker::writeTxnMarkers(
    int64_t producerID, int16_t producerEpoch, int32_t coordinatorEpoch, bool commit,
    const std::vector<std::pair<std::string, std::vector<int32_t>>>& partitions,
    const std::string& username) {
    checkClusterPermission(username);
    std::lock_guard<std::mutex> lock(mutex);
    expireTransactionsLocked();
    // KIP-480 increments the coordinator epoch on every coordinator failover.
    // This single-node broker never fails over, so there is no epoch to
    // check against; any non-negative value is accepted (a negative epoch is
    // malformed) instead of pinning the API to epoch 0, which rejected the
    // markers real coordinators send once their epoch has moved on.
    if (coordinatorEpoch < 0) throw BrokerError(Error::INVALID_TXN_STATE, "invalid coordinator epoch");
    auto producer = producerEpochs.find(producerID);
    if (producer == producerEpochs.end()) throw BrokerError(Error::UNKNOWN_PRODUCER_ID, "unknown producer");
    if (producer->second != producerEpoch) throw BrokerError(Error::INVALID_PRODUCER_EPOCH, "producer epoch mismatch");
    auto state = std::find_if(producerStates.begin(), producerStates.end(), [&](const auto& entry) {
        return entry.second.producerID == producerID;
    });
    if (state == producerStates.end()) throw BrokerError(Error::UNKNOWN_PRODUCER_ID, "unknown producer");
    if (state->second.stage != ProducerState::Stage::ONGOING) {
        throw BrokerError(Error::INVALID_TXN_STATE, "inactive transaction");
    }
    std::set<std::pair<std::string, int32_t>> selected;
    std::map<std::pair<std::string, int32_t>, int16_t> results;
    for (const auto& topic : partitions) {
        for (int32_t partition : topic.second) {
            const auto key = std::make_pair(topic.first, partition);
            if (state->second.partitionOffsets.count(key) == 0 || !selected.insert(key).second) {
                results[key] = Error::INVALID_TXN_STATE;
            } else {
                results[key] = Error::NONE;
            }
        }
    }
    if (std::any_of(results.begin(), results.end(), [](const auto& entry) { return entry.second != Error::NONE; })) {
        return results;
    }
    finishTxnLocked(state->first, state->second, commit, &selected);
    return results;
}

FetchResult Broker::fetch(const std::string& topicName, int32_t partitionID, int64_t offset,
                          int32_t maxBytes, const std::string& username, bool readCommitted,
                          int32_t currentLeaderEpoch) {
    if (maxBytes < 0) return {Error::INVALID_FETCH_SIZE, 0, 0, 0, {}, {}};
    std::lock_guard<std::mutex> lock(mutex);
    expireTransactionsLocked();
    try {
        Topic& topic = requireTopic(topicName, username, false);
        auto found = topic.partitions.find(partitionID);
        if (found == topic.partitions.end()) {
            return {Error::UNKNOWN_TOPIC_OR_PARTITION, -1, -1, -1, {}, {}};
        }
        Partition& partition = found->second;
        // KIP-320 fencing (Fetch v9+): the caller's current leader epoch must
        // match ours before any record is read, so a consumer that followed a
        // stale metadata view is told to refresh instead of silently reading
        // from a leader that is no longer authoritative.
        if (currentLeaderEpoch >= 0 && currentLeaderEpoch != partition.leaderEpoch) {
            return {currentLeaderEpoch > partition.leaderEpoch ? Error::UNKNOWN_LEADER_EPOCH
                                                               : Error::FENCED_LEADER_EPOCH,
                    -1, -1, -1, {}, {}};
        }
        const int64_t logStart = partition.log.logStartOffset();
        const int64_t next = partition.log.nextOffset();
        if (offset < logStart || offset > next) {
            return {Error::OFFSET_OUT_OF_RANGE, next, next, logStart, {}, {}};
        }
        FetchResult result;
        result.highWatermark = next;
        result.lastStableOffset = readCommitted ? lastStableOffsetLocked(topic, partition) : next;
        result.logStartOffset = logStart;
        if (readCommitted) result.abortedTransactions = partition.abortedTransactions;
        // A fetch with maxBytes == 0 returns metadata only (Kafka semantics);
        // the log read below always admits the first record, so the empty case
        // is handled here.
        if (maxBytes == 0) return result;
        std::string error;
        // The log reads from disk at the sparse index position nearest the
        // request, so cost is O(records returned) not O(log length). It also
        // honours the "one record larger than maxBytes is still returned" rule.
        if (partition.log.read(offset, result.lastStableOffset, static_cast<size_t>(maxBytes),
                               result.records, &error) != PartitionLog::Status::OK) {
            return {Error::UNKNOWN_SERVER_ERROR, 0, 0, 0, {}, {}};
        }
        return result;
    } catch (const BrokerError& error) {
        // Error responses carry -1 offsets: a fabricated 0 would look like a
        // real log-start position to the client.
        return {error.code, -1, -1, -1, {}, {}};
    }
}

OffsetResult Broker::listOffsets(const std::string& topicName, int32_t partitionID,
                                 int64_t timestamp, const std::string& username, bool readCommitted,
                                 int32_t currentLeaderEpoch) {
    std::lock_guard<std::mutex> lock(mutex);
    expireTransactionsLocked();
    try {
        Topic& topic = requireTopic(topicName, username, false);
        auto found = topic.partitions.find(partitionID);
        if (found == topic.partitions.end()) {
            return {-1, -1, Error::UNKNOWN_TOPIC_OR_PARTITION, -1};
        }
        Partition& partition = found->second;
        // KIP-320 fencing, same rule as fetch: an epoch newer than ours is
        // UNKNOWN_LEADER_EPOCH, an older one FENCED_LEADER_EPOCH; -1 skips it.
        if (currentLeaderEpoch >= 0 && currentLeaderEpoch != partition.leaderEpoch) {
            return {-1, -1,
                    currentLeaderEpoch > partition.leaderEpoch ? Error::UNKNOWN_LEADER_EPOCH
                                                               : Error::FENCED_LEADER_EPOCH,
                    -1};
        }
        const int32_t epoch = partition.leaderEpoch;
        const int64_t logStart = partition.log.logStartOffset();
        const int64_t next = partition.log.nextOffset();
        const int64_t endOffset = readCommitted ? lastStableOffsetLocked(topic, partition) : next;
        // KIP-405 (-4) is the local log start offset. Without tiered storage
        // the local log is the whole log, so Apache folds it into the earliest
        // branch and both answer logStartOffset with an unknown timestamp.
        if (timestamp == -2 || timestamp == -4) return {logStart, -1, Error::NONE, epoch};
        if (timestamp == -1) return {endOffset, partition.timestamp, Error::NONE, epoch};
        if (timestamp == -3) {
            // MAX_TIMESTAMP (KIP-734): the offset/timestamp of the record
            // carrying the largest timestamp. An empty log has no such record,
            // so Apache returns the "unknown" pair (-1/-1) with error NONE.
            int64_t maxOffset = -1;
            int64_t maxTimestamp = -1;
            std::string maxError;
            if (partition.log.maxTimestampRecord(endOffset, maxOffset, maxTimestamp, &maxError)
                == PartitionLog::Status::OK && maxOffset >= 0) {
                return {maxOffset, maxTimestamp, Error::NONE, epoch};
            }
            return {-1, -1, Error::NONE, epoch};
        }
        int64_t foundOffset = -1;
        std::string error;
        partition.log.offsetForTimestamp(timestamp, endOffset, foundOffset, &error);
        if (foundOffset < 0 || foundOffset >= endOffset) {
            // No record at or after the requested timestamp: Kafka returns -1/-1
            // so offsets_for_times reports None instead of clamping to the end.
            return {-1, -1, Error::NONE, epoch};
        }
        std::vector<Record> batch;
        if (partition.log.read(foundOffset, foundOffset + 1, 1 << 20, batch, &error) ==
                PartitionLog::Status::OK &&
            !batch.empty()) {
            return {batch.front().offset, batch.front().timestamp, Error::NONE, epoch};
        }
        return {-1, -1, Error::NONE, epoch};
    } catch (const BrokerError& error) {
        return {-1, -1, error.code, -1};
    }
}

OffsetResult Broker::deleteRecords(const std::string& topicName, int32_t partitionID,
                                   int64_t beforeOffset, const std::string& username) {
    std::lock_guard<std::mutex> lock(mutex);
    try {
        // DeleteRecords authorizes DELETE on the topic. It must not go through
        // requireTopic(write=true): that path checks WRITE and can auto-create
        // the topic, which would turn a delete against a typo into a new topic.
        checkDeletePermission(topicName, username);
        auto existing = topicMap.find(topicName);
        if (existing == topicMap.end()) {
            return {-1, -1, Error::UNKNOWN_TOPIC_OR_PARTITION};
        }
        Topic& topic = existing->second;
        auto found = topic.partitions.find(partitionID);
        if (found == topic.partitions.end()) {
            return {-1, -1, Error::UNKNOWN_TOPIC_OR_PARTITION};
        }
        Partition& partition = found->second;
        const int64_t target = beforeOffset == -1 ? partition.log.nextOffset() : beforeOffset;
        if (target < partition.log.logStartOffset() || target > partition.log.nextOffset()) {
            return {-1, -1, Error::OFFSET_OUT_OF_RANGE};
        }
        if (target > partition.log.logStartOffset()) {
            std::string error;
            partition.log.deleteBefore(target, &error);
            partition.log.setLogStartOffset(target);
            while (!partition.abortedTransactions.empty() &&
                   partition.abortedTransactions.front().firstOffset < target) {
                partition.abortedTransactions.erase(partition.abortedTransactions.begin());
            }
            // Epochs that end at or before the new log start can no longer be
            // asked about; keep the newest one so a lookup of a trimmed epoch
            // answers with the current log start rather than a deleted offset.
            while (partition.epochStarts.size() > 1 &&
                   std::next(partition.epochStarts.begin())->second <= target) {
                partition.epochStarts.erase(partition.epochStarts.begin());
            }
            dirty = true;
            flushLocked();
        }
        return {partition.log.logStartOffset(), -1, Error::NONE, partition.leaderEpoch};
    } catch (const BrokerError& error) {
        return {-1, -1, error.code};
    }
}

void Broker::createPartitions(const std::string& name, int32_t newCount,
                              const std::string& username, bool validateOnly) {
    checkClusterPermission(username);
    checkWritePermission(name, username);
    std::lock_guard<std::mutex> lock(mutex);
    auto found = topicMap.find(name);
    if (found == topicMap.end()) {
        throw BrokerError(Error::UNKNOWN_TOPIC_OR_PARTITION, "unknown topic");
    }
    const int32_t currentCount = static_cast<int32_t>(found->second.partitions.size());
    if (newCount <= currentCount || static_cast<size_t>(newCount) > MAX_PARTITIONS) {
        throw BrokerError(Error::INVALID_PARTITIONS, "invalid partition count");
    }
    size_t partitionCount = 0;
    for (const auto& entry : topicMap) partitionCount += entry.second.partitions.size();
    if (partitionCount + static_cast<size_t>(newCount - currentCount) > MAX_PARTITIONS) {
        throw BrokerError(Error::UNKNOWN_SERVER_ERROR, "partition limit reached");
    }
    // CreatePartitions has carried validate_only since v0; the flag used to be
    // read and discarded, which silently created partitions on a dry run.
    if (validateOnly) return;
    if (!openNewPartitions(found->second, currentCount, newCount)) {
        throw BrokerError(Error::UNKNOWN_SERVER_ERROR, "cannot create partition log");
    }
    dirty = true;
    if (!flushLocked()) {
        throw BrokerError(Error::UNKNOWN_SERVER_ERROR, "cannot persist partition creation");
    }
}

void Broker::commitOffset(const std::string& group, int32_t generation,
                          const std::string& memberID, const std::string& topic,
                          int32_t partition, int64_t offset, const std::string& username,
                          int32_t leaderEpoch, const std::string& groupInstanceId) {
    if (group.empty()) throw BrokerError(Error::INVALID_GROUP_ID, "empty group id");
    if (offset < -1) throw BrokerError(Error::INVALID_COMMIT_OFFSET_SIZE, "invalid offset");
    checkGroupPermission(group, username, MQTT::Auth::KafkaOperation::GROUP_READ);
    std::lock_guard<std::mutex> lock(mutex);
    try {
        Topic& committedTopic = requireTopic(topic, username, false);
        if (committedTopic.partitions.count(partition) == 0) {
            throw BrokerError(Error::UNKNOWN_TOPIC_OR_PARTITION, "unknown offset partition");
        }
    } catch (const BrokerError& error) {
        throw BrokerError(error.code == Error::UNKNOWN_TOPIC_OR_PARTITION
                              ? Error::UNKNOWN_TOPIC_OR_PARTITION
                              : Error::TOPIC_AUTHORIZATION_FAILED,
                          "offset commit topic is unavailable");
    }
    expireGroupsLocked();
    auto groupFound = groups.find(group);
    if (groupFound == groups.end()) {
        // GroupCoordinator.handleCommitOffsets: a group the coordinator has
        // never seen may only be committed to by a caller that manages its own
        // offset storage (assign() + commit, the admin client), i.e. with
        // generation -1. A generation-tagged commit names a cohort this
        // coordinator never handed a generation to.
        if (generation >= 0) throw BrokerError(Error::ILLEGAL_GENERATION, "unknown group");
        Group created;
        created.state = Group::State::EMPTY;
        groupFound = groups.emplace(group, std::move(created)).first;
    }
    Group& state = groupFound->second;
    // GroupCoordinator.validateOffsetCommit, in its exact order: a dead group
    // is unavailable, an offset-only commit needs an empty group, an identified
    // caller has to be a current member at the current generation, and an
    // anonymous commit to a non-empty group is rejected.
    int16_t validation = Error::NONE;
    if (state.state == Group::State::DEAD) {
        validation = Error::COORDINATOR_NOT_AVAILABLE;
    } else if (generation < 0 && state.members.empty()) {
        validation = Error::NONE;
    } else if (generation >= 0 || !memberID.empty() || !groupInstanceId.empty()) {
        validation = validateCurrentMemberLocked(state, memberID, groupInstanceId);
        if (validation == Error::NONE && state.generation != generation) {
            validation = Error::ILLEGAL_GENERATION;
        }
    } else if (!state.members.empty()) {
        // When the group is non-empty, only members may commit offsets.
        validation = Error::UNKNOWN_MEMBER_ID;
    }
    if (validation != Error::NONE) {
        throw BrokerError(validation, "offset commit rejected by the coordinator");
    }
    // doCommitOffsets: CompletingRebalance is the only live state that refuses
    // a validated commit. PreparingRebalance still accepts one - the consumer
    // learns about the rebalance from its heartbeat response - and the commit
    // counts as a heartbeat, exactly like completeAndScheduleNextHeartbeatExpiration.
    if (state.state == Group::State::COMPLETING_REBALANCE) {
        throw BrokerError(Error::REBALANCE_IN_PROGRESS, "group is completing a rebalance");
    }
    auto committed = state.members.find(memberID);
    if (committed != state.members.end()) {
        committed->second.lastHeartbeat = std::chrono::steady_clock::now();
    }
    const auto originalGroup = groups.find(group);
    const std::optional<Group> originalState = originalGroup == groups.end()
        ? std::nullopt : std::optional<Group>(originalGroup->second);
    if (offset == -1) groups[group].offsets.erase({topic, partition});
    else groups[group].offsets[{topic, partition}] = {offset, leaderEpoch};
    dirty = true;
    if (!flushLocked()) {
        if (originalState) groups[group] = *originalState;
        else groups.erase(group);
        throw BrokerError(Error::UNKNOWN_SERVER_ERROR, "cannot persist offset commit");
    }
}

std::map<std::pair<std::string, int32_t>, OffsetResult>
Broker::fetchOffsets(const std::string& group,
                     const std::vector<std::pair<std::string, int32_t>>& partitions,
                     const std::string& username, bool requireStable) {
    std::map<std::pair<std::string, int32_t>, OffsetResult> result;
    if (group.empty()) {
        for (const auto& partition : partitions) {
            result[partition] = {-1, -1, Error::INVALID_GROUP_ID};
        }
        return result;
    }
    // KafkaApis.handleOffsetFetchRequestFromCoordinator authorizes DESCRIBE on
    // the group - not READ: reading another consumer's progress is a
    // description, not a consumption.
    if (auth && auth->isKafkaForbidden(username, group, MQTT::Auth::KafkaOperation::GROUP_DESCRIBE)) {
        for (const auto& partition : partitions) {
            result[partition] = {-1, -1, Error::GROUP_AUTHORIZATION_FAILED};
        }
        return result;
    }
    std::lock_guard<std::mutex> lock(mutex);
    // KIP-447: test pending and committed offsets under the same lock as EndTxn.
    // A normal OffsetCommit is synchronous here; only transactional writes can
    // be pending. Use their source of truth, including after recovery or rollback.
    std::set<std::pair<std::string, int32_t>> unstable;
    if (requireStable) {
        expireTransactionsLocked(); // a retry must make progress after the producer times out
        for (const auto& entry : producerStates) {
            const auto& producer = entry.second;
            if (!producer.pendingGroups.count(group)) continue;
            auto it = producer.pendingOffsets.lower_bound({group, std::string{}, 0});
            for (; it != producer.pendingOffsets.end() && std::get<0>(it->first) == group; ++it) {
                unstable.emplace(std::get<1>(it->first), std::get<2>(it->first));
            }
        }
    }
    const OffsetResult pending{-1, -1, Error::UNSTABLE_OFFSET_COMMIT, -1};
    auto groupFound = groups.find(group);
    if (partitions.empty()) {
        // fetchAllOffsetsForGroup: when the client asks for "everything", the
        // topics it may not DESCRIBE are silently dropped from the response
        // instead of being reported as errors - a client must not even learn
        // that a denied topic has committed offsets.
        if (groupFound == groups.end()) return result;
        for (const auto& committed : groupFound->second.offsets) {
            if (auth && auth->isKafkaTopicForbidden(username, committed.first.first,
                                                    MQTT::Auth::KafkaTopicOperation::DESCRIBE)) {
                continue;
            }
            result[committed.first] = unstable.count(committed.first) ? pending :
                OffsetResult{committed.second.offset, -1, Error::NONE, committed.second.leaderEpoch};
        }
        return result;
    }
    for (const auto& partition : partitions) {
        try {
            // fetchOffsetsForGroup: the topic filter is DESCRIBE as well, and a
            // named unauthorized topic is answered per partition.
            if (auth && auth->isKafkaTopicForbidden(username, partition.first,
                                                    MQTT::Auth::KafkaTopicOperation::DESCRIBE)) {
                throw BrokerError(Error::TOPIC_AUTHORIZATION_FAILED, "topic describe denied");
            }
            auto topic = topicMap.find(partition.first);
            if (topic == topicMap.end() || topic->second.partitions.find(partition.second) ==
                                              topic->second.partitions.end()) {
                result[partition] = {-1, -1, Error::UNKNOWN_TOPIC_OR_PARTITION};
                continue;
            }
            if (unstable.count(partition)) {
                result[partition] = pending;
                continue;
            }
            int64_t offset = -1;
            int32_t leaderEpoch = -1;
            if (groupFound != groups.end()) {
                auto committed = groupFound->second.offsets.find(partition);
                if (committed != groupFound->second.offsets.end()) {
                    offset = committed->second.offset;
                    leaderEpoch = committed->second.leaderEpoch;
                }
            }
            // A partition with no committed offset (none was ever stored, or a
            // -1 tombstone was committed) reports offset = -1 with error NONE:
            // the consumer then applies its own auto.offset.reset policy.
            // Substituting logStartOffset here would present "earliest" as a
            // real committed position and defeat auto.offset.reset=latest.
            result[partition] = {offset, -1, Error::NONE, leaderEpoch};
        } catch (const BrokerError& error) {
            result[partition] = {-1, -1, error.code};
        }
    }
    return result;
}

int16_t Broker::groupFetchStatus(const std::string& group, const std::string& username) const {
    if (group.empty()) return Error::INVALID_GROUP_ID;
    if (auth && auth->isKafkaForbidden(username, group, MQTT::Auth::KafkaOperation::GROUP_DESCRIBE)) {
        return Error::GROUP_AUTHORIZATION_FAILED;
    }
    return Error::NONE;
}

CoordinatorResult Broker::coordinatorFor(int8_t keyType, const std::string& key,
                                          const std::string& username) const {
    CoordinatorResult result;
    if (keyType == 0) {
        if (auth && auth->isKafkaForbidden(username, key,
                                          MQTT::Auth::KafkaOperation::GROUP_DESCRIBE)) {
            result.error = Error::GROUP_AUTHORIZATION_FAILED;
        }
    } else if (keyType == 1) {
        if (auth && auth->isKafkaForbidden(username, key,
                                          MQTT::Auth::KafkaOperation::TRANSACTIONAL_ID_DESCRIBE)) {
            result.error = Error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED;
        }
    } else {
        // CoordinatorType.forId throws on an id outside {GROUP, TRANSACTION},
        // which KafkaApis turns into UNKNOWN_SERVER_ERROR.
        result.error = Error::UNKNOWN_SERVER_ERROR;
    }
    if (result.error != Error::NONE) return result;  // Node.noNode: -1/""/-1
    result.brokerID = brokerID();
    result.host = advertisedHost();
    result.port = advertisedPort();
    return result;
}

std::string Broker::findCoordinator() const { return host + ":" + std::to_string(port); }

JoinGroupResult Broker::joinGroup(const std::string& group,
                                  const std::string& requestedMemberID,
                                  const std::string& clientID,
                                  const std::string& clientHost,
                                  int32_t sessionTimeout,
                                  int32_t heartbeatInterval,
                                  const std::string& protocolType,
                                  const std::string& protocol,
                                  int32_t rebalanceTimeout,
                                  const std::vector<uint8_t>& metadata,
                                  const std::string& username) {
    return joinGroupWith(group, requestedMemberID, clientID, clientHost, sessionTimeout,
                         heartbeatInterval, protocolType, protocol, rebalanceTimeout,
                         metadata, username, std::chrono::milliseconds(0));
}

JoinGroupResult Broker::joinGroupWith(
    const std::string& group, const std::string& requestedMemberID,
    const std::string& clientID, const std::string& clientHost, int32_t sessionTimeout,
    int32_t heartbeatInterval, const std::string& protocolType, const std::string& protocol,
    int32_t rebalanceTimeout, const std::vector<uint8_t>& metadata,
    const std::string& username, std::chrono::milliseconds delayedJoin,
    const std::string& groupInstanceId, bool requireKnownMemberId,
    const std::vector<std::pair<std::string, std::vector<uint8_t>>>& protocols,
    bool supportSkippingAssignment) {
    checkGroupPermission(group, username, MQTT::Auth::KafkaOperation::GROUP_WRITE);
    if (sessionTimeout < 6000 || sessionTimeout > 1800000 || heartbeatInterval < 1000 ||
        rebalanceTimeout < 0 || rebalanceTimeout > 2147483647) {
        throw BrokerError(Error::INVALID_SESSION_TIMEOUT, "invalid group timeout");
    }
    // The single-protocol overload (and every pre-v6 caller) offers exactly one
    // protocol; the coordinator itself always works on the whole list.
    std::vector<std::pair<std::string, std::vector<uint8_t>>> offered = protocols;
    if (offered.empty() && !protocol.empty()) offered.emplace_back(protocol, metadata);
    std::unique_lock<std::mutex> lock(mutex);
    expireGroupsLocked();
    // A member may only create a group by joining it without a member id. A
    // stale id pointing at a group that has since been deleted is rejected
    // instead of resurrecting the group (getOrMaybeCreateGroup).
    auto found = groups.find(group);
    if (found == groups.end()) {
        if (!requestedMemberID.empty()) {
            throw BrokerError(Error::UNKNOWN_MEMBER_ID, "unknown group");
        }
        found = groups.emplace(group, Group{}).first;
    }
    Group& state = found->second;
    if (!supportsProtocolsLocked(state, protocolType, offered)) {
        throw BrokerError(Error::INCONSISTENT_GROUP_PROTOCOL, "unsupported group protocol");
    }

    const auto now = std::chrono::steady_clock::now();
    std::string memberID = requestedMemberID;
    // KIP-345: a static member is identified across restarts by its instance id,
    // so it can rejoin without a member id and take over the previous mapping.
    std::string replacedMemberID;
    if (!groupInstanceId.empty()) {
        for (const auto& entry : state.members) {
            if (entry.second.groupInstanceId == groupInstanceId) replacedMemberID = entry.first;
        }
        if (!replacedMemberID.empty() && !memberID.empty() && memberID != replacedMemberID) {
            // A different member id claims an instance id another live member
            // owns: reject the impostor rather than silently stealing it.
            throw BrokerError(Error::FENCED_INSTANCE_ID, "instance id is fenced");
        }
        if (memberID.empty()) memberID = clientID + "-" + randomSuffix();
    } else if (memberID.empty()) {
        memberID = clientID + "-" + randomSuffix();
        // KIP-394 (JoinGroup v4+): a dynamic member must first obtain a broker
        // id. Return MEMBER_ID_REQUIRED with the new id without touching the
        // group; the client rejoins with it immediately.
        if (requireKnownMemberId) {
            JoinGroupResult pending;
            pending.error = Error::MEMBER_ID_REQUIRED;
            pending.generation = -1;
            pending.memberID = memberID;
            return pending;
        }
    }

    // KIP-345/KIP-814: a known instance id presenting a fresh member id replaces
    // the old incarnation. The new id inherits the old member's assignment, and
    // while the group is stable an unchanged protocol means no rebalance at all
    // - the leader may then skip running the assignor (SkipAssignment, v9).
    if (!replacedMemberID.empty()) {
        // The leader before the replacement: Apache hands this id back to a
        // pre-v9 client so that the new incarnation does not assume it leads.
        const std::string previousLeader = state.leader;
        GroupMember replacement = state.members.at(replacedMemberID);
        state.members.erase(replacedMemberID);
        if (state.leader == replacedMemberID) state.leader = memberID;
        if (state.assignments) {
            for (auto& assignment : *state.assignments) {
                if (assignment.first == replacedMemberID) assignment.first = memberID;
            }
        }
        replacement.memberID = memberID;
        replacement.clientID = clientID;
        replacement.clientHost = clientHost;
        replacement.groupInstanceId = groupInstanceId;
        replacement.protocols = offered;
        replacement.metadata = offered.empty() ? metadata : offered.front().second;
        replacement.subscriptions.clear();
        if (protocolType == "consumer") {
            replacement.subscriptions = parseSubscriptionTopics(replacement.metadata);
        }
        replacement.sessionTimeout = sessionTimeout;
        replacement.lastHeartbeat = now;
        state.members.emplace(memberID, std::move(replacement));
        if (state.state == Group::State::STABLE && selectProtocolLocked(state) == state.protocol) {
            const bool leader = memberID == state.leader;
            JoinGroupResult result;
            result.generation = state.generation;
            result.memberID = memberID;
            result.protocolType = state.protocolType;
            result.protocol = state.protocol;
            if (supportSkippingAssignment) {
                // KIP-814: the leader is told it still leads and may skip its
                // assignor - the stored assignment already covers the group.
                result.leaderID = state.leader;
                result.skipAssignment = leader;
                if (leader) {
                    for (const auto& entry : state.members) result.members.push_back(entry.second);
                }
            } else {
                // Before v9 the coordinator answered with the *previous* leader
                // id, so a leader that just reconnected does not see its new
                // member id and skips the assignor's trivial reassignment.
                result.leaderID = previousLeader;
            }
            return result;
        }
    }

    auto existing = state.members.find(memberID);
    if (existing != state.members.end() && state.state != Group::State::PREPARING_REBALANCE) {
        // A rejoin that changes nothing is answered from the current generation
        // (MemberMetadata.matches): CompletingRebalance means the member missed
        // the previous response, and a stable follower only needs the group
        // information. A stable leader always forces a rebalance, which is how
        // a consumer asks for a reassignment after a metadata refresh.
        const bool sameProtocols = existing->second.protocols == offered;
        const bool leaderRejoin = memberID == state.leader;
        if (sameProtocols &&
            (state.state == Group::State::COMPLETING_REBALANCE ||
             (state.state == Group::State::STABLE && !leaderRejoin))) {
            existing->second.lastHeartbeat = now;
            JoinGroupResult result;
            result.generation = state.generation;
            result.leaderID = state.leader;
            result.memberID = memberID;
            result.protocolType = state.protocolType;
            result.protocol = state.protocol;
            for (const auto& entry : state.members) result.members.push_back(entry.second);
            return result;
        }
    }

    // Entering a rebalance is what bumps the generation, exactly once: members
    // that join while the group is already PreparingRebalance share it
    // (maybePrepareRebalance -> initNextGeneration).
    if (state.state != Group::State::PREPARING_REBALANCE) {
        ++state.generation;
        state.assignments.reset();
        state.state = Group::State::PREPARING_REBALANCE;
        state.rebalanceStartedAt = now;
    }
    GroupMember member;
    member.memberID = memberID;
    member.clientID = clientID;
    member.clientHost = clientHost;
    member.groupInstanceId = groupInstanceId;
    member.protocols = offered;
    member.metadata = offered.empty() ? metadata : offered.front().second;
    // OffsetDelete needs to know which topics the group is still consuming;
    // the subscription lives in the consumer protocol metadata.
    if (protocolType == "consumer") member.subscriptions = parseSubscriptionTopics(member.metadata);
    member.sessionTimeout = sessionTimeout;
    member.lastHeartbeat = now;
    if (state.members.empty()) {
        state.protocolType = protocolType;
        state.protocol.clear();
    }
    state.members[memberID] = std::move(member);
    state.rebalanceTimeout = rebalanceTimeout;
    // The first member to join leads the group (GroupMetadata.newMemberAdded only
    // sets the leader when there is none). A later member never displaces it -
    // only the leader's departure does.
    if (state.leader.empty() || state.members.find(state.leader) == state.members.end()) {
        state.leader = memberID;
    }
    // Delayed join (the Apache Kafka rebalance semantics): when this member
    // started the rebalance, hold the JoinGroup response for the join window
    // so members that are still rejoining the new generation are included in
    // the member list the leader receives. Without the window every join
    // completes a rebalance on its own - the first member becomes the leader
    // of an empty group and each follower triggers a fresh rebalance, a storm
    // under network jitter. The window is capped by the rebalance timeout so
    // an idle group does not sit in rebalancing forever.
    if (delayedJoin > std::chrono::milliseconds(0)) {
        const auto startedAt = state.rebalanceStartedAt;
        const auto deadline = startedAt + std::min(delayedJoin, std::chrono::milliseconds(rebalanceTimeout));
        while (std::chrono::steady_clock::now() < deadline) {
            // Re-check membership under the lock: a member may expire mid-wait
            // (shrinking the list) or new members may arrive (restarting the
            // window through their own membershipChanged branch).
            groupChanged.wait_until(lock, deadline);
            expireGroupsLocked();
            if (state.members.find(memberID) == state.members.end()) {
                throw BrokerError(Error::UNKNOWN_MEMBER_ID, "member expired during rebalance");
            }
            if (state.rebalanceStartedAt != startedAt) break;
        }
    }
    // The member list is frozen: select the protocol the group will run with and
    // pin every member's metadata to that protocol, which is what the leader
    // gets handed and what DescribeGroups reports.
    state.protocol = selectProtocolLocked(state);
    for (auto& entry : state.members) {
        for (const auto& candidate : entry.second.protocols) {
            if (candidate.first == state.protocol) {
                entry.second.metadata = candidate.second;
                break;
            }
        }
    }
    JoinGroupResult result;
    result.generation = state.generation;
    result.leaderID = state.leader;
    result.memberID = memberID;
    result.protocolType = state.protocolType;
    result.protocol = state.protocol;
    for (const auto& entry : state.members) result.members.push_back(entry.second);
    state.state = Group::State::COMPLETING_REBALANCE;
    groupChanged.notify_all();
    return result;
}

void Broker::expireGroupsLocked() {
    const auto now = std::chrono::steady_clock::now();
    for (auto& entry : groups) {
        Group& group = entry.second;
        bool expired = false;
        for (auto member = group.members.begin(); member != group.members.end();) {
            if (now - member->second.lastHeartbeat > std::chrono::milliseconds(member->second.sessionTimeout)) {
                member = group.members.erase(member);
                expired = true;
            } else {
                ++member;
            }
        }
        if (!expired) continue;
        // Losing a member starts one rebalance: the generation moves exactly
        // once, and a group that empties out keeps no protocol to run.
        if (group.members.empty()) {
            if (group.state != Group::State::EMPTY) {
                group.state = Group::State::EMPTY;
                ++group.generation;
                group.leader.clear();
                group.protocol.clear();
                group.assignments.reset();
            }
            continue;
        }
        // GroupMetadata.remove hands leadership to whoever is left when the
        // leader expires. Apache takes the head of its hash map; the smallest
        // member id makes the same input always pick the same leader.
        if (group.members.find(group.leader) == group.members.end()) {
            group.leader = group.members.begin()->first;
            for (const auto& entry : group.members) {
                if (entry.first < group.leader) group.leader = entry.first;
            }
        }
        if (group.state != Group::State::PREPARING_REBALANCE) {
            group.state = Group::State::PREPARING_REBALANCE;
            group.assignments.reset();
            group.rebalanceStartedAt = now;
            ++group.generation;
        }
    }
}

int16_t Broker::validateCurrentMemberLocked(const Group& state, const std::string& memberID,
                                           const std::string& groupInstanceId) const {
    if (!groupInstanceId.empty()) {
        std::string mapped;
        for (const auto& entry : state.members) {
            if (entry.second.groupInstanceId == groupInstanceId) {
                mapped = entry.first;
                break;
            }
        }
        if (mapped.empty()) return Error::UNKNOWN_MEMBER_ID;
        if (mapped != memberID) return Error::FENCED_INSTANCE_ID;
        return Error::NONE;
    }
    return state.members.count(memberID) != 0 ? Error::NONE : Error::UNKNOWN_MEMBER_ID;
}

std::set<std::string> Broker::commonProtocolsLocked(const Group& state) const {
    // Count how many members offer each protocol: a candidate is one every
    // member offers (GroupMetadata.candidateProtocols).
    std::map<std::string, size_t> counts;
    for (const auto& entry : state.members) {
        // MemberMetadata.plainProtocolSet collapses duplicates, so a member that
        // lists a protocol twice still counts once.
        std::set<std::string> seen;
        for (const auto& protocol : entry.second.protocols) {
            if (seen.insert(protocol.first).second) ++counts[protocol.first];
        }
    }
    std::set<std::string> common;
    for (const auto& entry : counts) {
        if (entry.second == state.members.size()) common.insert(entry.first);
    }
    return common;
}

bool Broker::supportsProtocolsLocked(
    const Group& state, const std::string& protocolType,
    const std::vector<std::pair<std::string, std::vector<uint8_t>>>& protocols) const {
    // An empty group has no protocol to intersect with yet, so any non-empty
    // type and protocol list starts it.
    if (state.members.empty()) return !protocolType.empty() && !protocols.empty();
    if (state.protocolType != protocolType) return false;
    const std::set<std::string> common = commonProtocolsLocked(state);
    for (const auto& protocol : protocols) {
        if (common.count(protocol.first) != 0) return true;
    }
    return false;
}

std::string Broker::selectProtocolLocked(const Group& state) const {
    const std::set<std::string> candidates = commonProtocolsLocked(state);
    if (candidates.empty()) {
        throw BrokerError(Error::INCONSISTENT_GROUP_PROTOCOL,
                          "no protocol is supported by every member");
    }
    // Each member votes for its most preferred candidate and the winner is the
    // one with the most votes. Apache breaks ties by hash iteration order; a
    // sorted map makes the same input always produce the same protocol.
    std::map<std::string, size_t> votes;
    for (const auto& entry : state.members) {
        for (const auto& protocol : entry.second.protocols) {
            if (candidates.count(protocol.first) == 0) continue;
            ++votes[protocol.first];
            break;
        }
    }
    std::string selected;
    size_t best = 0;
    for (const auto& entry : votes) {
        if (entry.second > best) {
            selected = entry.first;
            best = entry.second;
        }
    }
    return selected;
}

void Broker::heartbeatGroup(const std::string& group, const std::string& memberID,
                            int32_t generation, const std::string& username,
                            const std::string& groupInstanceId) {
    checkGroupPermission(group, username, MQTT::Auth::KafkaOperation::GROUP_WRITE);
    std::lock_guard<std::mutex> lock(mutex);
    expireGroupsLocked();
    auto found = groups.find(group);
    if (found == groups.end()) throw BrokerError(Error::UNKNOWN_MEMBER_ID, "unknown group");
    Group& state = found->second;
    // KIP-345: the instance id is what identifies a static incarnation, so an
    // unknown one is an unknown member and a live one that belongs to another
    // member id fences this caller.
    const int16_t memberError = validateCurrentMemberLocked(state, memberID, groupInstanceId);
    if (memberError == Error::FENCED_INSTANCE_ID) {
        throw BrokerError(memberError, "instance id is fenced");
    }
    if (memberError != Error::NONE) throw BrokerError(memberError, "unknown member");
    if (generation != state.generation) throw BrokerError(Error::ILLEGAL_GENERATION, "illegal generation");
    if (state.state == Group::State::PREPARING_REBALANCE) {
        throw BrokerError(Error::REBALANCE_IN_PROGRESS, "group is rebalancing");
    }
    state.members.at(memberID).lastHeartbeat = std::chrono::steady_clock::now();
}

void Broker::leaveGroup(const std::string& group, const std::string& memberID,
                        const std::string& username) {
    leaveGroupMembers(group, {{memberID, {}}}, username);
}

std::vector<LeaveMemberResult> Broker::leaveGroupMembers(
    const std::string& group,
    const std::vector<std::pair<std::string, std::string>>& members,
    const std::string& username) {
    checkGroupPermission(group, username, MQTT::Auth::KafkaOperation::GROUP_WRITE);
    std::lock_guard<std::mutex> lock(mutex);
    std::vector<LeaveMemberResult> results;
    results.reserve(members.size());
    auto found = groups.find(group);
    if (found == groups.end()) {
        // Kafka's coordinator rejects a leave for an unknown group at the
        // top level (UnknownMemberIdException) instead of per-member errors.
        throw BrokerError(Error::UNKNOWN_MEMBER_ID, "unknown group");
    }
    Group& state = found->second;
    bool removedAny = false;
    for (const auto& identity : members) {
        const std::string& memberID = identity.first;
        const std::string& instanceID = identity.second;
        LeaveMemberResult result;
        result.memberID = memberID;
        result.groupInstanceId = instanceID;
        std::string target = memberID;
        if (!instanceID.empty()) {
            // A static member can be removed administratively by instance id
            // alone; with a member id present both must agree.
            std::string mapped;
            for (const auto& entry : state.members) {
                if (entry.second.groupInstanceId == instanceID) mapped = entry.first;
            }
            if (mapped.empty()) {
                result.error = Error::UNKNOWN_MEMBER_ID;
                results.push_back(result);
                continue;
            }
            if (!memberID.empty() && memberID != mapped) {
                result.error = Error::FENCED_INSTANCE_ID;
                results.push_back(result);
                continue;
            }
            target = mapped;
        }
        auto member = state.members.find(target);
        if (member == state.members.end()) {
            result.error = Error::UNKNOWN_MEMBER_ID;
            results.push_back(result);
            continue;
        }
        state.members.erase(member);
        if (state.leader == target) state.leader.clear();
        removedAny = true;
        results.push_back(result);
    }
    if (removedAny) {
        if (state.members.empty()) {
            state.state = Group::State::EMPTY;
            state.leader.clear();
            state.assignments.reset();
        } else {
            state.state = Group::State::PREPARING_REBALANCE;
            state.assignments.reset();
        }
        ++state.generation;
        groupChanged.notify_all();
    }
    return results;
}

int32_t Broker::groupAuthorizedOperations(const std::string& group,
                                         const std::string& username) const {
    // AclOperation bit positions: READ=3, WRITE=4, DELETE=6, DESCRIBE=8. Groups
    // support exactly these four, matching KafkaApis.
    struct Op {
        MQTT::Auth::KafkaOperation operation;
        int32_t bit;
    };
    static const Op ops[] = {
        {MQTT::Auth::KafkaOperation::GROUP_READ, 1 << 3},
        {MQTT::Auth::KafkaOperation::GROUP_WRITE, 1 << 4},
        {MQTT::Auth::KafkaOperation::GROUP_DELETE, 1 << 6},
        {MQTT::Auth::KafkaOperation::GROUP_DESCRIBE, 1 << 8},
    };
    int32_t mask = 0;
    for (const Op& op : ops) {
        if (!auth || !auth->isKafkaForbidden(username, group, op.operation)) mask |= op.bit;
    }
    return mask;
}

void Broker::expireTransactionsLocked() {
    const int64_t now = nowMillis();
    for (auto& entry : producerStates) {
        ProducerState& producer = entry.second;
        if (producer.stage == ProducerState::Stage::ONGOING && producer.transactionTimeoutMs > 0 &&
            now - producer.transactionStartedAt > producer.transactionTimeoutMs) {
            try {
                finishTxnLocked(entry.first, producer, false);
            } catch (const BrokerError& error) {
                MQTT::logError("cannot expire Kafka transaction %s: %s", entry.first.c_str(), error.what());
            }
        }
    }
}

SyncGroupResult Broker::syncGroup(
    const std::string& group, const std::string& memberID, int32_t generation,
    std::vector<std::pair<std::string, std::vector<uint8_t>>> groupAssignments,
    const std::string& username, const std::string& groupInstanceId,
    const std::string& protocolType, const std::string& protocolName) {
    // KafkaApis authorizes SyncGroup as READ on the group, which is what the
    // GROUP_WRITE alias maps to in the ACL store.
    checkGroupPermission(group, username, MQTT::Auth::KafkaOperation::GROUP_WRITE);
    std::unique_lock<std::mutex> lock(mutex);
    expireGroupsLocked();
    auto found = groups.find(group);
    if (found == groups.end()) throw BrokerError(Error::UNKNOWN_MEMBER_ID, "unknown group");
    Group& state = found->second;
    // GroupCoordinator.validateSyncGroup orders the checks exactly like this:
    // membership first, then the generation, then the KIP-559 protocol echo.
    const int16_t memberError = validateCurrentMemberLocked(state, memberID, groupInstanceId);
    if (memberError == Error::FENCED_INSTANCE_ID) {
        throw BrokerError(memberError, "instance id is fenced");
    }
    if (memberError != Error::NONE) throw BrokerError(memberError, "unknown member");
    if (generation != state.generation) throw BrokerError(Error::ILLEGAL_GENERATION, "illegal generation");
    if (!protocolType.empty() && protocolType != state.protocolType) {
        throw BrokerError(Error::INCONSISTENT_GROUP_PROTOCOL, "protocol type does not match the group");
    }
    if (!protocolName.empty() && protocolName != state.protocol) {
        throw BrokerError(Error::INCONSISTENT_GROUP_PROTOCOL, "protocol name does not match the group");
    }
    if (state.state == Group::State::PREPARING_REBALANCE) {
        throw BrokerError(Error::REBALANCE_IN_PROGRESS, "group is rebalancing");
    }
    SyncGroupResult result;
    result.protocolType = state.protocolType;
    result.protocolName = state.protocol;
    result.protocolKnown = true;
    if (state.state == Group::State::STABLE) {
        // Apache's Stable branch: a re-sync only hands the stored assignment
        // back. The body of the request is ignored, so a leader that resends
        // an assignment cannot rewrite a completed generation.
        if (state.assignments) {
            for (const auto& assignment : *state.assignments) {
                if (assignment.first == memberID) result.assignment = assignment.second;
            }
        }
        if (result.assignment.empty()) result.assignment = emptyAssignment();
        return result;
    }
    if (memberID == state.leader) {
        // Apache builds a Map from the request (last id wins) and then fills
        // every member the leader forgot with an empty assignment, warning
        // instead of failing the group. The stored bytes stay an opaque blob;
        // only a payload this broker could never hand back (a malformed
        // consumer assignment) is rejected.
        std::map<std::string, std::vector<uint8_t>> byMember;
        for (auto& entry : groupAssignments) {
            if (state.members.count(entry.first) == 0) continue;
            validateMemberAssignment(entry.second);
            byMember[entry.first] = std::move(entry.second);
        }
        for (const auto& member : state.members) {
            if (byMember.emplace(member.first, emptyAssignment()).second) {
                MQTT::logWarn("setting an empty assignment for member %s of group %s in generation %d",
                              member.first.c_str(), group.c_str(), state.generation);
            }
        }
        state.assignments.emplace();
        state.assignments->assign(byMember.begin(), byMember.end());
        state.state = Group::State::STABLE;
        groupChanged.notify_all();
        result.assignment = byMember.at(memberID);
        return result;
    }
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(state.members.at(memberID).sessionTimeout);
    while (!state.assignments && std::chrono::steady_clock::now() < deadline) {
        groupChanged.wait_for(lock, std::chrono::milliseconds(100));
        expireGroupsLocked();
        if (state.members.find(memberID) == state.members.end()) {
            throw BrokerError(Error::UNKNOWN_MEMBER_ID, "member expired");
        }
        if (state.generation != generation) throw BrokerError(Error::ILLEGAL_GENERATION, "generation changed");
    }
    if (!state.assignments) throw BrokerError(Error::REBALANCE_IN_PROGRESS, "leader did not sync");
    state.state = Group::State::STABLE;
    for (const auto& assignment : *state.assignments) {
        if (assignment.first == memberID) result.assignment = assignment.second;
    }
    if (result.assignment.empty()) result.assignment = emptyAssignment();
    return result;
}

std::vector<uint8_t> Broker::memberAssignment(const std::string& group,
                                              const std::string& memberID,
                                              int32_t generation) {
    std::lock_guard<std::mutex> lock(mutex);
    auto found = groups.find(group);
    if (found == groups.end()) throw BrokerError(Error::UNKNOWN_MEMBER_ID, "unknown group");
    Group& state = found->second;
    if (state.generation != generation) throw BrokerError(Error::ILLEGAL_GENERATION, "illegal generation");
    if (!state.assignments) return emptyAssignment();
    for (const auto& assignment : *state.assignments) {
        if (assignment.first == memberID) return assignment.second;
    }
    return emptyAssignment();
}

std::vector<GroupDescription> Broker::describeGroups(const std::vector<std::string>& requested,
                                                      const std::string& username) {
    std::lock_guard<std::mutex> lock(mutex);
    expireGroupsLocked();
    std::vector<GroupDescription> result;
    auto denied = [&](const std::string& name) {
        return auth && auth->isKafkaForbidden(username, name, MQTT::Auth::KafkaOperation::GROUP_DESCRIBE);
    };
    auto append = [&](const std::string& name, const Group& group) {
        if (denied(name)) return;
        GroupDescription description;
        description.groupID = name;
        switch (group.state) {
        case Group::State::EMPTY: description.state = "Empty"; break;
        case Group::State::PREPARING_REBALANCE: description.state = "PreparingRebalance"; break;
        case Group::State::COMPLETING_REBALANCE: description.state = "CompletingRebalance"; break;
        case Group::State::STABLE: description.state = "Stable"; break;
        case Group::State::DEAD: description.state = "Dead"; break;
        }
        description.protocolType = group.protocolType;
        description.protocol = group.protocol;
        description.generation = group.generation;
        for (const auto& entry : group.members) description.members.push_back(entry.second);
        result.push_back(std::move(description));
    };
    if (requested.empty()) {
        for (const auto& entry : groups) append(entry.first, entry.second);
    } else {
        for (const std::string& name : requested) {
            auto found = groups.find(name);
            if (denied(name)) {
                result.push_back({name, "Dead", {}, {}, 0, {}, Error::GROUP_AUTHORIZATION_FAILED});
            } else if (found == groups.end()) {
                result.push_back({name, "Dead", {}, {}, 0, {}});
            } else {
                append(name, found->second);
            }
        }
    }
    return result;
}

std::map<std::string, int16_t> Broker::deleteGroups(const std::vector<std::string>& requested,
                                                    const std::string& username) {
    std::lock_guard<std::mutex> lock(mutex);
    expireGroupsLocked();
    std::map<std::string, int16_t> result;
    for (const std::string& name : requested) {
        if (result.count(name) != 0) continue;
        if (name.empty()) {
            result[name] = Error::INVALID_GROUP_ID;
            continue;
        }
        if (auth && auth->isKafkaForbidden(username, name,
                                           MQTT::Auth::KafkaOperation::GROUP_DELETE)) {
            result[name] = Error::GROUP_AUTHORIZATION_FAILED;
            continue;
        }
        auto found = groups.find(name);
        if (found == groups.end()) {
            result[name] = Error::GROUP_ID_NOT_FOUND;
            continue;
        }
        // Kafka refuses to delete a group that still has live members: the
        // coordinator expects them to leave (or to be expired) first. A group
        // left behind by offset commits alone is empty and therefore deletable.
        if (!found->second.members.empty()) {
            result[name] = Error::NON_EMPTY_GROUP;
            continue;
        }
        groups.erase(found);
        // Offsets staged by an open transaction belong to the group that is
        // being removed; dropping them keeps EndTxn from resurrecting it (it
        // rejects commits for unknown groups).
        for (auto& producerEntry : producerStates) {
            ProducerState& producer = producerEntry.second;
            producer.pendingGroups.erase(name);
            for (auto it = producer.pendingOffsets.begin(); it != producer.pendingOffsets.end();) {
                if (std::get<0>(it->first) == name) it = producer.pendingOffsets.erase(it);
                else ++it;
            }
        }
        dirty = true;
        result[name] = Error::NONE;
    }
    return result;
}

Broker::OffsetDeleteResult Broker::deleteGroupOffsets(
        const std::string& group,
        const std::vector<std::pair<std::string, int32_t>>& partitions,
        const std::string& username) {
    OffsetDeleteResult result;
    if (group.empty()) {
        result.error = Error::INVALID_GROUP_ID;
        return result;
    }
    std::lock_guard<std::mutex> lock(mutex);
    expireGroupsLocked();
    if (auth && auth->isKafkaForbidden(username, group, MQTT::Auth::KafkaOperation::GROUP_DELETE)) {
        result.error = Error::GROUP_AUTHORIZATION_FAILED;
        return result;
    }
    // Topic-level refusals are answered before the coordinator runs, and they
    // stay in the response even when a group-level error follows (Kafka merges
    // the two halves the same way).
    std::vector<std::pair<std::string, int32_t>> eligible;
    for (const auto& partition : partitions) {
        auto topic = topicMap.find(partition.first);
        if (topic == topicMap.end() ||
            topic->second.partitions.find(partition.second) == topic->second.partitions.end()) {
            result.partitions[partition] = Error::UNKNOWN_TOPIC_OR_PARTITION;
            continue;
        }
        // KafkaApis.handleOffsetDeleteRequest filters the topics the caller may
        // not READ - a topic filter, not a group one.
        if (auth && auth->isKafkaTopicForbidden(username, partition.first,
                                                MQTT::Auth::KafkaTopicOperation::READ)) {
            result.partitions[partition] = Error::TOPIC_AUTHORIZATION_FAILED;
            continue;
        }
        eligible.push_back(partition);
    }

    auto found = groups.find(group);
    if (found == groups.end()) {
        result.error = Error::GROUP_ID_NOT_FOUND;
        return result;
    }
    Group& state = found->second;
    std::vector<std::pair<std::string, int32_t>> deletable;
    if (state.members.empty()) {
        deletable = std::move(eligible);
    } else if (state.protocolType == "consumer") {
        // A live consumer group may not lose the offsets of a topic it is
        // still subscribed to, but offsets of topics it dropped from its
        // subscription are fair game.
        for (const auto& partition : eligible) {
            bool subscribed = false;
            for (const auto& member : state.members) {
                if (std::find(member.second.subscriptions.begin(),
                              member.second.subscriptions.end(),
                              partition.first) != member.second.subscriptions.end()) {
                    subscribed = true;
                    break;
                }
            }
            if (subscribed) result.partitions[partition] = Error::GROUP_SUBSCRIBED_TO_TOPIC;
            else deletable.push_back(partition);
        }
    } else {
        result.error = Error::NON_EMPTY_GROUP;
        return result;
    }

    for (const auto& partition : deletable) {
        state.offsets.erase(partition);
        result.partitions[partition] = Error::NONE;
    }
    if (!deletable.empty()) {
        dirty = true;
        if (!flushLocked()) {
            // The offsets are already gone from memory; report the failure so
            // the client retries instead of assuming the deletion stuck.
            result.error = Error::UNKNOWN_SERVER_ERROR;
            result.partitions.clear();
        }
    }
    return result;
}

bool Broker::flush() {
    std::lock_guard<std::mutex> lock(mutex);
    return flushLocked(true);
}

bool Broker::flushLocked(bool forceCompaction) {
    if (stateFile.empty()) {
        dirty = false;
        return true;
    }
    // Compact `cleanup.policy=compact` topics before syncing: compaction only
    // removes records superseded by a newer one, so running it ahead of the
    // flush can never make a crash lose live data. The hot path throttles the
    // cleaner like Kafka's background cleaner; an explicit flush (shutdown)
    // forces it.
    constexpr int64_t COMPACTION_INTERVAL_MS = 500;
    const int64_t now = nowMillis();
    for (auto& topicEntry : topicMap) {
        if (!topicCompacts(topicEntry.second.configs)) continue;
        const int64_t deleteRetentionMs = configInteger(topicEntry.second.configs,
                                                        "delete.retention.ms",
                                                        24LL * 60 * 60 * 1000);
        for (auto& partitionEntry : topicEntry.second.partitions) {
            Partition& partition = partitionEntry.second;
            if (!forceCompaction &&
                (now - partition.lastCompactionMs) < COMPACTION_INTERVAL_MS) {
                continue;
            }
            partition.lastCompactionMs = now;
            std::string error;
            if (partition.log.compact(deleteRetentionMs, &error) != PartitionLog::Status::OK) {
                MQTT::logError("cannot compact Kafka log %s-%d: %s", topicEntry.first.c_str(),
                               partitionEntry.first, error.c_str());
            }
        }
    }
    // The partition logs are the durable record store, so they are synced first;
    // the metadata snapshot that follows is the authority on how much of each
    // log is committed. A crash between the two leaves uncommitted log tails,
    // which `PartitionLog::open` discards on the next start.
    for (auto& topicEntry : topicMap) {
        for (auto& partitionEntry : topicEntry.second.partitions) {
            std::string error;
            if (partitionEntry.second.log.sync(&error) != PartitionLog::Status::OK) {
                MQTT::logError("cannot sync Kafka log %s-%d: %s", topicEntry.first.c_str(),
                               partitionEntry.first, error.c_str());
                return false;
            }
        }
    }
    // `flushLocked` splits persistence exactly as Kafka does: the logs are the
    // authority, and the offset checkpoint (logStart/next/timestamp) is rewritten
    // cheaply and in place on every flush, while the heavier snapshot — which
    // also carries group offsets, transaction state and topic configuration — is
    // only rewritten when something other than the offsets changed. `dirty` alone
    // cannot express that, so a fingerprint of the state half gates the rewrite.
    const uint32_t fingerprint = stateFingerprint();
    const bool rewriteSnapshot = !statePersisted || fingerprint != lastStateFingerprint;
    if (!writeOffsetCheckpoint(stateFile + ".offset")) return false;
    if (rewriteSnapshot) {
        bool directorySynced = false;
        try {
            directorySynced = writeSnapshot(stateFile);
        } catch (const std::exception& error) {
            MQTT::logError("cannot persist Kafka state: %s", error.what());
            return false;
        }
        statePersisted = true;
        lastStateFingerprint = fingerprint;
        if (!directorySynced) {
            MQTT::logError("Kafka state replaced but parent-directory fsync failed");
        }
    }
    dirty = false;
    return true;
}

std::string Broker::recordLogPath() const {
    return stateFile + ".log";
}

std::string Broker::logRoot() const {
    if (stateFile.empty()) {
        // Persistence disabled: the logs still need a backing directory, so use
        // a per-process scratch root. Nothing is expected to survive a restart.
        return "/tmp/flowmq-kafka-" + std::to_string(::getpid());
    }
    return stateFile + ".d";
}

int64_t Broker::logSegmentBytes() const {
    return 1024LL * 1024 * 1024;
}

int64_t Broker::topicSegmentBytes(const Topic& topic) const {
    const int64_t configured = configInteger(topic.configs, "segment.bytes", -1);
    return configured >= 1024 ? configured : logSegmentBytes();
}

bool Broker::openNewPartitions(Topic& topic, int32_t first, int32_t end) {
    for (int32_t id = first; id < end; ++id) {
        Partition& partition = topic.partitions[id];
        std::string error;
        if (partition.log.open(logRoot(), topic.name, id, 0, 0, topicSegmentBytes(topic),
                               &error) != PartitionLog::Status::OK) {
            MQTT::logError("cannot open Kafka log %s-%d: %s", topic.name.c_str(), id,
                           error.c_str());
            return false;
        }
    }
    return true;
}

void Broker::removeTopicLogs(Topic& topic) {
    for (auto& entry : topic.partitions) entry.second.log.removeAll(nullptr);
}

EpochEndOffset Broker::lastOffsetForLeaderEpoch(const std::string& topicName, int32_t partitionID,
                                                int32_t currentLeaderEpoch, int32_t leaderEpoch,
                                                const std::string& username) {
    std::lock_guard<std::mutex> lock(mutex);
    expireTransactionsLocked();
    try {
        Topic& topic = requireTopic(topicName, username, false);
        auto found = topic.partitions.find(partitionID);
        if (found == topic.partitions.end()) {
            return {Error::UNKNOWN_TOPIC_OR_PARTITION, -1, -1};
        }
        Partition& partition = found->second;
        // KIP-320 fencing compares the caller's idea of the current epoch with
        // ours before the cache is consulted: newer means the caller is ahead of
        // this broker, older means the caller is stale.
        if (currentLeaderEpoch >= 0) {
            if (currentLeaderEpoch > partition.leaderEpoch) {
                return {Error::UNKNOWN_LEADER_EPOCH, -1, -1};
            }
            if (currentLeaderEpoch < partition.leaderEpoch) {
                return {Error::FENCED_LEADER_EPOCH, -1, -1};
            }
        }
        const int64_t logEnd = partition.log.nextOffset();
        if (leaderEpoch > partition.leaderEpoch) {
            // The requested epoch is newer than anything this broker has seen:
            // undefined offset, but not an error (the client retries after
            // refreshing metadata).
            return {Error::NONE, leaderEpoch, -1};
        }
        if (leaderEpoch == partition.leaderEpoch) {
            return {Error::NONE, leaderEpoch, logEnd};
        }
        // An older epoch ends where the next recorded epoch begins. If the
        // requested epoch predates every cached entry, the first cached start
        // offset is the closest answer Kafka gives.
        auto next = partition.epochStarts.upper_bound(leaderEpoch);
        if (next == partition.epochStarts.end()) {
            return {Error::NONE, leaderEpoch, logEnd};
        }
        return {Error::NONE, leaderEpoch, next->second};
    } catch (const BrokerError& error) {
        return {error.code, -1, -1};
    }
}

std::vector<TransactionSummary> Broker::listTransactions(
    const std::vector<std::string>& stateFilters,
    const std::vector<int64_t>& producerIDFilters,
    int64_t durationFilterMs,
    std::vector<std::string>& unknownStateFilters,
    const std::string& username) const {
    std::lock_guard<std::mutex> lock(mutex);
    std::vector<TransactionSummary> result;
    for (const std::string& filter : stateFilters) {
        if (!isKnownTransactionState(filter)) unknownStateFilters.push_back(filter);
    }
    const int64_t now = nowMillis();
    auto matches = [&](const TransactionSummary& summary, int64_t startedAt) {
        if (!stateFilters.empty() &&
            std::find(stateFilters.begin(), stateFilters.end(), summary.state) == stateFilters.end()) {
            return false;
        }
        if (!producerIDFilters.empty() &&
            std::find(producerIDFilters.begin(), producerIDFilters.end(), summary.producerID) ==
                producerIDFilters.end()) {
            return false;
        }
        // Kafka's shouldInclude drops a transaction whose start is at most
        // durationFilterMs in the past, i.e. it keeps only transactions that
        // have been open for longer than the filter. An ongoing transaction in
        // a completed state carries startedAt == 0, so `now - 0` is always
        // larger and those entries stay regardless of the filter.
        if (durationFilterMs >= 0 && (now - startedAt) <= durationFilterMs) return false;
        return true;
    };
    // producerStates is keyed by transactional id, so the output is sorted by
    // id without an extra pass.
    for (const auto& entry : producerStates) {
        const ProducerState& producer = entry.second;
        if (!producer.transactional) continue;
        if (auth && auth->isKafkaForbidden(username, entry.first,
                                           MQTT::Auth::KafkaOperation::TRANSACTIONAL_ID_DESCRIBE)) {
            continue;
        }
        TransactionSummary summary;
        summary.transactionalID = entry.first;
        summary.producerID = producer.producerID;
        summary.state = producer.stage == ProducerState::Stage::ONGOING ? "Ongoing" : "Empty";
        if (matches(summary, producer.stage == ProducerState::Stage::ONGOING
                                 ? producer.transactionStartedAt
                                 : 0)) {
            result.push_back(std::move(summary));
        }
    }
    return result;
}

TransactionDescription Broker::describeTransaction(const std::string& transactionalID,
                                                   const std::string& username) const {
    std::lock_guard<std::mutex> lock(mutex);
    TransactionDescription description;
    description.transactionalID = transactionalID;
    if (auth && auth->isKafkaForbidden(username, transactionalID,
                                       MQTT::Auth::KafkaOperation::TRANSACTIONAL_ID_DESCRIBE)) {
        description.error = Error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED;
        return description;
    }
    auto found = producerStates.find(transactionalID);
    if (found == producerStates.end() || !found->second.transactional) {
        description.error = Error::TRANSACTIONAL_ID_NOT_FOUND;
        return description;
    }
    const ProducerState& producer = found->second;
    const bool ongoing = producer.stage == ProducerState::Stage::ONGOING;
    description.state = ongoing ? "Ongoing" : "Empty";
    description.producerID = producer.producerID;
    description.producerEpoch = producer.producerEpoch;
    description.transactionTimeoutMs = producer.transactionTimeoutMs;
    description.transactionStartTimeMs = ongoing ? producer.transactionStartedAt : -1;
    if (ongoing) {
        // A partition belongs to the transaction once AddPartitionsToTxn enrolled
        // it or once it actually received a record, whichever happened first.
        std::map<std::string, std::set<int32_t>> partitions;
        for (const auto& added : producer.addedPartitions) partitions[added.first].insert(added.second);
        for (const auto& written : producer.partitionOffsets) {
            partitions[written.first.first].insert(written.first.second);
        }
        for (const auto& topic : partitions) {
            description.topics[topic.first] =
                std::vector<int32_t>(topic.second.begin(), topic.second.end());
        }
    }
    return description;
}

//! Kafka keeps the last five producer states per partition; older ones are
//! evicted so a long-lived log cannot grow the map without bound.
constexpr size_t MAX_PRODUCER_STATES_PER_PARTITION = 5;

void Broker::noteProducerRecordLocked(Partition& partition, const Record& record) {
    if (record.producerID < 0) return;
    auto& states = partition.producerStates;
    auto found = states.find(record.producerID);
    if (found == states.end()) {
        if (states.size() >= MAX_PRODUCER_STATES_PER_PARTITION) {
            auto oldest = states.begin();
            for (auto candidate = states.begin(); candidate != states.end(); ++candidate) {
                if (candidate->second.lastOffset < oldest->second.lastOffset) oldest = candidate;
            }
            states.erase(oldest);
        }
        found = states.emplace(record.producerID, PartitionProducerState{}).first;
        found->second.producerID = record.producerID;
    }
    PartitionProducerState& state = found->second;
    state.producerEpoch = record.producerEpoch;
    state.lastTimestamp = record.timestamp;
    state.lastOffset = record.offset;
    if (record.control) {
        // A commit/abort marker closes the transaction it belongs to; the
        // sequence stays as the last data record left it.
        state.currentTxnStartOffset = -1;
        return;
    }
    state.lastSequence = record.sequence;
    if (!record.transactional) {
        state.currentTxnStartOffset = -1;
    } else if (state.currentTxnStartOffset < 0) {
        // First record of this transaction on this partition.
        state.currentTxnStartOffset = record.offset;
    }
}

void Broker::loadProducerStatesLocked(Partition& partition) {
    if (partition.producerStatesLoaded) return;
    // One attempt is enough: a corrupt log is reported by reads, and retrying
    // here would just rescan on every call.
    partition.producerStatesLoaded = true;
    const int64_t end = partition.log.nextOffset();
    int64_t offset = partition.log.logStartOffset();
    std::vector<Record> batch;
    std::string error;
    while (offset < end) {
        batch.clear();
        const PartitionLog::Status status = partition.log.read(offset, end, 4u << 20, batch, &error);
        if (status != PartitionLog::Status::OK || batch.empty()) break;
        for (const Record& record : batch) noteProducerRecordLocked(partition, record);
        if (batch.back().offset < offset) break; // never loop on a stuck cursor
        offset = batch.back().offset + 1;
    }
}

std::vector<PartitionProducers> Broker::describeProducers(
    const std::string& topicName, const std::vector<int32_t>& partitions,
    const std::string& username) {
    std::lock_guard<std::mutex> lock(mutex);
    expireTransactionsLocked();
    std::vector<PartitionProducers> result;
    result.reserve(partitions.size());
    for (int32_t partitionID : partitions) {
        PartitionProducers entry;
        entry.topic = topicName;
        entry.partition = partitionID;
        try {
            Topic& topic = requireTopic(topicName, username, false);
            auto found = topic.partitions.find(partitionID);
            if (found == topic.partitions.end()) {
                entry.error = Error::UNKNOWN_TOPIC_OR_PARTITION;
                entry.errorMessage = "unknown partition " + std::to_string(partitionID);
                result.push_back(std::move(entry));
                continue;
            }
            loadProducerStatesLocked(found->second);
            for (const auto& producer : found->second.producerStates) {
                entry.activeProducers.push_back(producer.second);
            }
            // Newest first: tooling that looks for hanging transactions cares
            // about the most recent writer.
            std::sort(entry.activeProducers.begin(), entry.activeProducers.end(),
                      [](const PartitionProducerState& left, const PartitionProducerState& right) {
                          return left.lastOffset > right.lastOffset;
                      });
        } catch (const BrokerError& error) {
            entry.error = error.code;
            entry.errorMessage = error.what();
        }
        result.push_back(std::move(entry));
    }
    return result;
}

std::string Broker::logDirectory() const {
    return logRoot();
}

void Broker::alterTopicConfigs(const std::string& topicName,
                               const std::vector<AlterConfigEntry>& configs,
                               bool validateOnly, const std::string& username) {
    std::lock_guard<std::mutex> lock(mutex);
    // Gate on topic write before the existence check so a denied caller cannot
    // probe which topics exist (matches requireTopic's ordering).
    checkWritePermission(topicName, username);
    auto found = topicMap.find(topicName);
    if (found == topicMap.end()) {
        throw BrokerError(Error::UNKNOWN_TOPIC_OR_PARTITION, "unknown topic " + topicName);
    }
    // AlterConfigs is a full replace: the sent set becomes the topic's entire
    // dynamic config, exactly as Apache resets omitted keys to their defaults.
    // Validate everything first so a bad entry leaves nothing half-applied.
    std::map<std::string, std::string> next;
    for (const AlterConfigEntry& entry : configs) {
        validateTopicConfig(entry.name, entry.value);
        next[entry.name] = entry.value;
    }
    if (validateOnly) return;
    found->second.configs = std::move(next);
    dirty = true;
}

void Broker::incrementTopicConfigs(const std::string& topicName,
                                   const std::vector<AlterConfigEntry>& entries,
                                   bool validateOnly, const std::string& username) {
    std::lock_guard<std::mutex> lock(mutex);
    checkWritePermission(topicName, username);
    auto found = topicMap.find(topicName);
    if (found == topicMap.end()) {
        throw BrokerError(Error::UNKNOWN_TOPIC_OR_PARTITION, "unknown topic " + topicName);
    }
    Topic& topic = found->second;
    for (const AlterConfigEntry& entry : entries) {
        if (entry.operation == 0) { // SET
            validateTopicConfig(entry.name, entry.value);
            if (validateOnly) continue;
            topic.configs[entry.name] = entry.value;
        } else if (entry.operation == 1) { // DELETE
            if (validateOnly) continue;
            topic.configs.erase(entry.name);
        } else {
            // APPEND (2) / SUBTRACT (3) apply to LIST configs; every config this
            // broker understands is a scalar, so reject them as Apache does for
            // a ConfigDef without a custom transformer.
            throw BrokerError(Error::INVALID_CONFIG,
                              "APPEND/SUBTRACT not supported for this config");
        }
    }
    dirty = true;
}

bool Broker::aclClusterForbidden(const std::string& username,
                                 MQTT::Auth::KafkaOperation operation) const {
    return auth && auth->isKafkaForbidden(username, "kafka-cluster", operation);
}

std::vector<MQTT::Auth::AclBinding> Broker::describeAcls(
    const MQTT::Auth::AclFilter& filter) const {
    std::lock_guard<std::mutex> lock(mutex);
    if (!auth) return {};
    return auth->describeAcls(filter);
}

bool Broker::createAcls(const std::vector<MQTT::Auth::AclBinding>& bindings) {
    std::lock_guard<std::mutex> lock(mutex);
    if (!auth) return false;
    if (!auth->createAcls(bindings)) return false;
    // ACL changes are durable state, so a graceful stop (which flushes) carries
    // them across a restart exactly like topic configs do.
    dirty = true;
    return true;
}

std::vector<MQTT::Auth::AclDeleteResult> Broker::deleteAcls(
    const std::vector<MQTT::Auth::AclFilter>& filters) {
    std::lock_guard<std::mutex> lock(mutex);
    if (!auth) return {};
    std::vector<MQTT::Auth::AclDeleteResult> results = auth->deleteAcls(filters);
    bool changed = false;
    for (const MQTT::Auth::AclDeleteResult& result : results) {
        if (!result.matched.empty()) changed = true;
    }
    if (changed) dirty = true;
    return results;
}

std::vector<LogDirPartitionInfo> Broker::logDirInfo(
    const std::map<std::string, std::vector<int32_t>>& requested, bool allTopics,
    const std::string& username) const {
    std::lock_guard<std::mutex> lock(mutex);
    std::vector<LogDirPartitionInfo> result;
    auto addPartition = [&](const std::string& topicName, int32_t partitionID,
                            const Partition& partition) {
        if (auth && auth->isKafkaTopicForbidden(username, topicName,
                                                MQTT::Auth::KafkaTopicOperation::DESCRIBE)) return;
        LogDirPartitionInfo info;
        info.topic = topicName;
        info.partition = partitionID;
        info.size = partition.log.diskBytes();
        // The high watermark is the log end offset on a single replica, so a
        // follower has nothing to catch up on.
        info.offsetLag = 0;
        result.push_back(std::move(info));
    };
    if (allTopics) {
        for (const auto& topicEntry : topicMap) {
            for (const auto& partitionEntry : topicEntry.second.partitions) {
                addPartition(topicEntry.first, partitionEntry.first, partitionEntry.second);
            }
        }
        return result;
    }
    for (const auto& request : requested) {
        auto found = topicMap.find(request.first);
        if (found == topicMap.end()) continue;
        if (request.second.empty()) {
            for (const auto& partitionEntry : found->second.partitions) {
                addPartition(request.first, partitionEntry.first, partitionEntry.second);
            }
        } else {
            for (int32_t partitionID : request.second) {
                auto partition = found->second.partitions.find(partitionID);
                if (partition != found->second.partitions.end()) {
                    addPartition(request.first, partitionID, partition->second);
                }
            }
        }
    }
    return result;
}

namespace {

std::string parentDirectory(const std::string& path) {
    const size_t slash = path.find_last_of('/');
    return slash == std::string::npos ? "." : path.substr(0, slash);
}

} // namespace

// Fingerprint of the *state* half of the snapshot: everything except the
// per-partition (logStartOffset, nextOffset, timestamp) triple. A pure produce
// workload only moves those three numbers, so the expensive snapshot rewrite
// (temp file + rename + directory fsync) can be skipped whenever this value is
// unchanged and the cheap offset checkpoint written instead. Conservative by
// construction: any field added here forces a rewrite rather than a stale
// snapshot.
uint32_t Broker::stateFingerprint() const {
    Writer body;
    body.writeArrayLength(topicMap.size());
    for (const auto& topicEntry : topicMap) {
        const Topic& topic = topicEntry.second;
        body.writeString(topic.name);
        body.writeArrayLength(topic.configs.size());
        for (const auto& config : topic.configs) {
            body.writeString(config.first);
            body.writeString(config.second);
        }
        body.writeArrayLength(topic.partitions.size());
        for (const auto& partitionEntry : topic.partitions) {
            body.writeInt32(partitionEntry.first);
            body.writeArrayLength(partitionEntry.second.abortedTransactions.size());
            for (const AbortedTransaction& aborted : partitionEntry.second.abortedTransactions) {
                body.writeInt64(aborted.producerID);
                body.writeInt64(aborted.firstOffset);
            }
            body.writeInt32(partitionEntry.second.leaderEpoch);
            body.writeArrayLength(partitionEntry.second.epochStarts.size());
            for (const auto& epoch : partitionEntry.second.epochStarts) {
                body.writeInt32(epoch.first);
                body.writeInt64(epoch.second);
            }
        }
    }
    size_t offsetCount = 0;
    for (const auto& group : groups) offsetCount += group.second.offsets.size();
    body.writeArrayLength(offsetCount);
    for (const auto& group : groups) {
        for (const auto& offset : group.second.offsets) {
            body.writeString(group.first);
            body.writeString(offset.first.first);
            body.writeInt32(offset.first.second);
            body.writeInt64(offset.second.offset);
            body.writeInt32(offset.second.leaderEpoch);
        }
    }
    body.writeArrayLength(producerStates.size());
    for (const auto& entry : producerStates) {
        const ProducerState& producer = entry.second;
        body.writeString(entry.first);
        body.writeBoolean(producer.transactional);
        body.writeInt64(producer.producerID);
        body.writeInt16(producer.producerEpoch);
        body.writeBoolean(producer.stage == ProducerState::Stage::ONGOING);
        body.writeInt32(producer.transactionTimeoutMs);
        body.writeInt64(producer.transactionStartedAt);
        body.writeArrayLength(producer.partitionOffsets.size());
        for (const auto& offset : producer.partitionOffsets) {
            body.writeString(offset.first.first);
            body.writeInt32(offset.first.second);
            body.writeInt64(offset.second);
        }
        body.writeArrayLength(producer.addedPartitions.size());
        for (const auto& partition : producer.addedPartitions) {
            body.writeString(partition.first);
            body.writeInt32(partition.second);
        }
        body.writeArrayLength(producer.pendingGroups.size());
        for (const std::string& group : producer.pendingGroups) body.writeString(group);
        body.writeArrayLength(producer.pendingOffsets.size());
        for (const auto& offset : producer.pendingOffsets) {
            body.writeString(std::get<0>(offset.first));
            body.writeString(std::get<1>(offset.first));
            body.writeInt32(std::get<2>(offset.first));
            body.writeInt64(offset.second);
        }
    }
    body.writeArrayLength(producerEpochs.size());
    for (const auto& producer : producerEpochs) {
        body.writeInt64(producer.first);
        body.writeInt16(producer.second);
    }
    body.writeArrayLength(sequences.size());
    for (const auto& entry : sequences) {
        const SequenceState& sequence = entry.second;
        body.writeString(std::get<0>(entry.first));
        body.writeInt32(std::get<1>(entry.first));
        body.writeInt64(std::get<2>(entry.first));
        body.writeInt16(sequence.producerEpoch);
        body.writeInt32(sequence.nextSequence);
        body.writeArrayLength(sequence.offsets.size());
        for (const auto& offset : sequence.offsets) {
            body.writeInt32(offset.first);
            body.writeInt64(offset.second);
        }
    }
    body.writeInt64(nextProducerID);
    const std::vector<MQTT::Auth::AclBinding> aclBindings =
        auth ? auth->aclBindings() : std::vector<MQTT::Auth::AclBinding>();
    body.writeArrayLength(aclBindings.size());
    for (const MQTT::Auth::AclBinding& binding : aclBindings) {
        body.writeInt8(binding.resourceType);
        body.writeString(binding.resourceName);
        body.writeInt8(binding.patternType);
        body.writeString(binding.principal);
        body.writeString(binding.host);
        body.writeInt8(binding.operation);
        body.writeInt8(binding.permissionType);
    }
    return crc32c(body.finish());
}

// Offset checkpoint: the per-partition (logStartOffset, nextOffset, timestamp)
// triple, rewritten in place. Kafka keeps exactly this in
// `recovery-point-offset-checkpoint`/`log-start-offset-checkpoint` rather than
// rewriting the whole log metadata atomically, because a torn write is
// recoverable: the partition logs are the authority and the checkpoint is
// re-derived from them on the next start.
bool Broker::writeOffsetCheckpoint(const std::string& path) const {
    // Model an injected sync failure the way a real one would surface: nothing
    // is published, so a rollback in the caller leaves the previous checkpoint
    // intact rather than an advanced one whose fsync never completed.
    if (failNextFileSync) {
        failNextFileSync = false;
        MQTT::logError("cannot sync Kafka offset checkpoint (injected fsync failure)");
        return false;
    }
    Writer body;
    body.writeArrayLength(topicMap.size());
    for (const auto& topicEntry : topicMap) {
        const Topic& topic = topicEntry.second;
        body.writeString(topic.name);
        body.writeArrayLength(topic.partitions.size());
        for (const auto& partitionEntry : topic.partitions) {
            const Partition& partition = partitionEntry.second;
            body.writeInt32(partitionEntry.first);
            body.writeInt64(partition.log.logStartOffset());
            body.writeInt64(partition.log.nextOffset());
            body.writeInt64(partition.timestamp);
        }
    }
    const std::vector<uint8_t> payload = body.finish();
    Writer output;
    output.writeInt32(OFFSET_CHECKPOINT_MAGIC);
    output.writeInt32(1);
    output.writeInt64(offsetCheckpointGeneration + 1);
    output.writeInt32(static_cast<int32_t>(payload.size()));
    output.writeInt32(static_cast<int32_t>(crc32c(payload)));
    output.writeRaw(payload);
    const std::vector<uint8_t> bytes = output.finish();

    const int descriptor = ::open(path.c_str(), O_WRONLY | O_CREAT, 0600);
    if (descriptor < 0) {
        MQTT::logError("cannot open Kafka offset checkpoint %s: %s", path.c_str(),
                       std::strerror(errno));
        return false;
    }
    size_t written = 0;
    while (written < bytes.size()) {
        const ssize_t count = ::pwrite(descriptor, bytes.data() + written,
                                       bytes.size() - written, static_cast<off_t>(written));
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) {
            MQTT::logError("short Kafka offset checkpoint write: %s", std::strerror(errno));
            ::close(descriptor);
            return false;
        }
        written += static_cast<size_t>(count);
    }
    // Drop any tail left over from a longer previous checkpoint so a stale
    // fragment cannot be mistaken for part of this one.
    const bool truncated = ::ftruncate(descriptor, static_cast<off_t>(bytes.size())) == 0;
    if (::fsync(descriptor) != 0) {
        ::close(descriptor);
        MQTT::logError("cannot sync Kafka offset checkpoint: %s", std::strerror(errno));
        return false;
    }
    if (!truncated) {
        ::close(descriptor);
        MQTT::logError("cannot resize Kafka offset checkpoint");
        return false;
    }
    ::close(descriptor);
    ++offsetCheckpointGeneration;
    return true;
}

bool Broker::writeSnapshot(const std::string& path) const {
    Writer body;
    body.writeInt32(id);
    body.writeArrayLength(topicMap.size());
    for (const auto& topicEntry : topicMap) {
        const Topic& topic = topicEntry.second;
        body.writeString(topic.name);
        body.writeArrayLength(topic.configs.size());
        for (const auto& config : topic.configs) {
            body.writeString(config.first);
            body.writeString(config.second);
        }
        body.writeArrayLength(topic.partitions.size());
        for (const auto& partitionEntry : topic.partitions) {
            const Partition& partition = partitionEntry.second;
            body.writeInt32(partitionEntry.first);
            body.writeInt64(partition.log.logStartOffset());
            body.writeInt64(partition.log.nextOffset());
            body.writeInt64(partition.timestamp);
            body.writeArrayLength(partition.abortedTransactions.size());
            for (const AbortedTransaction& aborted : partition.abortedTransactions) {
                body.writeInt64(aborted.producerID);
                body.writeInt64(aborted.firstOffset);
            }
            body.writeInt32(partition.leaderEpoch);
            body.writeArrayLength(partition.epochStarts.size());
            for (const auto& epoch : partition.epochStarts) {
                body.writeInt32(epoch.first);
                body.writeInt64(epoch.second);
            }
        }
    }
    size_t offsetCount = 0;
    for (const auto& group : groups) offsetCount += group.second.offsets.size();
    body.writeArrayLength(offsetCount);
    for (const auto& group : groups) {
        for (const auto& offset : group.second.offsets) {
            body.writeString(group.first);
            body.writeString(offset.first.first);
            body.writeInt32(offset.first.second);
            body.writeInt64(offset.second.offset);
            body.writeInt32(offset.second.leaderEpoch);
        }
    }
    body.writeArrayLength(producerStates.size());
    for (const auto& entry : producerStates) {
        const ProducerState& producer = entry.second;
        body.writeString(entry.first);
        body.writeBoolean(producer.transactional);
        body.writeInt64(producer.producerID);
        body.writeInt16(producer.producerEpoch);
        body.writeBoolean(producer.stage == ProducerState::Stage::ONGOING);
        body.writeInt32(producer.transactionTimeoutMs);
        body.writeInt64(producer.transactionStartedAt);
        body.writeArrayLength(producer.partitionOffsets.size());
        for (const auto& offset : producer.partitionOffsets) {
            body.writeString(offset.first.first);
            body.writeInt32(offset.first.second);
            body.writeInt64(offset.second);
        }
        body.writeArrayLength(producer.addedPartitions.size());
        for (const auto& partition : producer.addedPartitions) {
            body.writeString(partition.first);
            body.writeInt32(partition.second);
        }
        body.writeArrayLength(producer.pendingGroups.size());
        for (const std::string& group : producer.pendingGroups) body.writeString(group);
        body.writeArrayLength(producer.pendingOffsets.size());
        for (const auto& offset : producer.pendingOffsets) {
            body.writeString(std::get<0>(offset.first));
            body.writeString(std::get<1>(offset.first));
            body.writeInt32(std::get<2>(offset.first));
            body.writeInt64(offset.second);
        }
    }
    body.writeArrayLength(producerEpochs.size());
    for (const auto& producer : producerEpochs) {
        body.writeInt64(producer.first);
        body.writeInt16(producer.second);
    }
    body.writeArrayLength(sequences.size());
    for (const auto& entry : sequences) {
        const SequenceState& sequence = entry.second;
        body.writeString(std::get<0>(entry.first));
        body.writeInt32(std::get<1>(entry.first));
        body.writeInt64(std::get<2>(entry.first));
        body.writeInt16(sequence.producerEpoch);
        body.writeInt32(sequence.nextSequence);
        body.writeArrayLength(sequence.offsets.size());
        for (const auto& offset : sequence.offsets) {
            body.writeInt32(offset.first);
            body.writeInt64(offset.second);
        }
    }
    body.writeInt64(nextProducerID);
    // v5 only: the Kafka ACL binding store written through APIs 29-31. Appended
    // at the tail so the body keeps its prefix identical across versions.
    {
        const std::vector<MQTT::Auth::AclBinding> bindings = auth ? auth->aclBindings() : std::vector<MQTT::Auth::AclBinding>();
        body.writeArrayLength(bindings.size());
        for (const MQTT::Auth::AclBinding& binding : bindings) {
            body.writeInt8(binding.resourceType);
            body.writeString(binding.resourceName);
            body.writeInt8(binding.patternType);
            body.writeString(binding.principal);
            body.writeString(binding.host);
            body.writeInt8(binding.operation);
            body.writeInt8(binding.permissionType);
        }
    }
    const std::vector<uint8_t> payload = body.finish();
    Writer output;
    output.writeInt32(STATE_MAGIC_V6);
    output.writeInt32(static_cast<int32_t>(crc32c(payload)));
    output.writeRaw(payload);
    const std::vector<uint8_t> bytes = output.finish();
    const std::string temporary = path + ".tmp";
    const int descriptor = ::open(temporary.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (descriptor < 0) throw std::runtime_error(std::strerror(errno));
    size_t written = 0;
    while (written < bytes.size()) {
        const ssize_t count = ::write(descriptor, bytes.data() + written, bytes.size() - written);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) {
            ::close(descriptor);
            ::unlink(temporary.c_str());
            throw std::runtime_error("short state write");
        }
        written += static_cast<size_t>(count);
    }
    if (::fsync(descriptor) != 0 || failNextFileSync) {
        if (failNextFileSync) {
            failNextFileSync = false;
            ::close(descriptor);
            ::unlink(temporary.c_str());
            throw std::runtime_error("injected state-file fsync failure");
        }
        ::close(descriptor);
        ::unlink(temporary.c_str());
        throw std::runtime_error(std::strerror(errno));
    }
    if (::close(descriptor) != 0) {
        ::unlink(temporary.c_str());
        throw std::runtime_error(std::strerror(errno));
    }
    if (::rename(temporary.c_str(), path.c_str()) != 0) {
        ::unlink(temporary.c_str());
        throw std::runtime_error(std::strerror(errno));
    }
    if (failNextDirectorySync) {
        failNextDirectorySync = false;
        MQTT::logError("injected Kafka parent-directory fsync failure");
        return false;
    }
    const std::string directory = parentDirectory(path);
    const int directoryDescriptor = ::open(directory.c_str(), O_RDONLY);
    if (directoryDescriptor < 0) {
        MQTT::logError("cannot open Kafka state directory %s: %s", directory.c_str(), std::strerror(errno));
        return false;
    }
    const int syncResult = ::fsync(directoryDescriptor);
    const int syncError = errno;
    ::close(directoryDescriptor);
    if (syncResult != 0) {
        MQTT::logError("cannot fsync Kafka state directory %s: %s", directory.c_str(), std::strerror(syncError));
        return false;
    }
    return true;
}

bool Broker::load() {
    if (stateFile.empty()) return true;
    std::ifstream input(stateFile, std::ios::binary | std::ios::ate);
    if (!input) {
        if (::access(stateFile.c_str(), F_OK) == 0) return false;
        // No snapshot yet: any record log belongs to a state that was never
        // committed (crash before the first snapshot), so discard it.
        const std::string log = recordLogPath();
        if (::unlink(log.c_str()) != 0 && errno != ENOENT) {
            MQTT::logError("cannot remove orphaned Kafka record log %s: %s", log.c_str(),
                           std::strerror(errno));
            return false;
        }
        return true;
    }
    const std::streamoff length = input.tellg();
    if (length < 8 || length > MAX_STATE_BYTES) return false;
    input.seekg(0);
    std::vector<uint8_t> bytes(static_cast<size_t>(length));
    input.read(reinterpret_cast<char*>(bytes.data()), length);
    if (!input) return false;

    // The snapshot holds metadata only. Records live in the per-partition logs,
    // except for v1 snapshots which carried them inline and are imported once.
    struct LoadedPartition {
        int64_t logStart = 0;
        int64_t next = 0;
        int64_t timestamp = 0;
        std::vector<Record> inlineRecords;
    };
    std::map<std::pair<std::string, int32_t>, LoadedPartition> loadedPartitions;
    std::map<std::string, Topic> loadedTopics;
    std::map<std::string, Group> loadedGroups;
    std::map<std::string, ProducerState> loadedProducers;
    std::map<int64_t, int16_t> loadedEpochs;
    std::map<std::tuple<std::string, int32_t, int64_t>, SequenceState> loadedSequences;
    int64_t loadedNextProducerID = 1;
    bool legacy = false;
    std::vector<MQTT::Auth::AclBinding> loadedAclBindings;
    try {
        Reader reader(std::move(bytes));
        const int32_t magic = reader.readInt32();
        legacy = magic == STATE_MAGIC;
        const bool epochSnapshot = magic == STATE_MAGIC_V3 || magic == STATE_MAGIC_V4 ||
                                    magic == STATE_MAGIC_V5 || magic == STATE_MAGIC_V6;
        const bool transactionalFlag = magic == STATE_MAGIC_V4 || magic == STATE_MAGIC_V5 ||
                                       magic == STATE_MAGIC_V6;
        const bool aclSection = magic == STATE_MAGIC_V5 || magic == STATE_MAGIC_V6;
        const bool offsetLeaderEpoch = magic == STATE_MAGIC_V6;
        if (!legacy && magic != STATE_MAGIC_V2 && !epochSnapshot) return false;
        const uint32_t checksum = static_cast<uint32_t>(reader.readInt32());
        std::vector<uint8_t> payload = reader.readRaw(reader.remaining());
        if (crc32c(payload) != checksum) return false;
        Reader body(std::move(payload));
        (void)body.readInt32();
        const int32_t topicCount = body.readArrayLength();
        if (static_cast<size_t>(topicCount) > MAX_TOPICS) return false;
        size_t partitionCount = 0;
        for (int32_t topicIndex = 0; topicIndex < topicCount; ++topicIndex) {
            Topic topic;
            topic.name = body.readString();
            if (!validTopicName(topic.name) || loadedTopics.count(topic.name)) return false;
            const int32_t configs = body.readArrayLength();
            for (int32_t i = 0; i < configs; ++i) {
                const std::string key = body.readString();
                const std::string value = body.readString();
                if (!topic.configs.emplace(key, value).second) return false;
            }
            const int32_t partitions = body.readArrayLength();
            if (partitions < 1 || static_cast<size_t>(partitions) > MAX_PARTITIONS) return false;
            partitionCount += static_cast<size_t>(partitions);
            if (partitionCount > MAX_PARTITIONS) return false;
            for (int32_t partitionIndex = 0; partitionIndex < partitions; ++partitionIndex) {
                const int32_t partitionID = body.readInt32();
                Partition partition;
                LoadedPartition loaded;
                loaded.logStart = body.readInt64();
                loaded.next = body.readInt64();
                partition.timestamp = body.readInt64();
                loaded.timestamp = partition.timestamp;
                if (partitionID < 0 || loaded.logStart < 0 || loaded.next < loaded.logStart ||
                    topic.partitions.count(partitionID)) {
                    return false;
                }
                int64_t expectedOffset = loaded.logStart;
                if (legacy) {
                    const int32_t recordCount = body.readArrayLength();
                    loaded.inlineRecords.reserve(static_cast<size_t>(recordCount));
                    for (int32_t recordIndex = 0; recordIndex < recordCount; ++recordIndex) {
                        Record record = readRecord(body);
                        if (record.offset != expectedOffset++ || (record.control && !record.transactional) ||
                            (record.transactional && record.transactionalID.empty())) return false;
                        loaded.inlineRecords.push_back(std::move(record));
                    }
                    if (loaded.next != expectedOffset) return false;
                }
                const int32_t abortedCount = body.readArrayLength();
                for (int32_t i = 0; i < abortedCount; ++i) {
                    AbortedTransaction aborted;
                    aborted.producerID = body.readInt64();
                    aborted.firstOffset = body.readInt64();
                    if (aborted.producerID < 0 || aborted.firstOffset < loaded.logStart ||
                        aborted.firstOffset >= loaded.next) return false;
                    partition.abortedTransactions.push_back(aborted);
                }
                if (epochSnapshot) {
                    partition.leaderEpoch = body.readInt32();
                    const int32_t epochCount = body.readArrayLength();
                    if (partition.leaderEpoch < 0 || epochCount < 1 || epochCount > 100000) return false;
                    partition.epochStarts.clear();
                    for (int32_t i = 0; i < epochCount; ++i) {
                        const int32_t epoch = body.readInt32();
                        const int64_t start = body.readInt64();
                        if (epoch < 0 || epoch > partition.leaderEpoch || start < 0 ||
                            !partition.epochStarts.emplace(epoch, start).second) return false;
                    }
                    // The live epoch must be present: the newest entry is what
                    // resolves to the log end offset.
                    if (partition.epochStarts.count(partition.leaderEpoch) == 0) return false;
                }
                loadedPartitions[{topic.name, partitionID}] = std::move(loaded);
                topic.partitions.emplace(partitionID, std::move(partition));
            }
            loadedTopics.emplace(topic.name, std::move(topic));
        }
        const int32_t offsetCount = body.readArrayLength();
        for (int32_t i = 0; i < offsetCount; ++i) {
            const std::string group = body.readString();
            const std::string topic = body.readString();
            const int32_t partition = body.readInt32();
            const int64_t offset = body.readInt64();
            const int32_t committedEpoch = offsetLeaderEpoch ? body.readInt32() : -1;
            if (group.empty() || offset < 0 || partition < 0 || loadedTopics.count(topic) == 0 ||
                loadedTopics.at(topic).partitions.count(partition) == 0 ||
                !loadedGroups[group].offsets.emplace(std::make_pair(topic, partition),
                                                     CommittedOffset{offset, committedEpoch}).second) {
                return false;
            }
        }
        const int32_t producerCount = body.readArrayLength();
        for (int32_t i = 0; i < producerCount; ++i) {
            const std::string key = body.readString();
            ProducerState producer;
            // v4 records the flag; older snapshots only had the key convention.
            producer.transactional = transactionalFlag ? body.readBoolean()
                                                       : key.rfind("client:", 0) != 0;
            producer.producerID = body.readInt64();
            producer.producerEpoch = body.readInt16();
            producer.stage = body.readBoolean() ? ProducerState::Stage::ONGOING : ProducerState::Stage::EMPTY;
            producer.transactionTimeoutMs = body.readInt32();
            producer.transactionStartedAt = body.readInt64();
            if (key.empty() || producer.producerID < 1 || producer.producerEpoch < 0 ||
                producer.transactionTimeoutMs < 0 || !loadedProducers.emplace(key, producer).second) return false;
            ProducerState& loaded = loadedProducers.at(key);
            const int32_t partitionOffsetCount = body.readArrayLength();
            for (int32_t j = 0; j < partitionOffsetCount; ++j) {
                const std::string topic = body.readString();
                const int32_t partition = body.readInt32();
                const int64_t offset = body.readInt64();
                if (loadedTopics.count(topic) == 0 || loadedTopics.at(topic).partitions.count(partition) == 0 ||
                    offset < 0 || !loaded.partitionOffsets.emplace(std::make_pair(topic, partition), offset).second) return false;
            }
            const int32_t addedCount = body.readArrayLength();
            for (int32_t j = 0; j < addedCount; ++j) {
                const std::string topic = body.readString();
                const int32_t partition = body.readInt32();
                if (loadedTopics.count(topic) == 0 || loadedTopics.at(topic).partitions.count(partition) == 0 ||
                    !loaded.addedPartitions.emplace(topic, partition).second) return false;
            }
            const int32_t groupCount = body.readArrayLength();
            for (int32_t j = 0; j < groupCount; ++j) {
                if (!loaded.pendingGroups.insert(body.readString()).second) return false;
            }
            const int32_t pendingCount = body.readArrayLength();
            for (int32_t j = 0; j < pendingCount; ++j) {
                const std::string group = body.readString();
                const std::string topic = body.readString();
                const int32_t partition = body.readInt32();
                const int64_t offset = body.readInt64();
                if (loaded.pendingGroups.count(group) == 0 || loadedTopics.count(topic) == 0 ||
                    loadedTopics.at(topic).partitions.count(partition) == 0 || offset < -1 ||
                    !loaded.pendingOffsets.emplace(std::make_tuple(group, topic, partition), offset).second) return false;
            }
        }
        const int32_t epochCount = body.readArrayLength();
        for (int32_t i = 0; i < epochCount; ++i) {
            const int64_t producerID = body.readInt64();
            const int16_t epoch = body.readInt16();
            if (producerID < 1 || epoch < 0 || !loadedEpochs.emplace(producerID, epoch).second) return false;
        }
        const int32_t sequenceCount = body.readArrayLength();
        for (int32_t i = 0; i < sequenceCount; ++i) {
            const std::string topic = body.readString();
            const int32_t partition = body.readInt32();
            const int64_t producerID = body.readInt64();
            SequenceState sequence;
            sequence.producerEpoch = body.readInt16();
            sequence.nextSequence = body.readInt32();
            if (loadedTopics.count(topic) == 0 || loadedTopics.at(topic).partitions.count(partition) == 0 ||
                loadedEpochs.count(producerID) == 0 || sequence.producerEpoch < 0 || sequence.nextSequence < 0 ||
                !loadedSequences.emplace(std::make_tuple(topic, partition, producerID), sequence).second) return false;
            SequenceState& loaded = loadedSequences.at(std::make_tuple(topic, partition, producerID));
            const int32_t sequenceOffsetCount = body.readArrayLength();
            for (int32_t j = 0; j < sequenceOffsetCount; ++j) {
                const int32_t number = body.readInt32();
                const int64_t offset = body.readInt64();
                if (number < 0 || offset < 0 || !loaded.offsets.emplace(number, offset).second) return false;
            }
        }
        loadedNextProducerID = body.readInt64();
        if (loadedNextProducerID < 1) return false;
        if (aclSection) {
            const int32_t aclCount = body.readArrayLength();
            if (aclCount < 0 || static_cast<size_t>(aclCount) > MAX_ACL_BINDINGS) return false;
            for (int32_t index = 0; index < aclCount; ++index) {
                MQTT::Auth::AclBinding binding;
                binding.resourceType = body.readInt8();
                binding.resourceName = body.readString();
                binding.patternType = body.readInt8();
                binding.principal = body.readString();
                binding.host = body.readString();
                binding.operation = body.readInt8();
                binding.permissionType = body.readInt8();
                // Reject anything that is not a real binding; the create path
                // validates the same rules at write time.
                if (!MQTT::Auth::validateAclBinding(binding).empty()) return false;
                loadedAclBindings.push_back(binding);
            }
        }
        if (body.remaining() != 0) return false;
    } catch (const std::exception&) {
        return false;
    }

    // The offset checkpoint carries the per-partition (logStartOffset,
    // nextOffset, timestamp) triple and is written on every flush, while the
    // snapshot is only rewritten when something else about the broker changed.
    // It is authoritative for the log tail: the segment files are synced first,
    // so a checkpoint can never claim more than the log already holds.
    bool checkpointUsable = false;
    if (!legacy) {
        const std::string checkpointPath = stateFile + ".offset";
        std::ifstream checkpointInput(checkpointPath, std::ios::binary);
        if (checkpointInput) {
            std::vector<uint8_t> headerBuffer(24);
            checkpointInput.read(reinterpret_cast<char*>(headerBuffer.data()), headerBuffer.size());
            if (checkpointInput.gcount() == static_cast<std::streamsize>(headerBuffer.size())) {
                Reader header(headerBuffer);
                const int32_t magic = header.readInt32();
                const int32_t version = header.readInt32();
                header.readInt64(); // generation: monotonic, not needed to decode
                const int32_t payloadLength = header.readInt32();
                const int32_t storedChecksum = header.readInt32();
                if (magic == OFFSET_CHECKPOINT_MAGIC && version == 1 && payloadLength > 0 &&
                    static_cast<int64_t>(payloadLength) <= MAX_STATE_BYTES) {
                    std::vector<uint8_t> payload(static_cast<size_t>(payloadLength));
                    checkpointInput.read(reinterpret_cast<char*>(payload.data()), payloadLength);
                    if (checkpointInput.gcount() == static_cast<std::streamsize>(payloadLength) &&
                        crc32c(payload) == static_cast<uint32_t>(storedChecksum)) {
                        try {
                            Reader body(std::move(payload));
                            const int32_t topicCount = body.readArrayLength();
                            if (topicCount <= MAX_TOPICS) {
                                for (int32_t topicIndex = 0; topicIndex < topicCount; ++topicIndex) {
                                    const std::string topic = body.readString();
                                    const int32_t partitions = body.readArrayLength();
                                    if (partitions < 1 || partitions > MAX_PARTITIONS) break;
                                    for (int32_t partitionIndex = 0; partitionIndex < partitions;
                                         ++partitionIndex) {
                                        const int32_t partitionID = body.readInt32();
                                        const int64_t logStart = body.readInt64();
                                        const int64_t next = body.readInt64();
                                        const int64_t timestamp = body.readInt64();
                                        auto found = loadedPartitions.find({topic, partitionID});
                                        if (found == loadedPartitions.end()) continue;
                                        if (logStart < 0 || next < logStart) break;
                                        found->second.logStart = logStart;
                                        found->second.next = next;
                                        found->second.timestamp = timestamp;
                                        checkpointUsable = true;
                                    }
                                }
                            }
                        } catch (const std::exception&) {
                            // A torn checkpoint is recoverable: fall back to the
                            // offsets embedded in the snapshot.
                        }
                    }
                }
            }
        }
    }

    // Open each partition log, importing inline v1 records into an empty log.
    for (auto& topicEntry : loadedTopics) {
        for (auto& partitionEntry : topicEntry.second.partitions) {
            LoadedPartition& loaded = loadedPartitions[{topicEntry.first, partitionEntry.first}];
            PartitionLog& log = partitionEntry.second.log;
            partitionEntry.second.timestamp = loaded.timestamp;
            std::string error;
            // Without a usable offset checkpoint the segment files are the only
            // authority left (Kafka rebuilds its recovery point the same way), so
            // ask the log to recover its own offsets instead of trusting the
            // snapshot's stale copy. A pending legacy record log is the exception:
            // it still has to be replayed against the snapshot's offsets.
            const bool deriveOffsets = !legacy && !checkpointUsable &&
                                       ::access(recordLogPath().c_str(), F_OK) != 0;
            auto status = log.open(logRoot(), topicEntry.first, partitionEntry.first,
                                   loaded.logStart, loaded.next, topicSegmentBytes(topicEntry.second),
                                   &error, deriveOffsets);
            if (status == PartitionLog::Status::MISSING) {
                // No data on disk: rebuild an empty log and import whatever
                // source is available (inline v1 records or a legacy .log).
                status = log.open(logRoot(), topicEntry.first, partitionEntry.first,
                                  loaded.logStart, loaded.logStart,
                                  topicSegmentBytes(topicEntry.second), &error);
            }
            if (status != PartitionLog::Status::OK) {
                MQTT::logError("cannot open Kafka log %s-%d: %s", topicEntry.first.c_str(),
                               partitionEntry.first, error.c_str());
                return false;
            }
            for (const Record& record : loaded.inlineRecords) {
                // A partially migrated snapshot can be replayed: anything the log
                // already holds is skipped instead of being appended twice.
                if (record.offset < log.nextOffset()) continue;
                if (log.append(record, &error) != PartitionLog::Status::OK) {
                    MQTT::logError("cannot import Kafka record %s-%d: %s", topicEntry.first.c_str(),
                                   partitionEntry.first, error.c_str());
                    return false;
                }
            }
            loaded.inlineRecords.clear();
        }
    }

    // Replay a legacy single-file record log into any partition that is still
    // short, then remove it. This upgrades state written by earlier versions.
    bool needsRewrite = false;
    bool migratedLegacy = false;
    const std::string legacyPath = recordLogPath();
    if (::access(legacyPath.c_str(), F_OK) == 0) {
        std::ifstream logInput(legacyPath, std::ios::binary);
        int64_t goodBytes = 0;
        bool truncated = false;
        uint8_t header[8];
        while (logInput) {
            logInput.read(reinterpret_cast<char*>(header), sizeof(header));
            const std::streamsize headerBytes = logInput.gcount();
            if (headerBytes == 0) break;
            if (headerBytes != static_cast<std::streamsize>(sizeof(header))) {
                truncated = true;
                break;
            }
            const int32_t entryLength = static_cast<int32_t>(
                (static_cast<uint32_t>(header[0]) << 24) | (static_cast<uint32_t>(header[1]) << 16) |
                (static_cast<uint32_t>(header[2]) << 8) | header[3]);
            const uint32_t checksum = (static_cast<uint32_t>(header[4]) << 24) |
                                      (static_cast<uint32_t>(header[5]) << 16) |
                                      (static_cast<uint32_t>(header[6]) << 8) | header[7];
            if (entryLength <= 0 || static_cast<int64_t>(entryLength) > MAX_STATE_BYTES) {
                truncated = true;
                break;
            }
            std::vector<uint8_t> entryPayload(static_cast<size_t>(entryLength));
            logInput.read(reinterpret_cast<char*>(entryPayload.data()), entryLength);
            if (logInput.gcount() != static_cast<std::streamsize>(entryLength) ||
                crc32c(entryPayload) != checksum) {
                truncated = true;
                break;
            }
            std::string entryTopic;
            int32_t entryPartition = 0;
            Record record;
            try {
                Reader entry(entryPayload);
                entryTopic = entry.readString();
                entryPartition = entry.readInt32();
                record = readRecord(entry);
                if (entry.remaining() != 0) throw ProtocolError("trailing record log data");
                if (record.control && !record.transactional) throw ProtocolError("invalid control record");
                if (record.transactional && record.transactionalID.empty()) {
                    throw ProtocolError("invalid transactional record");
                }
            } catch (const std::exception&) {
                truncated = true;
                break;
            }
            goodBytes += static_cast<int64_t>(sizeof(header)) + entryLength;
            auto topicEntry = loadedTopics.find(entryTopic);
            if (topicEntry == loadedTopics.end()) continue;
            auto partitionEntry = topicEntry->second.partitions.find(entryPartition);
            if (partitionEntry == topicEntry->second.partitions.end()) continue;
            LoadedPartition& loaded = loadedPartitions[{entryTopic, entryPartition}];
            PartitionLog& log = partitionEntry->second.log;
            if (record.offset < loaded.logStart || record.offset >= loaded.next) continue;
            if (record.offset < log.nextOffset()) continue;
            if (record.offset != log.nextOffset()) {
                truncated = true;
                break;
            }
            if (log.append(record, nullptr) != PartitionLog::Status::OK) {
                MQTT::logError("cannot replay Kafka record %s-%d", entryTopic.c_str(), entryPartition);
                return false;
            }
            migratedLegacy = true;
        }
        if (truncated) {
            if (::truncate(legacyPath.c_str(), goodBytes) != 0) {
                MQTT::logError("cannot truncate the Kafka record log tail: %s", std::strerror(errno));
            }
            needsRewrite = true;
        }
    }

    // Every log must now cover exactly its committed range. When the offset
    // checkpoint was unusable the log recovered its own end offset, so adopt it
    // rather than rejecting the state; the unacknowledged tail becomes committed,
    // which is what an unclean Kafka restart does too.
    for (auto& topicEntry : loadedTopics) {
        for (auto& partitionEntry : topicEntry.second.partitions) {
            LoadedPartition& loaded = loadedPartitions[{topicEntry.first, partitionEntry.first}];
            PartitionLog& log = partitionEntry.second.log;
            if (!legacy && !checkpointUsable &&
                ::access(recordLogPath().c_str(), F_OK) != 0) {
                if (loaded.next != log.nextOffset() || loaded.logStart != log.logStartOffset()) {
                    loaded.logStart = log.logStartOffset();
                    loaded.next = log.nextOffset();
                    needsRewrite = true;
                }
                continue;
            }
            if (log.logStartOffset() != loaded.logStart || log.nextOffset() != loaded.next) {
                MQTT::logError("Kafka log %s-%d covers [%lld,%lld) but state expects [%lld,%lld)",
                               topicEntry.first.c_str(), partitionEntry.first,
                               static_cast<long long>(log.logStartOffset()),
                               static_cast<long long>(log.nextOffset()),
                               static_cast<long long>(loaded.logStart),
                               static_cast<long long>(loaded.next));
                return false;
            }
        }
    }
    if (migratedLegacy || legacy) {
        if (::unlink(legacyPath.c_str()) != 0 && errno != ENOENT) {
            MQTT::logError("cannot remove migrated Kafka record log %s: %s", legacyPath.c_str(),
                           std::strerror(errno));
            return false;
        }
        needsRewrite = true;
    }
    for (const auto& producer : loadedEpochs) {
        loadedNextProducerID = std::max(loadedNextProducerID, producer.first + 1);
    }
    std::lock_guard<std::mutex> lock(mutex);
    topicMap = std::move(loadedTopics);
    groups = std::move(loadedGroups);
    producerStates = std::move(loadedProducers);
    producerEpochs = std::move(loadedEpochs);
    sequences = std::move(loadedSequences);
    nextProducerID = loadedNextProducerID;
    if (auth) auth->setAclBindings(std::move(loadedAclBindings));
    dirty = needsRewrite;
    // Remember what is already durable so the next flush only rewrites the
    // snapshot when the state half actually changed.
    statePersisted = ::access(stateFile.c_str(), F_OK) == 0;
    lastStateFingerprint = statePersisted ? stateFingerprint() : 0;
    // A pending rewrite (legacy snapshot upgrade, recovered offsets, dropped
    // legacy record log) means the bytes on disk are not a faithful copy of the
    // in-memory state, so the next flush must install a new snapshot even though
    // the state fingerprint alone would say nothing changed.
    if (needsRewrite) statePersisted = false;
    return true;
}

} // namespace Kafka
