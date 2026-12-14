#ifndef KAFKA_BROKER_H
#define KAFKA_BROKER_H

#include "Auth.h"
#include "KafkaLog.h"
#include <chrono>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <deque>
#include <map>
#include <mutex>
#include <atomic>
#include <condition_variable>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <vector>

namespace Kafka {

struct BrokerError : std::runtime_error {
    int16_t code;
    explicit BrokerError(int16_t errorCode, const std::string& message)
        : std::runtime_error(message), code(errorCode) {}
};

struct TopicMetadata {
    std::string name;
    std::map<std::string, std::string> configs;
    int16_t error = 0;
};

//! KIP-516 topic id: a deterministic 16-byte value derived from the topic name
//! (FNV-1a over both halves, shaped as an RFC 4122 v4 UUID). Deterministic so
//! the id survives a restart, and shared by Metadata and
//! DescribeTopicPartitions.
std::vector<uint8_t> topicIDFor(const std::string& name);

//! One entry of an AlterConfigs / IncrementalAlterConfigs request. For the
//! full-replace API (33) every operation is SET; the incremental API (44) may
//! also carry DELETE (APPEND/SUBTRACT are rejected for scalar configs).
struct AlterConfigEntry {
    std::string name;
    std::string value;
    int8_t operation = 0; // 0=SET, 1=DELETE, 2=APPEND, 3=SUBTRACT
};

struct PartitionMetadata {
    std::string topic;
    int32_t partition = 0;
    int32_t leader = 1;
    std::vector<int32_t> replicas;
    std::vector<int32_t> isr;
    int16_t error = 0;
    //! Leader epoch, surfaced by Metadata v7+ (KIP-320). Single-broker
    //! partitions start at epoch 0 and only move if leadership moves.
    int32_t leaderEpoch = 0;
    //! Replicas that are currently offline (Metadata v5+). Always empty here:
    //! the only replica is this broker.
    std::vector<int32_t> offlineReplicas;
};

//! One partition's answer to AlterPartition (API 56, KIP-841). On success the
//! leader/epochs/ISR echo the accepted state; on failure only \c error matters
//! and the remaining fields carry Kafka's schema defaults.
struct AlterPartitionResult {
    int16_t error = 0;
    int32_t leader = -1;
    int32_t leaderEpoch = 0;
    std::vector<int32_t> isr;
    int8_t leaderRecoveryState = 0;
    int32_t partitionEpoch = 0;
};

struct ProducedRecord {
    std::optional<std::vector<uint8_t>> key;
    std::optional<std::vector<uint8_t>> value;
    int64_t timestamp = -1;
    std::vector<RecordHeader> headers;
    int64_t producerID = -1;
    int16_t producerEpoch = -1;
    int32_t sequence = -1;
};

struct ProduceResult {
    int16_t error = 0;
    int64_t baseOffset = -1;
    int64_t logStartOffset = 0;
};

struct AbortedTransaction {
    int64_t producerID = -1;
    int64_t firstOffset = -1;
};

struct FetchResult {
    int16_t error = 0;
    int64_t highWatermark = 0;
    int64_t lastStableOffset = 0;
    int64_t logStartOffset = 0;
    std::vector<AbortedTransaction> abortedTransactions;
    std::vector<Record> records;
};

struct OffsetResult {
    int64_t offset = -1;
    int64_t timestamp = -1;
    int16_t error = 0;
    //! Leader epoch the offset belongs to (ListOffsets v4+, OffsetFetch v5+).
    //! -1 when unset.
    int32_t leaderEpoch = -1;
};

//! A committed consumer offset plus the leader epoch it was committed at
//! (KIP-320). The epoch rides alongside the offset so OffsetFetch v5+ can hand
//! it back to a consumer doing offset validation.
struct CommittedOffset {
    int64_t offset = -1;
    int32_t leaderEpoch = -1;
};

//! Answer to OffsetForLeaderEpoch (API 23): the end offset of a leader epoch,
//! i.e. the first offset of the next epoch (or the log end offset for the
//! current epoch).
struct EpochEndOffset {
    int16_t error = 0;
    int32_t leaderEpoch = -1;
    int64_t endOffset = -1;
};

//! One row of a ListTransactions response (API 66) and the identity half of
//! DescribeTransactions (API 65).
struct TransactionSummary {
    std::string transactionalID;
    int64_t producerID = -1;
    //! Wire value of Kafka's TransactionState: "Empty" or "Ongoing" here.
    std::string state = "Empty";
};

//! Full answer to DescribeTransactions for one transactional id.
struct TransactionDescription {
    int16_t error = 0;
    std::string transactionalID;
    std::string state = "Empty";
    int32_t transactionTimeoutMs = 0;
    //! -1 unless the transaction is currently open.
    int64_t transactionStartTimeMs = -1;
    int64_t producerID = -1;
    int16_t producerEpoch = -1;
    //! Partitions enrolled in the open transaction, grouped by topic.
    std::map<std::string, std::vector<int32_t>> topics;
};

//! Last record one idempotent/transactional producer wrote to a partition, as
//! reported by DescribeProducers (API 61). Mirrors Kafka's ProducerStateEntry.
struct PartitionProducerState {
    int64_t producerID = -1;
    int32_t producerEpoch = -1;
    int32_t lastSequence = -1;
    int64_t lastTimestamp = -1;
    //! Epoch of the transaction coordinator that owns this producer. Always -1
    //! here: every producer is coordinated by this broker, and -1 is Kafka's
    //! "not transactional" sentinel.
    int32_t coordinatorEpoch = -1;
    //! First offset of the transaction containing the producer's last record,
    //! or -1 when that record is not part of an open transaction.
    int64_t currentTxnStartOffset = -1;
    //! Offset of the producer's last record. Bookkeeping only (oldest entry
    //! eviction), never sent on the wire.
    int64_t lastOffset = -1;
};

//! One partition's entry in a DescribeProducers response.
struct PartitionProducers {
    std::string topic;
    int32_t partition = 0;
    int16_t error = 0;
    std::string errorMessage;
    std::vector<PartitionProducerState> activeProducers;
};

//! One key's answer to FindCoordinator (API 10, v4+ batches them). A single
//! broker cluster always answers with this broker; \p error is set and the
//! endpoint cleared to the "no node" form when the caller may not describe the
//! group or transactional id it asked about.
struct CoordinatorResult {
    int16_t error = 0;
    int32_t brokerID = -1;
    std::string host;
    int32_t port = -1;
};

//! One partition's entry in a DescribeLogDirs response (API 35).
struct LogDirPartitionInfo {
    std::string topic;
    int32_t partition = 0;
    int64_t size = 0;
    int64_t offsetLag = 0;
};

struct GroupMember {
    std::string memberID;
    std::string clientID;
    std::string clientHost;
    //! KIP-345 static membership: the durable instance id, empty for a dynamic
    //! member. Distinct members never share one.
    std::string groupInstanceId;
    //! Every (protocol name, metadata) pair the member offered, in the member's
    //! own preference order. The coordinator needs the whole list: the group's
    //! protocol is the one every member supports, chosen by a vote over that
    //! intersection (GroupMetadata.selectProtocol).
    std::vector<std::pair<std::string, std::vector<uint8_t>>> protocols;
    //! Metadata for the group's *selected* protocol. It is what a JoinGroup
    //! response hands the leader and what DescribeGroups reports, exactly like
    //! MemberMetadata.metadata(protocolName).
    std::vector<uint8_t> metadata;
    std::vector<std::string> subscriptions;
    int32_t sessionTimeout = 30000;
    std::chrono::steady_clock::time_point lastHeartbeat;
};

struct GroupDescription {
    std::string groupID;
    std::string state;
    std::string protocolType;
    std::string protocol;
    int32_t generation = 0;
    std::vector<GroupMember> members;
    int16_t error = 0;
};

struct JoinGroupResult {
    //! MEMBER_ID_REQUIRED (KIP-394) is returned in-band: the broker hands the
    //! client an id and the client immediately rejoins with it.
    int16_t error = 0;
    int32_t generation = 0;
    std::string leaderID;
    std::string memberID;
    std::vector<GroupMember> members;
    //! KIP-559 (v7+): the group's protocol type and the protocol the coordinator
    //! selected, echoed back to the member.
    std::string protocolType;
    std::string protocol;
    //! KIP-814 (v9+): the leader of a static member that rejoined a stable group
    //! without changing the protocol may skip running its assignor.
    bool skipAssignment = false;
};

//! One entry of the batched LeaveGroup (v3+) response. A member identified only
//! by its instance id (empty member id) is an administrative static-member
//! removal, exactly as Kafka allows.
struct LeaveMemberResult {
    std::string memberID;
    std::string groupInstanceId;
    int16_t error = 0;
};

//! One completed SyncGroup (KIP-559): the payload the calling member must
//! apply, plus the group's protocol type and name. Apache's SyncGroupResult
//! carries those as Options; `protocolKnown` is the same distinction, so an
//! error response (and every version below v5) reports null rather than "".
struct SyncGroupResult {
    std::vector<uint8_t> assignment;
    std::string protocolType;
    std::string protocolName;
    bool protocolKnown = false;
};

struct InitProducerResult {
    int16_t error = 0;
    int64_t producerID = -1;
    int16_t producerEpoch = -1;
};

class Broker {
public:
    explicit Broker(MQTT::Auth* auth = nullptr, int32_t brokerID = 1,
                    std::string stateFile = {}, size_t maxMessageBytes = 1024 * 1024,
                    size_t maxLogBytes = 1024LL * 1024 * 1024,
                    const std::string& advertisedHost = "localhost",
                    uint16_t advertisedPort = 9092,
                    bool allowTopicAutoCreate = true);

    int32_t brokerID() const { return id; }
    //! Stable cluster identifier (Kafka's cluster id). Apache generates a UUID
    //! at first startup; this broker has no cluster-wide configuration, so the
    //! id is a fixed string that every node reports identically.
    const std::string& clusterID() const;
    //! Defaults for every topic config key this broker understands. Keys a
    //! topic has not overridden are reported with these values and
    //! config_source=DEFAULT.
    static const std::map<std::string, std::string>& defaultTopicConfigs();
    const std::string& advertisedHost() const { return host; }
    uint16_t advertisedPort() const { return port; }
    size_t maxMessageBytes() const { return maxMessageSize; }

    void createTopic(const std::string& name, int32_t partitions, int16_t replicationFactor,
                     const std::map<std::string, std::string>& configs,
                     const std::string& username, bool validateOnly = false);
    void deleteTopic(const std::string& name, const std::string& username);
    std::vector<TopicMetadata> topics(const std::vector<std::string>& requested,
                                      bool allowAutoCreate, const std::string& username,
                                      bool allTopics = false);
    //! KIP-516 reverse lookup: Metadata v12 may name a topic by id instead of by
    //! name. Empty when no topic has that id.
    std::optional<std::string> topicNameForID(const std::vector<uint8_t>& id) const;
    //! KIP-430 authorized operations: the bitfield Metadata (v8+) and
    //! DescribeCluster report for a resource.
    int32_t aclAuthorizedOperations(const std::string& username, int8_t resourceType,
                                    const std::string& resourceName) const;
    std::vector<PartitionMetadata> partitions(const std::string& topic) const;
    void validatePartitionElection(const std::string& topic, int32_t partition,
                                   const std::string& username);
    //! KIP-841 AlterPartition (controller -> broker). Applies one partition's
    //! new ISR/leader/recovery state after the same epoch ordering checks
    //! KafkaController.tryProcessAlterPartition performs. The cluster action
    //! authorization and the broker id/epoch check happen in the handler.
    AlterPartitionResult alterPartition(const std::string& topic, int32_t partition,
                                        int32_t leaderEpoch, const std::vector<int32_t>& isr,
                                        int8_t leaderRecoveryState, int32_t partitionEpoch,
                                        int16_t requestVersion, const std::string& username);

    ProduceResult produce(const std::string& topic, int32_t partition,
                          std::vector<ProducedRecord>& records, int16_t requiredAcks,
                          const std::string& username, const std::string& transactionalID = {});
    FetchResult fetch(const std::string& topic, int32_t partition, int64_t offset,
                      int32_t maxBytes, const std::string& username,
                      bool readCommitted = false, int32_t currentLeaderEpoch = -1);
    OffsetResult listOffsets(const std::string& topic, int32_t partition,
                             int64_t timestamp, const std::string& username,
                             bool readCommitted = false, int32_t currentLeaderEpoch = -1);
    //! KIP-320 offset validation: the end offset of \p leaderEpoch. A
    //! \p currentLeaderEpoch newer than ours is UNKNOWN_LEADER_EPOCH, older is
    //! FENCED_LEADER_EPOCH; -1 skips the fence (legacy clients).
    EpochEndOffset lastOffsetForLeaderEpoch(const std::string& topic, int32_t partition,
                                            int32_t currentLeaderEpoch, int32_t leaderEpoch,
                                            const std::string& username);
    //! Transaction summaries for ListTransactions (API 66). \\p stateFilters
    //! holds wire state names; unknown names are reported back through
    //! \\p unknownStateFilters and filter nothing. An empty filter list means
    //! "every state". \\p durationFilterMs >= 0 keeps only transactions that
    //! started at least that many milliseconds ago (KIP-994); -1 disables it.
    std::vector<TransactionSummary> listTransactions(
        const std::vector<std::string>& stateFilters,
        const std::vector<int64_t>& producerIDFilters,
        int64_t durationFilterMs,
        std::vector<std::string>& unknownStateFilters,
        const std::string& username) const;
    //! DescribeTransactions (API 65) for one transactional id. Unknown ids
    //! answer TRANSACTIONAL_ID_NOT_FOUND the way Kafka's coordinator does.
    TransactionDescription describeTransaction(const std::string& transactionalID,
                                                const std::string& username) const;
    //! DescribeProducers (API 61): the producers that recently wrote to
    //! \p partitions, newest first. The producer state is rebuilt from the log
    //! the first time a partition is asked about after a restart, the same way
    //! Kafka's ProducerStateManager recovers from its segments.
    std::vector<PartitionProducers> describeProducers(
        const std::string& topic, const std::vector<int32_t>& partitions,
        const std::string& username);
    //! Directory that holds every partition log (DescribeLogDirs `log_dir`).
    std::string logDirectory() const;
    //! AlterConfigs (API 33): replace a topic's entire dynamic config set with
    //! the given entries. The topic must already exist; every key/value is
    //! validated with the same rules as CreateTopics. validateOnly checks
    //! without persisting.
    void alterTopicConfigs(const std::string& topic,
                           const std::vector<AlterConfigEntry>& configs,
                           bool validateOnly, const std::string& username);
    //! IncrementalAlterConfigs (API 44): apply per-key operations (SET/DELETE)
    //! to an existing topic's config without touching the others. APPEND and
    //! SUBTRACT are rejected because this broker's configs are all scalars.
    void incrementTopicConfigs(const std::string& topic,
                               const std::vector<AlterConfigEntry>& entries,
                               bool validateOnly, const std::string& username);
    //! Kafka ACL management (DescribeAcls/CreateAcls/DeleteAcls, APIs 29-31).
    //! The bindings live in the auth store; a mutation marks the state dirty and
    //! flushes the snapshot so an ACL survives a restart. Create is idempotent,
    //! as in Kafka.
    std::vector<MQTT::Auth::AclBinding> describeAcls(
        const MQTT::Auth::AclFilter& filter) const;
    bool createAcls(const std::vector<MQTT::Auth::AclBinding>& bindings);
    std::vector<MQTT::Auth::AclDeleteResult> deleteAcls(
        const std::vector<MQTT::Auth::AclFilter>& filters);
    //! True when the caller lacks the cluster operation. DescribeAcls is gated
    //! on CLUSTER DESCRIBE, Create/DeleteAcls on CLUSTER ALTER, mirroring
    //! Apache's authorizeClusterOperation(request, ...).
    bool aclClusterForbidden(const std::string& username,
                             MQTT::Auth::KafkaOperation operation) const;
    //! Per-partition disk usage for DescribeLogDirs. An empty \p requested with
    //! \p allTopics lists everything; a topic mapped to an empty partition list
    //! means all of that topic's partitions. Topics the caller may not describe
    //! are omitted, matching how Metadata filters them.
    std::vector<LogDirPartitionInfo> logDirInfo(
        const std::map<std::string, std::vector<int32_t>>& requested, bool allTopics,
        const std::string& username) const;

    //! KIP-360 aware InitProducerId. A producer may present the id and epoch it
    //! already holds to resume after a recoverable error; only the current pair
    //! is allowed to bump the epoch, everything else is PRODUCER_FENCED. A null
    //! transactional id (plain idempotent producer) always gets a fresh id.
    InitProducerResult initProducerID(const std::string& transactionalID,
                                      int32_t transactionTimeoutMs,
                                      const std::string& clientID,
                                      const std::string& username = {},
                                      int64_t expectedProducerID = -1,
                                      int16_t expectedEpoch = -1);
    //! \c internal marks an AddPartitionsToTxn v4+ request that came from a
    //! broker: Kafka already gated it on cluster ACTION, so the per-transaction
    //! and per-topic authorization checks are skipped.
    std::map<std::pair<std::string, int32_t>, int16_t> addPartitionsToTxn(
        const std::string& transactionalID, int64_t producerID, int16_t producerEpoch,
        const std::vector<std::pair<std::string, std::vector<int32_t>>>& partitions,
        const std::string& username, bool internal = false);
    void addOffsetsToTxn(const std::string& transactionalID, int64_t producerID,
                         int16_t producerEpoch, const std::string& group,
                         const std::string& username);
    void txnOffsetCommit(const std::string& transactionalID, int64_t producerID,
                         int16_t producerEpoch, int32_t generation,
                         const std::string& memberID, const std::string& groupInstanceID,
                         const std::string& group,
                         const std::string& topic, int32_t partition, int64_t offset,
                         const std::string& username);
    //! KIP-890 part 2 / AddPartitionsToTxn v4+ VerifyOnly: the coordinator asks
    //! the (single) partition owner whether these partitions are still part of
    //! the producer's transaction. It does not mutate anything.
    std::map<std::pair<std::string, int32_t>, int16_t> verifyPartitionsInTxn(
        const std::string& transactionalID, int64_t producerID, int16_t producerEpoch,
        const std::vector<std::pair<std::string, std::vector<int32_t>>>& partitions,
        const std::string& username, bool internal = false);
    void endTxn(const std::string& transactionalID, int64_t producerID,
                int16_t producerEpoch, bool commit, const std::string& username);
    std::map<std::pair<std::string, int32_t>, int16_t> writeTxnMarkers(
        int64_t producerID, int16_t producerEpoch, int32_t coordinatorEpoch, bool commit,
        const std::vector<std::pair<std::string, std::vector<int32_t>>>& partitions,
        const std::string& username);

    //! GroupCoordinator.handleCommitOffsets + validateOffsetCommit: commits are
    //! keyed by group, checked against the group's current membership and
    //! generation, and only CompletingRebalance refuses a validated commit.
    void commitOffset(const std::string& group, int32_t generation,
                      const std::string& memberID, const std::string& topic,
                      int32_t partition, int64_t offset, const std::string& username,
                      int32_t leaderEpoch = -1, const std::string& groupInstanceId = {});
    //! KafkaApis.handleOffsetFetchRequest(FromCoordinator): an empty partition
    //! list means "every offset of this group", and topics the caller may not
    //! DESCRIBE are then dropped from the answer entirely. A named topic that
    //! is not authorized comes back as TOPIC_AUTHORIZATION_FAILED instead.
    std::map<std::pair<std::string, int32_t>, OffsetResult>
    fetchOffsets(const std::string& group,
                 const std::vector<std::pair<std::string, int32_t>>& partitions,
                 const std::string& username, bool requireStable = false);
    //! Group-level status for OffsetFetch v8+, which reports a bad group id or
    //! a denied DESCRIBE once per group instead of on every partition. Returns
    //! Error::NONE when the group may be described.
    int16_t groupFetchStatus(const std::string& group, const std::string& username) const;

    std::string findCoordinator() const;
    //! FindCoordinator (API 10). \p keyType is 0 for a group and 1 for a
    //! transactional id, exactly CoordinatorType.GROUP/TRANSACTION; anything
    //! else is answered with UNKNOWN_SERVER_ERROR because Kafka's
    //! CoordinatorType.forId throws on it. A denied DESCRIBE yields
    //! GROUP_AUTHORIZATION_FAILED or TRANSACTIONAL_ID_AUTHORIZATION_FAILED and
    //! a cleared endpoint, mirroring KafkaApis.getCoordinator's Node.noNode.
    CoordinatorResult coordinatorFor(int8_t keyType, const std::string& key,
                                     const std::string& username) const;
    JoinGroupResult joinGroup(const std::string& group, const std::string& memberID,
                              const std::string& clientID, const std::string& clientHost,
                              int32_t sessionTimeout, int32_t heartbeatInterval,
                              const std::string& protocolType, const std::string& protocol,
                              int32_t rebalanceTimeout,
                              const std::vector<uint8_t>& metadata,
                              const std::string& username = {});
    //! joinGroup with an explicit delayed-join window: a JoinGroup that
    //! starts a rebalance waits \p delayedJoin (capped by the rebalance
    //! timeout) for further members before the member list is frozen. The
    //! network handler passes the broker's configured window; tests pass
    //! zero (or a chosen value) to keep control of timing.
    JoinGroupResult joinGroupWith(const std::string& group, const std::string& memberID,
                                  const std::string& clientID, const std::string& clientHost,
                                  int32_t sessionTimeout, int32_t heartbeatInterval,
                                  const std::string& protocolType, const std::string& protocol,
                                  int32_t rebalanceTimeout,
                                  const std::vector<uint8_t>& metadata,
                                  const std::string& username,
                                  std::chrono::milliseconds delayedJoin,
                                  const std::string& groupInstanceId = {},
                                  bool requireKnownMemberId = false,
                                  const std::vector<std::pair<std::string, std::vector<uint8_t>>>&
                                      protocols = {},
                                  bool supportSkippingAssignment = false);
    void heartbeatGroup(const std::string& group, const std::string& memberID,
                        int32_t generation, const std::string& username = {},
                        const std::string& groupInstanceId = {});
    void leaveGroup(const std::string& group, const std::string& memberID,
                    const std::string& username = {});
    //! Batched LeaveGroup (v3+): every identity is removed independently and
    //! gets its own error (UNKNOWN_MEMBER_ID for an unknown member, NONE
    //! otherwise). The group only rebalances when at least one removal
    //! succeeded. A static member may be addressed by instance id alone.
    std::vector<LeaveMemberResult> leaveGroupMembers(
        const std::string& group,
        const std::vector<std::pair<std::string, std::string>>& members,
        const std::string& username = {});
    //! DescribeGroups v3+ authorized-operations bitmask for one group: READ,
    //! WRITE, DELETE and DESCRIBE as AclOperation bit positions.
    int32_t groupAuthorizedOperations(const std::string& group,
                                      const std::string& username) const;
    //! Complete one member's SyncGroup. Only the leader's body is honoured, and
    //! only while the group is CompletingRebalance; a member that syncs a stable
    //! group gets the stored assignment back unchanged (Apache's Stable branch).
    //! \p protocolType/\p protocolName are the KIP-559 echoes a v5 request
    //! carries; empty means "not sent" and skips the consistency check.
    SyncGroupResult syncGroup(
        const std::string& group, const std::string& memberID, int32_t generation,
        std::vector<std::pair<std::string, std::vector<uint8_t>>> assignments,
        const std::string& username = {}, const std::string& groupInstanceId = {},
        const std::string& protocolType = {}, const std::string& protocolName = {});
    std::vector<uint8_t> memberAssignment(const std::string& group,
                                          const std::string& memberID,
                                          int32_t generation);
    std::vector<GroupDescription> describeGroups(const std::vector<std::string>& groups,
                                                 const std::string& username = {});
    //! DeleteGroups (API 42): drops the named groups together with their
    //! committed offsets. A group that still has members is refused with
    //! NON_EMPTY_GROUP, matching Kafka's coordinator, and an unknown group is
    //! GROUP_ID_NOT_FOUND; the ACL check is reported per group.
    std::map<std::string, int16_t> deleteGroups(const std::vector<std::string>& groups,
                                                const std::string& username = {});
    //! OffsetDelete (API 47): removes the committed offsets of the given
    //! topic-partitions for a group. Returns the group-level error plus the
    //! per-partition results, following Kafka's coordinator: an empty group
    //! drops every requested offset, a consumer group that is still
    //! subscribed to a topic answers GROUP_SUBSCRIBED_TO_TOPIC for it, and any
    //! other non-empty group is refused with NON_EMPTY_GROUP.
    struct OffsetDeleteResult {
        int16_t error = 0;
        std::map<std::pair<std::string, int32_t>, int16_t> partitions;
    };
    OffsetDeleteResult deleteGroupOffsets(
        const std::string& group,
        const std::vector<std::pair<std::string, int32_t>>& partitions,
        const std::string& username = {});

    OffsetResult deleteRecords(const std::string& topic, int32_t partition,
                               int64_t beforeOffset, const std::string& username = {});
    void createPartitions(const std::string& topic, int32_t newCount,
                          const std::string& username = {}, bool validateOnly = false);

    bool load();
    bool flush();

    //! The delayed-join window used by the network handler's JoinGroup.
    //! Configured by the server at startup; not part of the Kafka protocol.
    void setDelayedJoinWindow(std::chrono::milliseconds window) { delayedJoinWindow = window; }
    std::chrono::milliseconds delayedJoinWindowValue() const { return delayedJoinWindow; }

    //! Ask delayed handlers to return immediately. Fetch long-polls in 10 ms
    //! slices for up to fetch.max.wait.ms; without this a shutdown would wait
    //! out the longest pending poll before the worker pool could be joined.
    void beginShutdown() { shutdownRequested.store(true, std::memory_order_release); }
    bool shuttingDown() const { return shutdownRequested.load(std::memory_order_acquire); }

    void failNextFileSyncForTest() { failNextFileSync = true; }
    void failNextDirectorySyncForTest() { failNextDirectorySync = true; }

private:
    struct Partition {
        // On-disk segmented log is the authoritative record store; only the
        // small per-partition metadata stays in memory.
        PartitionLog log;
        int64_t timestamp = -1;
        std::vector<AbortedTransaction> abortedTransactions;
        // Wall-clock of the last compaction attempt (throttles the cleaner).
        int64_t lastCompactionMs = 0;
        //! Current leader epoch (KIP-320). Single broker: stays 0.
        int32_t leaderEpoch = 0;
        //! KIP-704: 0 = RECOVERED, 1 = RECOVERING. Single broker never
        //! enters recovery, but AlterPartition tracks the value it accepted.
        int8_t leaderRecoveryState = 0;
        //! KIP-841: monotonic version of the ISR/leader state, bumped by every
        //! accepted AlterPartition. Controller-driven, so it is not persisted:
        //! a restart lets the controller re-seed it.
        int32_t partitionEpoch = 0;
        //! epoch -> first offset written under that epoch. The end offset of an
        //! epoch is the start offset of the next one; the newest epoch ends at
        //! the log end offset. Persisted; seeded with the initial epoch.
        std::map<int32_t, int64_t> epochStarts{{0, 0}};
        //! Last record each producer wrote here (DescribeProducers). Not
        //! persisted: rebuilt from the log on first use, like Kafka.
        std::map<int64_t, PartitionProducerState> producerStates;
        bool producerStatesLoaded = false;
    };
    struct Topic {
        std::string name;
        std::map<std::string, std::string> configs;
        std::map<int32_t, Partition> partitions;
    };
    struct ProducerState {
        enum class Stage { EMPTY, ONGOING };
        //! True when the producer was created with a transactional id. Plain
        //! idempotent producers live under a "client:<id>" key and must stay
        //! invisible to the transaction APIs.
        bool transactional = false;
        int64_t producerID = -1;
        int16_t producerEpoch = -1;
        Stage stage = Stage::EMPTY;
        int32_t transactionTimeoutMs = 0;
        int64_t transactionStartedAt = 0;
        std::map<std::pair<std::string, int32_t>, int64_t> partitionOffsets;
        std::set<std::pair<std::string, int32_t>> addedPartitions;
        std::set<std::string> pendingGroups;
        std::map<std::tuple<std::string, std::string, int32_t>, int64_t> pendingOffsets;
    };
    struct SequenceState {
        int16_t producerEpoch = -1;
        int32_t nextSequence = 0;
        std::map<int32_t, int64_t> offsets;
    };
    struct Group {
        enum class State { EMPTY, PREPARING_REBALANCE, COMPLETING_REBALANCE, STABLE, DEAD };
        std::string protocolType;
        std::string protocol;
        int32_t generation = 0;
        int32_t rebalanceTimeout = 30000;
        std::string leader;
        State state = State::EMPTY;
        //! When the group entered PREPARING_REBALANCE, i.e. the start of the
        //! delayed-join window. A JoinGroup that starts a rebalance waits so
        //! members that missed the previous generation can rejoin before the
        //! leader is chosen and the member list is frozen - the delayed join
        //! Apache Kafka runs instead of completing every rebalance with the
        //! single member that happened to arrive first.
        std::chrono::steady_clock::time_point rebalanceStartedAt{};
        std::map<std::string, GroupMember> members;
        std::map<std::pair<std::string, int32_t>, CommittedOffset> offsets;
        std::optional<std::vector<std::pair<std::string, std::vector<uint8_t>>>> assignments;
    };

    MQTT::Auth* auth;
    int32_t id;
    std::string stateFile;
    size_t maxMessageSize;
    size_t maxLogSize;
    std::string host;
    uint16_t port;
    //! auto.create.topics.enable: whether an unknown topic name is created on
    //! the fly by Produce/Metadata. On by default (matching the historical
    //! behaviour of this broker and Apache Kafka's classic default); setting
    //! FLOWMQ_KAFKA_AUTO_CREATE_TOPICS=0 makes both requests answer
    //! UNKNOWN_TOPIC_OR_PARTITION for unknown topics instead.
    bool allowTopicAutoCreate;
    mutable std::mutex mutex;
    std::condition_variable groupChanged;
    std::map<std::string, Topic> topicMap;
    std::map<std::string, Group> groups;
    std::map<std::string, ProducerState> producerStates;
    std::map<std::tuple<std::string, int32_t, int64_t>, SequenceState> sequences;
    std::map<int64_t, int16_t> producerEpochs;
    int64_t nextProducerID = 1;
    bool dirty = false;
    // Fingerprint of the last snapshot that reached disk, and whether one has
    // ever been written. Together they let `flushLocked` skip the expensive
    // temp-file + rename rewrite when only the offsets moved.
    uint32_t lastStateFingerprint = 0;
    bool statePersisted = false;
    mutable int64_t offsetCheckpointGeneration = 0;
    mutable bool failNextFileSync = false;
    mutable bool failNextDirectorySync = false;
    //! JoinGroup delayed-join window (see joinGroupWith); defaults to zero,
    //! which reproduces the historical immediate-rebalance behaviour.
    std::chrono::milliseconds delayedJoinWindow{0};
    std::atomic<bool> shutdownRequested{false};

    Topic& requireTopic(const std::string& name, const std::string& username, bool write);
    void checkWritePermission(const std::string& topic, const std::string& username) const;
    void checkReadPermission(const std::string& topic, const std::string& username) const;
    //! DeleteRecords is gated on DELETE of the topic (KafkaApis authorizes DELETE
    //! before it touches the partition), which is neither READ nor WRITE.
    void checkDeletePermission(const std::string& topic, const std::string& username) const;
    void checkGroupPermission(const std::string& group, const std::string& username,
                              MQTT::Auth::KafkaOperation operation) const;
    void checkClusterPermission(const std::string& username) const;
    void enforceRetentionLocked(Topic& topic, Partition& partition,
                                std::vector<Record>* removed = nullptr);
    ProduceResult appendLocked(Topic& topic, Partition& partition,
                               std::vector<ProducedRecord>& records,
                               const std::string& transactionalID = {});
    //! Fold one appended record into the partition's producer state.
    void noteProducerRecordLocked(Partition& partition, const Record& record);
    //! Rebuild the producer state by scanning the log, once per partition per
    //! broker lifetime.
    void loadProducerStatesLocked(Partition& partition);
    ProducerState& requireProducerLocked(const std::string& transactionalID,
                                         int64_t producerID, int16_t producerEpoch,
                                         const std::string& username);
    ProducerState& findTransactionProducerLocked(const std::string& transactionalID,
                                                int64_t producerID, int16_t producerEpoch);
    //! TransactionCoordinator's lookup: an id with no metadata, or a mismatched
    //! producer id, is INVALID_PRODUCER_ID_MAPPING (49), while an epoch mismatch
    //! is PRODUCER_FENCED. Keep this distinct from requireProducerLocked(), whose
    //! UNKNOWN_PRODUCER_ID is what the produce path reports.
    ProducerState& requireTransactionProducerLocked(const std::string& transactionalID,
                                                    int64_t producerID,
                                                    int16_t producerEpoch,
                                                    const std::string& username);
    int16_t checkSequenceLocked(const std::string& topic, int32_t partition,
                                const std::vector<ProducedRecord>& records,
                                int64_t& duplicateBaseOffset);
    void recordSequenceLocked(const std::string& topic, int32_t partition,
                              const std::vector<ProducedRecord>& records,
                              int64_t baseOffset);
    int64_t lastStableOffsetLocked(const Topic& topic, const Partition& partition) const;
    void appendTxnMarkerLocked(Topic& topic, Partition& partition,
                               const ProducerState& producer, const std::string& transactionalID,
                               int64_t firstOffset, bool commit);
    void finishTxnLocked(const std::string& transactionalID, ProducerState& producer, bool commit,
                         const std::set<std::pair<std::string, int32_t>>* selected = nullptr);
    bool flushLocked(bool forceCompaction = false);
    //! GroupCoordinator.validateCurrentMember: the request's instance id, when
    //! present, is resolved against the live static members first (unknown
    //! instance -> UNKNOWN_MEMBER_ID, someone else's instance ->
    //! FENCED_INSTANCE_ID); without one only the member id has to exist.
    int16_t validateCurrentMemberLocked(const Group& state, const std::string& memberID,
                                        const std::string& groupInstanceId) const;
    //! GroupMetadata.supportsProtocols: an empty group only needs a non-empty
    //! type and protocol list; otherwise the type has to match and at least one
    //! offered protocol has to be supported by *every* current member.
    bool supportsProtocolsLocked(
        const Group& state, const std::string& protocolType,
        const std::vector<std::pair<std::string, std::vector<uint8_t>>>& protocols) const;
    //! Protocols every current member offers (GroupMetadata.candidateProtocols).
    std::set<std::string> commonProtocolsLocked(const Group& state) const;
    //! GroupMetadata.selectProtocol: each member votes for its most preferred
    //! candidate and the majority wins. Apache's tie-break is arbitrary (the
    //! iteration order of a hash map); this one prefers the lexicographically
    //! smallest name so the choice is reproducible.
    std::string selectProtocolLocked(const Group& state) const;
    void expireGroupsLocked();
    void expireTransactionsLocked();
    bool writeSnapshot(const std::string& path) const;
    bool writeOffsetCheckpoint(const std::string& path) const;
    uint32_t stateFingerprint() const;
    std::string recordLogPath() const;
    std::string logRoot() const;
    int64_t logSegmentBytes() const;
    int64_t topicSegmentBytes(const Topic& topic) const;
    bool openNewPartitions(Topic& topic, int32_t first, int32_t end);
    void removeTopicLogs(Topic& topic);
    bool openPartitionLogs(std::map<std::string, Topic>& topics, int64_t segmentBytes);
};

} // namespace Kafka

#endif
