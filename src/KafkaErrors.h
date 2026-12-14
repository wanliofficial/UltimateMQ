#ifndef KAFKA_ERRORS_H
#define KAFKA_ERRORS_H

#include <cstdint>

namespace Kafka {

namespace Error {
constexpr int16_t NONE = 0;
constexpr int16_t OFFSET_OUT_OF_RANGE = 1;
constexpr int16_t CORRUPT_MESSAGE = 2;
constexpr int16_t UNKNOWN_TOPIC_OR_PARTITION = 3;
constexpr int16_t INVALID_FETCH_SIZE = 4;
constexpr int16_t LEADER_NOT_AVAILABLE = 5;
constexpr int16_t NOT_LEADER_FOR_PARTITION = 6;
constexpr int16_t REQUEST_TIMED_OUT = 7;
constexpr int16_t BROKER_NOT_AVAILABLE = 8;
constexpr int16_t REPLICA_NOT_AVAILABLE = 9;
constexpr int16_t MESSAGE_TOO_LARGE = 10;
constexpr int16_t OFFSET_METADATA_TOO_LARGE = 12;
constexpr int16_t COORDINATOR_LOAD_IN_PROGRESS = 14;
constexpr int16_t COORDINATOR_NOT_AVAILABLE = 15;
constexpr int16_t NOT_COORDINATOR = 16;
constexpr int16_t INVALID_TOPIC = 17;
constexpr int16_t RECORD_LIST_TOO_LARGE = 18;
constexpr int16_t NOT_ENOUGH_REPLICAS = 19;
constexpr int16_t NOT_ENOUGH_REPLICAS_AFTER_APPEND = 20;
constexpr int16_t INVALID_REQUIRED_ACKS = 21;
constexpr int16_t ILLEGAL_GENERATION = 22;
constexpr int16_t INCONSISTENT_GROUP_PROTOCOL = 23;
constexpr int16_t INVALID_GROUP_ID = 24;
constexpr int16_t UNKNOWN_MEMBER_ID = 25;
constexpr int16_t INVALID_SESSION_TIMEOUT = 26;
constexpr int16_t REBALANCE_IN_PROGRESS = 27;
constexpr int16_t INVALID_COMMIT_OFFSET_SIZE = 28;
constexpr int16_t TOPIC_AUTHORIZATION_FAILED = 29;
constexpr int16_t GROUP_AUTHORIZATION_FAILED = 30;
constexpr int16_t CLUSTER_AUTHORIZATION_FAILED = 31;
constexpr int16_t INVALID_TIMESTAMP = 32;
constexpr int16_t UNSUPPORTED_SASL_MECHANISM = 33;
constexpr int16_t ILLEGAL_SASL_STATE = 34;
constexpr int16_t UNSUPPORTED_VERSION = 35;
constexpr int16_t TOPIC_ALREADY_EXISTS = 36;
constexpr int16_t INVALID_PARTITIONS = 37;
constexpr int16_t INVALID_REPLICATION_FACTOR = 38;
constexpr int16_t INVALID_REPLICA_ASSIGNMENT = 39;
constexpr int16_t INVALID_CONFIG = 40;
constexpr int16_t NOT_CONTROLLER = 41;
constexpr int16_t INVALID_REQUEST = 42;
constexpr int16_t UNSUPPORTED_FOR_MESSAGE_FORMAT = 43;
constexpr int16_t INVALID_PRECONDITION = 44;
constexpr int16_t UNKNOWN_SERVER_ERROR = -1;
constexpr int16_t OUT_OF_ORDER_SEQUENCE_NUMBER = 45;
constexpr int16_t INVALID_PRODUCER_EPOCH = 47;
//! KIP-360: a newer producer incarnation owns the transactional id (the
//! richer successor of INVALID_PRODUCER_EPOCH, which older clients still get).
constexpr int16_t PRODUCER_FENCED = 90;
constexpr int16_t INVALID_TXN_STATE = 48;
constexpr int16_t INVALID_TXN_TIMEOUT = 50;
constexpr int16_t CONCURRENT_TRANSACTIONS = 51;
constexpr int16_t TRANSACTIONAL_ID_NOT_FOUND = 105;
//! The transactional id has no metadata for this producer id. Apache's
//! TransactionCoordinator returns this (not UNKNOWN_PRODUCER_ID) when the id
//! exists but the request presents a producer id it never handed out.
constexpr int16_t INVALID_PRODUCER_ID_MAPPING = 49;
constexpr int16_t FENCED_LEADER_EPOCH = 74;
constexpr int16_t UNKNOWN_LEADER_EPOCH = 75;
//! KIP-841 AlterPartition: the request names a broker (or broker epoch) this
//! node no longer is, so the controller must be rediscovered.
constexpr int16_t STALE_BROKER_EPOCH = 77;
//! The new ISR contains a replica that is not online (KIP-841).
constexpr int16_t INELIGIBLE_REPLICA = 107;
//! The controller rejected the ISR update because its ZK/KRaft version moved.
constexpr int16_t INVALID_UPDATE_VERSION = 95;
//! Pre-KIP-841 answer for an ineligible ISR: the broker did not attempt the
//! operation, which the leader retries.
constexpr int16_t OPERATION_NOT_ATTEMPTED = 55;
constexpr int16_t SASL_AUTHENTICATION_FAILED = 58;
constexpr int16_t UNKNOWN_PRODUCER_ID = 59;
constexpr int16_t NON_EMPTY_GROUP = 68;
constexpr int16_t GROUP_ID_NOT_FOUND = 69;
constexpr int16_t GROUP_SUBSCRIBED_TO_TOPIC = 86;
constexpr int16_t UNKNOWN_COMPRESSION_TYPE = 76;
//! KIP-394 (JoinGroup v4+): the member must first obtain a broker-assigned id.
constexpr int16_t MEMBER_ID_REQUIRED = 79;
//! KIP-345: a static member's instance id maps to a different live member.
constexpr int16_t FENCED_INSTANCE_ID = 82;
constexpr int16_t INVALID_RECORD = 87;
constexpr int16_t UNSTABLE_OFFSET_COMMIT = 88;
constexpr int16_t INVALID_TIMESTAMP_RECORD = 89;
constexpr int16_t TRANSACTIONAL_ID_AUTHORIZATION_FAILED = 53;
//! KIP-516: a Metadata v12 lookup by topic id found no topic with that id.
constexpr int16_t UNKNOWN_TOPIC_ID = 100;
//! KIP-890 part 1: the partition was never added to the producer's ongoing
//! transaction. Produce v11 surfaces this code directly; older versions fold it
//! into INVALID_TXN_STATE so pre-3.8 clients keep their retry behaviour.
constexpr int16_t TRANSACTION_ABORTABLE = 120;
//! KIP-405 / Fetch v14+: the requested offset was moved to tiered storage. This
//! broker keeps every log locally, so the code exists only to match 3.8's table.
constexpr int16_t OFFSET_MOVED_TO_TIERED_STORAGE = 109;
} // namespace Error

} // namespace Kafka

#endif
