#include <gtest/gtest.h>
#include "../src/KafkaBroker.h"
#include "../src/KafkaErrors.h"
#include "../src/KafkaWire.h"
#include <cstdio>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>
#include <unistd.h>

namespace Kafka {
namespace {

std::string temporaryStatePath() {
    return (std::filesystem::temp_directory_path() /
            ("flowmq-kafka-test-" + std::to_string(::getpid()) + ".state"))
        .string();
}

//! Joins a group the way a real client does: the first contact carries the empty
//! member id, because only that may create the group (getOrMaybeCreateGroup).
//! A stale id pointing at a group that no longer exists is UNKNOWN_MEMBER_ID.
JoinGroupResult joinAs(Broker& broker, const std::string& group, const std::string& clientID,
                       const std::vector<uint8_t>& metadata = {1, 2, 3},
                       const std::string& protocolType = "consumer",
                       const std::string& protocol = "range",
                       const std::string& instance = {},
                       const std::vector<std::pair<std::string, std::vector<uint8_t>>>& protocols =
                           {},
                       const std::string& username = {},
                       const std::string& memberID = {}) {
    return broker.joinGroupWith(group, memberID, clientID, "127.0.0.1", 10000, 3000, protocolType,
                                protocol, 10000, metadata, username,
                                std::chrono::milliseconds(0), instance, false, protocols);
}

std::vector<std::pair<std::string, std::vector<uint8_t>>> groupAssignment(
    const std::vector<std::string>& members) {
    std::vector<std::pair<std::string, std::vector<uint8_t>>> assignments;
    for (const std::string& member : members) {
        Writer writer;
        writer.writeInt16(0);
        writer.writeArrayLength(1);
        writer.writeString("events");
        writer.writeArrayLength(1);
        writer.writeInt32(0);
        writer.writeNullableBytes(nullptr);
        assignments.emplace_back(member, writer.finish());
    }
    return assignments;
}

} // namespace

TEST(KafkaBrokerTest, ProducesAndFetchesOrderedRecords) {
    Broker broker;
    broker.createTopic("events", 2, 1, {}, {});
    std::vector<ProducedRecord> records;
    records.push_back({std::vector<uint8_t>{'k'}, std::vector<uint8_t>{'a'}, 1000, {}});
    records.push_back({std::nullopt, std::vector<uint8_t>{'b'}, 1001, {}});
    const ProduceResult produced = broker.produce("events", 0, records, 1, {});
    EXPECT_EQ(produced.error, Error::NONE);
    EXPECT_EQ(produced.baseOffset, 0);

    const FetchResult fetched = broker.fetch("events", 0, 0, 1024, {});
    EXPECT_EQ(fetched.error, Error::NONE);
    ASSERT_EQ(fetched.records.size(), 2U);
    EXPECT_EQ(fetched.records[0].offset, 0);
    EXPECT_EQ(fetched.records[0].value, std::optional<std::vector<uint8_t>>(std::vector<uint8_t>{'a'}));
    EXPECT_FALSE(fetched.records[1].key.has_value());
    EXPECT_EQ(fetched.highWatermark, 2);
    EXPECT_EQ(broker.listOffsets("events", 0, -1, {}).offset, 2);
    EXPECT_EQ(broker.listOffsets("events", 0, -2, {}).offset, 0);
    // KIP-734 (-3) is the record with the largest timestamp, and KIP-405 (-4)
    // the local log start offset; without tiered storage -4 equals earliest.
    const OffsetResult maxTimestamp = broker.listOffsets("events", 0, -3, {});
    EXPECT_EQ(maxTimestamp.error, Error::NONE);
    EXPECT_EQ(maxTimestamp.offset, 1);
    EXPECT_EQ(maxTimestamp.timestamp, 1001);
    const OffsetResult localStart = broker.listOffsets("events", 0, -4, {});
    EXPECT_EQ(localStart.error, Error::NONE);
    EXPECT_EQ(localStart.offset, 0);
    EXPECT_EQ(localStart.timestamp, -1);
    // Timestamp lookups that match nothing report the unknown pair, not an
    // error: offsets_for_times relies on -1/-1.
    const OffsetResult future = broker.listOffsets("events", 0, 5000, {});
    EXPECT_EQ(future.error, Error::NONE);
    EXPECT_EQ(future.offset, -1);
    EXPECT_EQ(future.timestamp, -1);
    EXPECT_EQ(broker.listOffsets("events", 0, -1, {}).error, Error::NONE);
    // KIP-320: ListOffsets v4+ fences the caller's leader epoch like fetch.
    EXPECT_EQ(broker.listOffsets("events", 0, -2, {}, false, 1).error,
              Error::UNKNOWN_LEADER_EPOCH);
    EXPECT_EQ(broker.listOffsets("events", 0, -2, {}, false, 0).error, Error::NONE);
    EXPECT_EQ(broker.fetch("events", 0, 3, 1024, {}).error, Error::OFFSET_OUT_OF_RANGE);

    // KIP-320 (Fetch v9+): a caller whose current leader epoch is ahead of ours
    // is told to refresh metadata; -1 skips the fence for legacy clients.
    EXPECT_EQ(broker.fetch("events", 0, 0, 1024, {}, false, 1).error,
              Error::UNKNOWN_LEADER_EPOCH);
    EXPECT_EQ(broker.fetch("events", 0, 0, 1024, {}, false, 0).error, Error::NONE);
    EXPECT_EQ(broker.fetch("events", 0, 0, 1024, {}, false, -1).error, Error::NONE);
}

TEST(KafkaBrokerTest, OffsetCheckpointSurvivesRestartWithoutStateRewrite) {
    const std::string path = temporaryStatePath();
    std::filesystem::remove(path);
    {
        Broker writer(nullptr, 1, path);
        writer.createTopic("events", 1, 1, {}, {});
        std::vector<ProducedRecord> records;
        records.push_back({std::nullopt, std::vector<uint8_t>{'v'}, 1000, {}});
        ASSERT_EQ(writer.produce("events", 0, records, 1, {}).error, Error::NONE);
        ASSERT_TRUE(writer.flush());
    }
    {
        Broker reader(nullptr, 1, path);
        ASSERT_TRUE(reader.load());
        EXPECT_EQ(reader.fetch("events", 0, 0, 1024, {}).records.size(), 1U);
    }
    std::filesystem::remove(path);
}

TEST(KafkaBrokerTest, TornOffsetCheckpointFallsBackToSnapshotOffsets) {
    const std::string path = temporaryStatePath();
    const std::string checkpoint = path + ".offset";
    std::filesystem::remove(path);
    {
        Broker writer(nullptr, 1, path);
        writer.createTopic("events", 1, 1, {}, {});
        std::vector<ProducedRecord> records;
        records.push_back({std::nullopt, std::vector<uint8_t>{'v'}, 1000, {}});
        ASSERT_EQ(writer.produce("events", 0, records, 1, {}).error, Error::NONE);
        ASSERT_TRUE(writer.flush());
        ASSERT_TRUE(std::filesystem::exists(checkpoint));

        // A checkpoint torn by a crash must not poison recovery: the offsets
        // embedded in the snapshot still describe the log.
        std::ifstream in(checkpoint, std::ios::binary | std::ios::ate);
        const std::streamoff size = in.tellg();
        in.clear();
        in.seekg(0);
        std::string bytes(static_cast<size_t>(size), '\0');
        in.read(bytes.data(), static_cast<std::streamsize>(size));
        std::ofstream out(checkpoint, std::ios::binary | std::ios::trunc);
        out.write(bytes.data(), std::max<std::streamsize>(0, size - 12));
        out.close();

        Broker reader(nullptr, 1, path);
        ASSERT_TRUE(reader.load());
        EXPECT_EQ(reader.fetch("events", 0, 0, 1024, {}).records.size(), 1U);
    }
    std::filesystem::remove(path);
}

TEST(KafkaBrokerTest, IdempotentDuplicateReturnsOriginalOffset) {
    Broker broker;
    broker.createTopic("events", 1, 1, {}, {});
    const auto producer = broker.initProducerID({}, 0, "client");
    ASSERT_EQ(producer.error, Error::NONE);
    std::vector<ProducedRecord> records;
    records.push_back({std::nullopt, std::vector<uint8_t>{'v'}, 1000, {},
                       producer.producerID, producer.producerEpoch, 0});
    EXPECT_EQ(broker.produce("events", 0, records, 1, {}).baseOffset, 0);
    EXPECT_EQ(broker.produce("events", 0, records, 1, {}).baseOffset, 0);
    EXPECT_EQ(broker.fetch("events", 0, 0, 1024, {}).highWatermark, 1);
}

TEST(KafkaBrokerTest, RejectsInvalidTopologyAndOversizedRecords) {
    Broker broker(nullptr, 1, {}, 16);
    EXPECT_THROW(broker.createTopic("bad/topic", 1, 1, {}, {}), BrokerError);
    EXPECT_THROW(broker.createTopic("events", 0, 1, {}, {}), BrokerError);
    EXPECT_THROW(broker.createTopic("events", 1, 2, {}, {}), BrokerError);
    broker.createTopic("events", 1, 1, {}, {});
    EXPECT_THROW(broker.createTopic("events", 1, 1, {}, {}), BrokerError);
    std::vector<ProducedRecord> records;
    records.push_back({std::nullopt, std::vector<uint8_t>(17, 'x'), -1, {}});
    EXPECT_EQ(broker.produce("events", 0, records, 1, {}).error, Error::MESSAGE_TOO_LARGE);
}

TEST(KafkaBrokerTest, CommittedOffsetLeaderEpochSurvivesRestart) {
    // KIP-320: the leader epoch a consumer commits with rides along with the
    // offset, so OffsetFetch v5+ can hand it back after a restart.
    const std::string path = temporaryStatePath();
    std::remove(path.c_str());
    {
        Broker writer(nullptr, 7, path);
        writer.createTopic("events", 1, 1, {}, {});
        writer.commitOffset("group", -1, "", "events", 0, 5, {}, 12);
        const OffsetResult stored = writer.fetchOffsets("group", {{"events", 0}}, {}).at({"events", 0});
        EXPECT_EQ(stored.offset, 5);
        EXPECT_EQ(stored.leaderEpoch, 12);
        ASSERT_TRUE(writer.flush());
    }
    {
        Broker reader(nullptr, 7, path);
        ASSERT_TRUE(reader.load());
        const OffsetResult stored = reader.fetchOffsets("group", {{"events", 0}}, {}).at({"events", 0});
        EXPECT_EQ(stored.offset, 5);
        EXPECT_EQ(stored.leaderEpoch, 12);
    }
    std::remove(path.c_str());
}

TEST(KafkaBrokerTest, PersistsTopicsRecordsAndOffsets) {
    const std::string path = temporaryStatePath();
    std::remove(path.c_str());
    {
        Broker writer(nullptr, 7, path);
        writer.createTopic("events", 1, 1, {{"retention.ms", "-1"}}, {});
        std::vector<ProducedRecord> records;
        records.push_back({std::vector<uint8_t>{}, std::vector<uint8_t>{'v'}, 42,
                           {{"header", {1, 2}}}});
        ASSERT_EQ(writer.produce("events", 0, records, -1, {}).error, Error::NONE);
        writer.commitOffset("group", -1, "", "events", 0, 1, {});
        ASSERT_TRUE(writer.flush());
    }
    {
        Broker reader(nullptr, 7, path);
        ASSERT_TRUE(reader.load());
        const FetchResult fetched = reader.fetch("events", 0, 0, 1024, {});
        ASSERT_EQ(fetched.records.size(), 1U);
        EXPECT_TRUE(fetched.records[0].key.has_value());
        EXPECT_TRUE(fetched.records[0].key->empty());
        ASSERT_EQ(fetched.records[0].headers.size(), 1U);
        EXPECT_EQ(fetched.records[0].headers[0].key, "header");
        EXPECT_EQ(reader.fetchOffsets("group", {{"events", 0}}, {}).at({"events", 0}).offset, 1);
    }
    std::remove(path.c_str());
}

TEST(KafkaBrokerTest, PersistsLargeRecordHeaderKeys) {
    const std::string path = temporaryStatePath();
    std::remove(path.c_str());
    {
        Broker writer(nullptr, 1, path);
        writer.createTopic("events", 1, 1, {}, {});
        std::vector<ProducedRecord> records;
        records.push_back({std::nullopt, std::vector<uint8_t>{'v'}, 1000,
                           {{std::string(40000, 'h'), {1}}}});
        ASSERT_EQ(writer.produce("events", 0, records, 1, {}).error, Error::NONE);
    }
    {
        Broker reader(nullptr, 1, path);
        ASSERT_TRUE(reader.load());
        const FetchResult fetched = reader.fetch("events", 0, 0, 1024 * 1024, {});
        ASSERT_EQ(fetched.records.size(), 1U);
        ASSERT_EQ(fetched.records[0].headers.size(), 1U);
        EXPECT_EQ(fetched.records[0].headers[0].key.size(), 40000U);
    }
    std::remove(path.c_str());
}

TEST(KafkaBrokerTest, TopicDeletionPurgesPersistedReferences) {
    const std::string path = temporaryStatePath();
    std::remove(path.c_str());
    {
        Broker writer(nullptr, 1, path);
        writer.createTopic("events", 1, 1, {}, {});
        writer.commitOffset("group", -1, "", "events", 0, 1, {});
        const auto producer = writer.initProducerID("txn", 30000, "client");
        ASSERT_EQ(writer.addPartitionsToTxn("txn", producer.producerID, producer.producerEpoch,
                                            {{"events", {0}}}, {}).at({"events", 0}), Error::NONE);
        std::vector<ProducedRecord> records;
        records.push_back({std::nullopt, std::vector<uint8_t>{'v'}, 1000, {},
                           producer.producerID, producer.producerEpoch, 0});
        ASSERT_EQ(writer.produce("events", 0, records, 1, {}, "txn").error, Error::NONE);
        writer.deleteTopic("events", {});
    }
    {
        Broker reader(nullptr, 1, path);
        ASSERT_TRUE(reader.load());
        EXPECT_TRUE(reader.topics({}, false, {}, true).empty());
        EXPECT_TRUE(reader.fetchOffsets("group", {{"events", 0}}, {}).at({"events", 0}).error ==
                    Error::UNKNOWN_TOPIC_OR_PARTITION);
    }
    std::remove(path.c_str());
}

TEST(KafkaBrokerTest, StaticMembershipFencesReplacedIncarnations) {
    Broker broker;
    broker.createTopic("events", 2, 1, {}, {});
    const std::vector<uint8_t> metadata = {1, 2, 3};
    // KIP-394: a dynamic member that presents no id is handed MEMBER_ID_REQUIRED.
    const JoinGroupResult pending = broker.joinGroupWith(
        "grp", "", "client", "127.0.0.1", 10000, 3000, "consumer", "range", 10000, metadata,
        {}, std::chrono::milliseconds(0), "", /*requireKnownMemberId=*/true);
    EXPECT_EQ(pending.error, Error::MEMBER_ID_REQUIRED);
    EXPECT_EQ(pending.generation, -1);
    EXPECT_FALSE(pending.memberID.empty());

    // A static member joins by instance id alone.
    auto first = broker.joinGroupWith("grp", "", "client", "127.0.0.1", 10000, 3000,
                                      "consumer", "range", 10000, metadata, {},
                                      std::chrono::milliseconds(0), "inst-1");
    EXPECT_EQ(first.error, Error::NONE);
    EXPECT_FALSE(first.memberID.empty());

    // A second incarnation with the same instance id replaces the first and
    // gets a fresh member id.
    auto second = broker.joinGroupWith("grp", "", "client", "127.0.0.1", 10000, 3000,
                                       "consumer", "range", 10000, metadata, {},
                                       std::chrono::milliseconds(0), "inst-1");
    EXPECT_EQ(second.error, Error::NONE);
    EXPECT_NE(second.memberID, first.memberID);

    // The replaced incarnation is fenced on its next heartbeat; the live one is
    // not.
    const BrokerError fenced = [&] {
        try {
            broker.heartbeatGroup("grp", first.memberID, first.generation, {}, "inst-1");
        } catch (const BrokerError& error) {
            return error;
        }
        return BrokerError(Error::NONE, "");
    }();
    EXPECT_EQ(fenced.code, Error::FENCED_INSTANCE_ID);
    EXPECT_NO_THROW(broker.heartbeatGroup("grp", second.memberID, second.generation, {}, "inst-1"));
    // An instance id nobody holds is an unknown member, not a fence: Apache
    // resolves the request's instance id against the static members, so it
    // never compares it with the addressed member's stored one.
    const BrokerError unknownInstance = [&] {
        try {
            broker.heartbeatGroup("grp", second.memberID, second.generation, {}, "inst-9");
        } catch (const BrokerError& error) {
            return error;
        }
        return BrokerError(Error::NONE, "");
    }();
    EXPECT_EQ(unknownInstance.code, Error::UNKNOWN_MEMBER_ID);

    // Committing offsets as the fenced incarnation is rejected too.
    EXPECT_THROW(broker.commitOffset("grp", first.generation, first.memberID, "events", 0, 1, {},
                                     -1, "inst-1"),
                 BrokerError);
}

TEST(KafkaBrokerTest, BatchedLeaveAndGroupAuthorizedOperations) {
    Broker broker;
    broker.createTopic("events", 1, 1, {}, {});
    const std::vector<uint8_t> metadata = {1, 2, 3};
    const auto join = [&](const std::string& instance) {
        return broker.joinGroupWith("grp", "", "client", "127.0.0.1", 10000, 3000, "consumer",
                                    "range", 10000, metadata, {},
                                    std::chrono::milliseconds(0), instance);
    };
    const JoinGroupResult first = join("");
    const JoinGroupResult second = join("");

    // Batched leave: one live member, one unknown member id, one unknown static
    // instance. Each identity gets its own error, and the group keeps the
    // member that did not leave.
    std::vector<LeaveMemberResult> results = broker.leaveGroupMembers(
        "grp", {{first.memberID, ""}, {"ghost", ""}, {"", "nope"}});
    ASSERT_EQ(results.size(), 3U);
    EXPECT_EQ(results[0].error, Error::NONE);
    EXPECT_EQ(results[1].error, Error::UNKNOWN_MEMBER_ID);
    EXPECT_EQ(results[2].error, Error::UNKNOWN_MEMBER_ID);
    const GroupDescription described = broker.describeGroups({"grp"}).at(0);
    EXPECT_EQ(described.members.size(), 1U);
    EXPECT_EQ(described.members[0].memberID, second.memberID);
    EXPECT_EQ(described.state, "PreparingRebalance");

    // A static member is removable by instance id alone; a member id that
    // disagrees with the instance id is fenced instead of removing anyone.
    const JoinGroupResult staticMember = join("inst-1");
    results = broker.leaveGroupMembers("grp", {{"impostor", "inst-1"}});
    EXPECT_EQ(results.at(0).error, Error::FENCED_INSTANCE_ID);
    EXPECT_EQ(broker.describeGroups({"grp"}).at(0).members.size(), 2U);
    results = broker.leaveGroupMembers("grp", {{"", "inst-1"}});
    EXPECT_EQ(results.at(0).error, Error::NONE);
    EXPECT_EQ(broker.describeGroups({"grp"}).at(0).members.size(), 1U);
    EXPECT_FALSE(staticMember.memberID.empty());

    // Authorized operations for an unsecured broker: READ|WRITE|DELETE|DESCRIBE.
    EXPECT_EQ(broker.groupAuthorizedOperations("grp", {}), (1 << 3) | (1 << 4) | (1 << 6) | (1 << 8));

    // A secured broker only advertises the operations the caller holds.
    const std::string aclPath = temporaryStatePath() + ".describe-ops-acl";
    {
        std::ofstream acl(aclPath);
        acl << "watcher,group-describe,grp\n";
    }
    MQTT::Auth auth;
    ASSERT_TRUE(auth.loadAcl(aclPath));
    Broker secured(&auth);
    EXPECT_EQ(secured.groupAuthorizedOperations("grp", "watcher"), 1 << 8);
    EXPECT_EQ(secured.groupAuthorizedOperations("grp", "stranger"), 0);
    std::remove(aclPath.c_str());
}

TEST(KafkaBrokerTest, CoordinatesBasicConsumerGroup) {
    Broker broker;
    const std::vector<uint8_t> metadata = {1, 2, 3};
    const JoinGroupResult first = joinAs(broker, "group", "client-a", metadata);
    ASSERT_EQ(first.members.size(), 1U);
    ASSERT_EQ(first.generation, 1);
    const JoinGroupResult second = joinAs(broker, "group", "client-b", metadata);
    ASSERT_EQ(second.members.size(), 2U);
    ASSERT_EQ(second.generation, 2);
    // The first member to join leads the group.
    EXPECT_EQ(second.leaderID, first.memberID);
    const std::string& leader = first.memberID;
    const std::string& follower = second.memberID;
    broker.syncGroup("group", leader, second.generation, groupAssignment({leader, follower}));
    broker.syncGroup("group", follower, second.generation, {});
    EXPECT_FALSE(broker.memberAssignment("group", leader, second.generation).empty());
    EXPECT_FALSE(broker.memberAssignment("group", follower, second.generation).empty());
    broker.heartbeatGroup("group", leader, second.generation);
    broker.leaveGroup("group", leader);
    EXPECT_THROW(broker.heartbeatGroup("group", leader, second.generation + 1), BrokerError);
}

TEST(KafkaBrokerTest, SyncGroupMatchesCoordinatorRules) {
    Broker broker;
    const std::vector<uint8_t> metadata = {1, 2, 3};
    const JoinGroupResult first = joinAs(broker, "sync", "client-a", metadata);
    const JoinGroupResult joined = joinAs(broker, "sync", "client-b", metadata);
    ASSERT_EQ(joined.generation, 2);
    ASSERT_EQ(joined.leaderID, first.memberID);
    const std::string& leader = first.memberID;
    const std::string& follower = joined.memberID;

    auto syncError = [&](const std::string& member, int32_t generation,
                         std::vector<std::pair<std::string, std::vector<uint8_t>>> assignments,
                         const std::string& instance = {}, const std::string& type = {},
                         const std::string& name = {}) {
        try {
            broker.syncGroup("sync", member, generation, std::move(assignments), {}, instance,
                             type, name);
            return Error::NONE;
        } catch (const BrokerError& error) {
            return error.code;
        }
    };
    // GroupCoordinator.validateSyncGroup: membership first, then the
    // generation, then the KIP-559 protocol echo.
    EXPECT_EQ(syncError("ghost", 2, {}), Error::UNKNOWN_MEMBER_ID);
    EXPECT_EQ(syncError(leader, 1, {}), Error::ILLEGAL_GENERATION);
    EXPECT_EQ(syncError(leader, 2, {}, {}, "consumer", "roundrobin"),
              Error::INCONSISTENT_GROUP_PROTOCOL);
    EXPECT_EQ(syncError(leader, 2, {}, {}, "connect", "range"),
              Error::INCONSISTENT_GROUP_PROTOCOL);

    std::vector<uint8_t> sent;
    {
        Writer writer;
        writer.writeInt16(0);
        writer.writeArrayLength(1);
        writer.writeString("events");
        writer.writeArrayLength(1);
        writer.writeInt32(0);
        writer.writeNullableBytes(nullptr);
        sent = writer.finish();
    }
    // Only the leader carries an assignment list; the member it leaves out is
    // filled with an empty assignment instead of failing the whole group.
    const SyncGroupResult leaderSync =
        broker.syncGroup("sync", leader, 2, {{leader, sent}}, {}, {}, "consumer", "range");
    EXPECT_EQ(leaderSync.assignment, sent);
    EXPECT_TRUE(leaderSync.protocolKnown);
    EXPECT_EQ(leaderSync.protocolType, "consumer");
    EXPECT_EQ(leaderSync.protocolName, "range");
    const SyncGroupResult followerSync = broker.syncGroup("sync", follower, 2, {});
    std::vector<uint8_t> filled;
    {
        Writer writer;
        writer.writeInt16(0);
        writer.writeArrayLength(0);
        writer.writeNullableBytes(nullptr);
        filled = writer.finish();
    }
    EXPECT_EQ(followerSync.assignment, filled);

    // A stable group ignores the request body: the leader's second sync hands
    // back the stored assignment rather than rewriting the generation.
    std::vector<uint8_t> replacement;
    {
        Writer writer;
        writer.writeInt16(0);
        writer.writeArrayLength(1);
        writer.writeString("other");
        writer.writeArrayLength(1);
        writer.writeInt32(3);
        writer.writeNullableBytes(nullptr);
        replacement = writer.finish();
    }
    const SyncGroupResult resync =
        broker.syncGroup("sync", leader, 2, {{leader, replacement}});
    EXPECT_EQ(resync.assignment, sent);
    EXPECT_EQ(broker.memberAssignment("sync", leader, 2), sent);

    // A member id the leader invents is ignored, exactly as Apache's
    // Map[memberId -> assignment] drops ids that are not in the group. This
    // needs a fresh generation: a stable group ignores the body entirely.
    const JoinGroupResult again = joinAs(broker, "sync2", "client-a", metadata);
    const JoinGroupResult second = joinAs(broker, "sync2", "client-b", metadata);
    const SyncGroupResult extras = broker.syncGroup(
        "sync2", again.memberID, second.generation,
        {{"ghost", sent}, {again.memberID, sent}});
    EXPECT_EQ(extras.assignment, sent);
    EXPECT_EQ(broker.memberAssignment("sync2", second.memberID, second.generation), filled);
    EXPECT_EQ(broker.describeGroups({"sync2"}).at(0).members.size(), 2U);
}

TEST(KafkaBrokerTest, JoinGroupNegotiatesProtocolsAndKeepsGenerationsStable) {
    Broker broker;
    // GroupMetadata.selectProtocol: each member votes over the protocols *every*
    // current member supports, so "sticky" wins even though A prefers "range".
    const JoinGroupResult first =
        joinAs(broker, "negotiate", "client-a", {}, "consumer", "range", {},
               {{"range", {1}}, {"sticky", {2}}});
    const JoinGroupResult second =
        joinAs(broker, "negotiate", "client-b", {}, "consumer", "sticky", {},
               {{"sticky", {3}}});
    ASSERT_EQ(second.generation, 2);
    EXPECT_EQ(second.protocolType, "consumer");
    EXPECT_EQ(second.protocol, "sticky");
    // Members are handed the metadata of the protocol the group settled on
    // (MemberMetadata.metadata(protocolName)), not the one they led with.
    ASSERT_EQ(second.members.size(), 2U);
    for (const GroupMember& member : second.members) {
        if (member.memberID == first.memberID) {
            EXPECT_EQ(member.metadata, std::vector<uint8_t>({2}));
        } else {
            EXPECT_EQ(member.memberID, second.memberID);
            EXPECT_EQ(member.metadata, std::vector<uint8_t>({3}));
        }
    }

    // A follower that rejoins with exactly the same protocols while the group
    // is still completing the rebalance gets the current generation back
    // instead of starting another one (MemberMetadata.matches).
    const JoinGroupResult repeated =
        joinAs(broker, "negotiate", "client-b", {}, "consumer", "sticky", {},
               {{"sticky", {3}}}, {}, second.memberID);
    EXPECT_EQ(repeated.generation, 2);

    broker.syncGroup("negotiate", first.memberID, 2,
                     groupAssignment({first.memberID, second.memberID}));
    broker.syncGroup("negotiate", second.memberID, 2, {});

    // Stable: an unchanged follower still does not bump the generation, while
    // the leader's rejoin always does - that is how a consumer asks for a fresh
    // assignment after a metadata refresh.
    const JoinGroupResult stableFollower =
        joinAs(broker, "negotiate", "client-b", {}, "consumer", "sticky", {},
               {{"sticky", {3}}}, {}, second.memberID);
    EXPECT_EQ(stableFollower.generation, 2);
    const JoinGroupResult leadingRejoin =
        joinAs(broker, "negotiate", "client-a", {}, "consumer", "range", {},
               {{"range", {1}}, {"sticky", {2}}}, {}, first.memberID);
    EXPECT_EQ(leadingRejoin.generation, 3);
}

TEST(KafkaBrokerTest, StaticLeaderRejoinSkipsAssignment) {
    Broker broker;
    const JoinGroupResult first =
        joinAs(broker, "static-skip", "client-a", {}, "consumer", "range", "inst-1");
    const JoinGroupResult second = joinAs(broker, "static-skip", "client-b", {4});
    ASSERT_EQ(second.generation, 2);
    ASSERT_EQ(second.leaderID, first.memberID);
    broker.syncGroup("static-skip", first.memberID, 2,
                     groupAssignment({first.memberID, second.memberID}));
    broker.syncGroup("static-skip", second.memberID, 2, {});

    // KIP-345/KIP-814: the same instance id rejoining a stable group without
    // changing the protocol keeps the generation and replaces the incarnation.
    const auto rejoin = [&](bool supportSkippingAssignment) {
        return broker.joinGroupWith("static-skip", "", "client-a", "127.0.0.1", 10000, 3000,
                                    "consumer", "range", 10000, {1, 2, 3}, "",
                                    std::chrono::milliseconds(0), "inst-1", false,
                                    {{"range", {1, 2, 3}}}, supportSkippingAssignment);
    };
    const JoinGroupResult skipped = rejoin(true);
    EXPECT_EQ(skipped.generation, 2);
    EXPECT_NE(skipped.memberID, first.memberID);
    // The replacement takes over leadership, and a v9 client may skip its
    // assignor because nothing about the group changed.
    EXPECT_EQ(skipped.leaderID, skipped.memberID);
    EXPECT_TRUE(skipped.skipAssignment);
    // Before v9 the coordinator answered with the *previous* leader id, so the
    // reconnected leader does not recognise itself and skips the assignor
    // without needing a flag; the generation still does not move.
    const JoinGroupResult again = rejoin(false);
    EXPECT_EQ(again.generation, 2);
    EXPECT_NE(again.memberID, skipped.memberID);
    EXPECT_FALSE(again.skipAssignment);
    EXPECT_EQ(again.leaderID, skipped.memberID);
    EXPECT_TRUE(again.members.empty());
}

TEST(KafkaBrokerTest, JoinGroupRejectsInconsistentProtocols) {
    Broker broker;
    const auto failure = [](auto&& call) {
        try {
            call();
        } catch (const BrokerError& error) {
            return error.code;
        }
        return Error::NONE;
    };
    (void)joinAs(broker, "typed", "client-a");
    // Every later member has to agree on the protocol type...
    EXPECT_EQ(failure([&] { joinAs(broker, "typed", "client-b", {}, "connect"); }),
              Error::INCONSISTENT_GROUP_PROTOCOL);
    // ...and share at least one protocol with every current member.
    EXPECT_EQ(failure([&] { joinAs(broker, "typed", "client-b", {}, "consumer", "roundrobin"); }),
              Error::INCONSISTENT_GROUP_PROTOCOL);
    // An empty protocol list cannot start a group either.
    EXPECT_EQ(failure([&] { joinAs(broker, "fresh", "client-a", {}, "consumer", "", {}, {}); }),
              Error::INCONSISTENT_GROUP_PROTOCOL);
    // Only the empty member id may create a group; a stale id is unknown
    // (getOrMaybeCreateGroup).
    EXPECT_EQ(failure([&] {
                  broker.joinGroup("gone", "stale-member", "client-a", "127.0.0.1", 10000, 3000,
                                   "consumer", "range", 10000, {1, 2, 3});
              }),
              Error::UNKNOWN_MEMBER_ID);
}

TEST(KafkaBrokerTest, TransactionVisibilityAndControlMarkers) {
    Broker broker;
    broker.createTopic("events", 1, 1, {}, {});
    const auto producer = broker.initProducerID("txn", 30000, "client");
    ASSERT_EQ(producer.error, Error::NONE);
    ASSERT_EQ(broker.addPartitionsToTxn("txn", producer.producerID, producer.producerEpoch,
                                        {{"events", {0}}}, {}).at({"events", 0}), Error::NONE);
    std::vector<ProducedRecord> records;
    records.push_back({std::nullopt, std::vector<uint8_t>{'a'}, 1000, {},
                       producer.producerID, producer.producerEpoch, 0});
    ASSERT_EQ(broker.produce("events", 0, records, -1, {}, "txn").error, Error::NONE);

    FetchResult unstable = broker.fetch("events", 0, 0, 1024, {}, true);
    EXPECT_EQ(unstable.highWatermark, 1);
    EXPECT_EQ(unstable.lastStableOffset, 0);
    EXPECT_TRUE(unstable.records.empty());
    EXPECT_EQ(broker.listOffsets("events", 0, -1, {}, true).offset, 0);
    EXPECT_EQ(broker.listOffsets("events", 0, -1, {}, false).offset, 1);

    broker.endTxn("txn", producer.producerID, producer.producerEpoch, true, {});
    FetchResult committed = broker.fetch("events", 0, 0, 1024, {}, true);
    EXPECT_EQ(committed.highWatermark, 2);
    EXPECT_EQ(committed.lastStableOffset, 2);
    ASSERT_EQ(committed.records.size(), 2U);
    EXPECT_EQ(committed.records[0].value, std::optional<std::vector<uint8_t>>(std::vector<uint8_t>{'a'}));
    EXPECT_TRUE(committed.records[1].control);
    EXPECT_TRUE(committed.records[1].controlCommit);

    ASSERT_EQ(broker.addPartitionsToTxn("txn", producer.producerID, producer.producerEpoch,
                                        {{"events", {0}}}, {}).at({"events", 0}), Error::NONE);
    records.clear();
    records.push_back({std::nullopt, std::vector<uint8_t>{'b'}, 1001, {},
                       producer.producerID, producer.producerEpoch, 1});
    ASSERT_EQ(broker.produce("events", 0, records, -1, {}, "txn").error, Error::NONE);
    broker.endTxn("txn", producer.producerID, producer.producerEpoch, false, {});

    FetchResult aborted = broker.fetch("events", 0, 0, 1024, {}, true);
    ASSERT_EQ(aborted.abortedTransactions.size(), 1U);
    EXPECT_EQ(aborted.abortedTransactions[0].producerID, producer.producerID);
    EXPECT_EQ(aborted.abortedTransactions[0].firstOffset, 2);
    ASSERT_EQ(aborted.records.size(), 4U);
    EXPECT_FALSE(aborted.records[2].controlCommit);
    EXPECT_EQ(aborted.records[3].offset, 3);
    EXPECT_EQ(aborted.lastStableOffset, 4);
    EXPECT_EQ(broker.fetch("events", 0, 0, 1024, {}, false).records.size(), 4U);
}

TEST(KafkaBrokerTest, AlterPartitionAppliesEpochOrderingRules) {
    Broker broker;
    broker.createTopic("alter", 2, 1, {}, {});
    const int32_t me = broker.brokerID();

    // An unknown topic or partition is reported per partition, not thrown.
    EXPECT_EQ(broker.alterPartition("nope", 0, 0, {me}, 0, 0, 3, {}).error,
              Error::UNKNOWN_TOPIC_OR_PARTITION);
    EXPECT_EQ(broker.alterPartition("alter", 9, 0, {me}, 0, 0, 3, {}).error,
              Error::UNKNOWN_TOPIC_OR_PARTITION);

    // A single-node partition is already in the desired state, so the first
    // AlterPartition is Kafka's equalsAllowStalePartitionEpoch no-op: it echoes
    // the current leader/ISR/epoch instead of bumping partitionEpoch.
    AlterPartitionResult state = broker.alterPartition("alter", 0, 0, {me}, 0, 0, 3, {});
    EXPECT_EQ(state.error, Error::NONE);
    EXPECT_EQ(state.leader, me);
    EXPECT_EQ(state.leaderEpoch, 0);
    EXPECT_EQ(state.isr, std::vector<int32_t>{me});
    EXPECT_EQ(state.leaderRecoveryState, 0);
    EXPECT_EQ(state.partitionEpoch, 0);

    // A partition epoch ahead of ours means this node is no longer the
    // controller and the leader must rediscover it.
    EXPECT_EQ(broker.alterPartition("alter", 0, 0, {me}, 0, 5, 3, {}).error,
              Error::NOT_CONTROLLER);

    // KIP-841: an ISR member that is offline (or an empty ISR) is
    // INELIGIBLE_REPLICA on v2+ and the older OPERATION_NOT_ATTEMPTED on v0/v1.
    EXPECT_EQ(broker.alterPartition("alter", 0, 0, {me, me + 1}, 0, 0, 3, {}).error,
              Error::INELIGIBLE_REPLICA);
    EXPECT_EQ(broker.alterPartition("alter", 0, 0, {me, me + 1}, 0, 0, 1, {}).error,
              Error::OPERATION_NOT_ATTEMPTED);
    EXPECT_EQ(broker.alterPartition("alter", 0, 0, {}, 0, 0, 3, {}).error,
              Error::INELIGIBLE_REPLICA);

    // KIP-704: a recovering leader owns a single-replica ISR, and a recovered
    // partition cannot go back to recovering.
    EXPECT_EQ(broker.alterPartition("alter", 0, 0, {me, me + 1}, 1, 0, 3, {}).error,
              Error::INVALID_REQUEST);
    EXPECT_EQ(broker.alterPartition("alter", 0, 0, {me}, 1, 0, 3, {}).error,
              Error::INVALID_REQUEST);
}

TEST(KafkaBrokerTest, TransactionLookupAndVerifyPartitionsSemantics) {
    Broker broker;
    broker.createTopic("events", 2, 1, {}, {});
    const auto producer = broker.initProducerID("txn", 30000, "client");
    ASSERT_EQ(producer.error, Error::NONE);

    // TransactionCoordinator returns INVALID_PRODUCER_ID_MAPPING (49) when the
    // id has no metadata for the presented producer id.
    try {
        broker.addPartitionsToTxn("txn", producer.producerID + 1000, producer.producerEpoch,
                                  {{"events", {0}}}, {});
        FAIL() << "an unknown producer id was accepted";
    } catch (const BrokerError& error) {
        EXPECT_EQ(error.code, Error::INVALID_PRODUCER_ID_MAPPING);
    }
    // VerifyOnly reports in-band: an id with no metadata becomes
    // INVALID_PRODUCER_ID_MAPPING for each requested partition.
    const auto unknownVerify =
        broker.verifyPartitionsInTxn("no-such-txn", producer.producerID,
                                     producer.producerEpoch, {{"events", {0}}}, {});
    EXPECT_EQ(unknownVerify.at({"events", 0}), Error::INVALID_PRODUCER_ID_MAPPING);

    // VerifyOnly: a partition that was never added is TRANSACTION_ABORTABLE,
    // an added one is NONE.
    auto verify = broker.verifyPartitionsInTxn("txn", producer.producerID,
                                              producer.producerEpoch, {{"events", {0, 1}}}, {});
    EXPECT_EQ(verify.at({"events", 0}), Error::TRANSACTION_ABORTABLE);
    EXPECT_EQ(verify.at({"events", 1}), Error::TRANSACTION_ABORTABLE);

    ASSERT_EQ(broker.addPartitionsToTxn("txn", producer.producerID, producer.producerEpoch,
                                        {{"events", {0}}}, {}).at({"events", 0}), Error::NONE);
    verify = broker.verifyPartitionsInTxn("txn", producer.producerID, producer.producerEpoch,
                                          {{"events", {0, 1}}}, {});
    EXPECT_EQ(verify.at({"events", 0}), Error::NONE);
    EXPECT_EQ(verify.at({"events", 1}), Error::TRANSACTION_ABORTABLE);

    verify = broker.verifyPartitionsInTxn("txn", producer.producerID,
                                          static_cast<int16_t>(producer.producerEpoch + 1),
                                          {{"events", {0}}}, {});
    EXPECT_EQ(verify.at({"events", 0}), Error::PRODUCER_FENCED);
    verify = broker.verifyPartitionsInTxn("txn", producer.producerID, producer.producerEpoch,
                                          {{"missing", {0}}}, {});
    EXPECT_EQ(verify.at({"missing", 0}), Error::UNKNOWN_TOPIC_OR_PARTITION);
}

TEST(KafkaBrokerTest, TxnOffsetCommitValidatesGenerationAndStaticMembership) {
    Broker broker;
    broker.createTopic("events", 1, 1, {}, {});
    const auto producer = broker.initProducerID("grp-txn", 30000, "client");
    ASSERT_EQ(producer.error, Error::NONE);
    ASSERT_EQ(broker.addPartitionsToTxn("grp-txn", producer.producerID, producer.producerEpoch,
                                        {{"events", {0}}}, {}).at({"events", 0}), Error::NONE);
    broker.addOffsetsToTxn("grp-txn", producer.producerID, producer.producerEpoch, "grp", {});

    // An untagged commit is allowed while the group is still empty.
    EXPECT_NO_THROW(broker.txnOffsetCommit("grp-txn", producer.producerID, producer.producerEpoch,
                                           -1, "", "", "grp", "events", 0, 1, {}));

    // A named member that the group has never seen is UNKNOWN_MEMBER_ID. (An
    // untagged commit is accepted before the member check, so the instance id
    // only matters once an identity is presented.)
    try {
        broker.txnOffsetCommit("grp-txn", producer.producerID, producer.producerEpoch, 0,
                               "ghost", "", "grp", "events", 0, 2, {});
        FAIL() << "an unknown member was accepted";
    } catch (const BrokerError& error) {
        EXPECT_EQ(error.code, Error::UNKNOWN_MEMBER_ID);
    }

    const JoinGroupResult joined = broker.joinGroupWith(
        "grp", "", "c1", "127.0.0.1", 10000, 3000, "consumer", "range", 10000, {}, {},
        std::chrono::milliseconds(0), "static-1");
    ASSERT_EQ(joined.error, Error::NONE);
    ASSERT_FALSE(joined.memberID.empty());
    broker.syncGroup("grp", joined.memberID, joined.generation, {}, {}, "static-1");

    EXPECT_NO_THROW(broker.txnOffsetCommit("grp-txn", producer.producerID, producer.producerEpoch,
                                           joined.generation, joined.memberID, "static-1", "grp",
                                           "events", 0, 3, {}));
    // A different instance id for the same member is fenced.
    try {
        broker.txnOffsetCommit("grp-txn", producer.producerID, producer.producerEpoch,
                               joined.generation, joined.memberID, "static-2", "grp", "events",
                               0, 4, {});
    } catch (const BrokerError& error) {
        EXPECT_EQ(error.code, Error::UNKNOWN_MEMBER_ID);
    }
    // A stale generation is ILLEGAL_GENERATION, whether or not the group is
    // stable: Kafka's transactional validateOffsetCommit only compares the
    // member and generation, it does not require the STABLE state.
    const JoinGroupResult second = broker.joinGroupWith(
        "grp", "", "c2", "127.0.0.1", 10000, 3000, "consumer", "range", 10000, {}, {},
        std::chrono::milliseconds(0), "static-2");
    ASSERT_EQ(second.error, Error::NONE);
    EXPECT_THROW(broker.txnOffsetCommit("grp-txn", producer.producerID, producer.producerEpoch,
                                        joined.generation, joined.memberID, "static-1", "grp",
                                        "events", 0, 5, {}),
                 BrokerError);
    EXPECT_NO_THROW(broker.txnOffsetCommit("grp-txn", producer.producerID,
                                          producer.producerEpoch, second.generation,
                                          second.memberID, "static-2", "grp", "events", 0, 5,
                                          {}));
}

TEST(KafkaBrokerTest, TransactionMarkersCompleteOnlyRequestedPartitions) {
    Broker broker;
    broker.createTopic("events", 2, 1, {}, {});
    const auto producer = broker.initProducerID("txn", 30000, "client");
    ASSERT_EQ(broker.addPartitionsToTxn("txn", producer.producerID, producer.producerEpoch,
                                        {{"events", {0, 1}}}, {}).at({"events", 0}), Error::NONE);
    for (int32_t partition : {0, 1}) {
        std::vector<ProducedRecord> records;
        records.push_back({std::nullopt, std::vector<uint8_t>{'v'}, 1000, {},
                           producer.producerID, producer.producerEpoch, 0});
        ASSERT_EQ(broker.produce("events", partition, records, -1, {}, "txn").error, Error::NONE);
    }
    EXPECT_THROW(broker.writeTxnMarkers(producer.producerID, producer.producerEpoch, -1, true,
                                        {{"events", {0}}}, {}), BrokerError);
    EXPECT_EQ(broker.writeTxnMarkers(producer.producerID, producer.producerEpoch, 0, true,
                                    {{"events", {0}}}, {}).at({"events", 0}), Error::NONE);
    EXPECT_EQ(broker.fetch("events", 0, 0, 1024, {}, true).lastStableOffset, 2);
    EXPECT_EQ(broker.fetch("events", 1, 0, 1024, {}, true).lastStableOffset, 0);
    EXPECT_EQ(broker.writeTxnMarkers(producer.producerID, producer.producerEpoch, 0, true,
                                    {{"events", {1}}}, {}).at({"events", 1}), Error::NONE);
    EXPECT_EQ(broker.fetch("events", 1, 0, 1024, {}, true).lastStableOffset, 2);
}

TEST(KafkaBrokerTest, PersistsTransactionMarkersAndProducerSequences) {
    const std::string path = temporaryStatePath();
    std::remove(path.c_str());
    int64_t producerID = -1;
    int16_t producerEpoch = -1;
    {
        Broker writer(nullptr, 7, path);
        writer.createTopic("events", 1, 1, {}, {});
        const auto producer = writer.initProducerID("txn", 30000, "client");
        producerID = producer.producerID;
        producerEpoch = producer.producerEpoch;
        ASSERT_EQ(producer.error, Error::NONE);
        ASSERT_EQ(writer.addPartitionsToTxn("txn", producerID, producerEpoch,
                                            {{"events", {0}}}, {}).at({"events", 0}), Error::NONE);
        std::vector<ProducedRecord> records;
        records.push_back({std::nullopt, std::vector<uint8_t>{'v'}, 1000, {}, producerID, producerEpoch, 0});
        ASSERT_EQ(writer.produce("events", 0, records, -1, {}, "txn").error, Error::NONE);
        writer.endTxn("txn", producerID, producerEpoch, true, {});
        ASSERT_TRUE(writer.flush());
    }
    {
        Broker reader(nullptr, 7, path);
        ASSERT_TRUE(reader.load());
        const FetchResult fetched = reader.fetch("events", 0, 0, 1024, {}, true);
        ASSERT_EQ(fetched.records.size(), 2U);
        EXPECT_TRUE(fetched.records[1].controlCommit);
        EXPECT_EQ(fetched.lastStableOffset, 2);
        std::vector<ProducedRecord> duplicate;
        duplicate.push_back({std::nullopt, std::vector<uint8_t>{'v'}, 1000, {}, producerID, producerEpoch, 0});
        const ProduceResult result = reader.produce("events", 0, duplicate, -1, {});
        EXPECT_EQ(result.error, Error::NONE);
        EXPECT_EQ(result.baseOffset, 0);
        EXPECT_EQ(reader.fetch("events", 0, 0, 1024, {}).highWatermark, 2);
    }
    std::remove(path.c_str());
}

TEST(KafkaBrokerTest, TransactionCompletionRequiresTransactionalIDAuthorization) {
    const std::string aclPath = temporaryStatePath() + ".txn-acl";
    {
        std::ofstream acl(aclPath);
        acl << "owner,txn-id-write,txn\n"
               "owner,cluster-admin,cluster\n";
    }
    MQTT::Auth auth;
    ASSERT_TRUE(auth.loadAcl(aclPath));
    Broker broker(&auth);
    broker.createTopic("events", 1, 1, {}, "owner");
    const auto producer = broker.initProducerID("txn", 30000, "client", "owner");
    ASSERT_EQ(producer.error, Error::NONE);
    try {
        broker.addPartitionsToTxn("txn", producer.producerID, producer.producerEpoch,
                                  {{"events", {0}}}, "intruder");
        FAIL() << "unauthorized transaction partition registration succeeded";
    } catch (const BrokerError& error) {
        EXPECT_EQ(error.code, Error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED);
    }
    try {
        broker.endTxn("txn", producer.producerID, producer.producerEpoch, true, "intruder");
        FAIL() << "unauthorized transaction completion succeeded";
    } catch (const BrokerError& error) {
        EXPECT_EQ(error.code, Error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED);
    }
    std::remove(aclPath.c_str());
}

TEST(KafkaBrokerTest, ProduceToPartitionOutsideTransactionIsAbortable) {
    // KIP-890 part 1: an ongoing transaction that never added the partition is
    // a *different* failure from an inactive transaction; Produce v11 reports
    // TRANSACTION_ABORTABLE for the former and INVALID_TXN_STATE for the latter.
    Broker broker;
    broker.createTopic("events", 2, 1, {}, {});
    const auto producer = broker.initProducerID("txn", 30000, "client");
    ASSERT_EQ(producer.error, Error::NONE);
    ASSERT_EQ(broker.addPartitionsToTxn("txn", producer.producerID, producer.producerEpoch,
                                        {{"events", {0}}}, {}).at({"events", 0}), Error::NONE);
    std::vector<ProducedRecord> records;
    records.push_back({std::nullopt, std::vector<uint8_t>{'v'}, 0, {},
                       producer.producerID, producer.producerEpoch, 0});
    const ProduceResult outside = broker.produce("events", 1, records, 1, {}, "txn");
    EXPECT_EQ(outside.error, Error::TRANSACTION_ABORTABLE);
    EXPECT_EQ(broker.produce("events", 0, records, 1, {}, "txn").error, Error::NONE);
    broker.endTxn("txn", producer.producerID, producer.producerEpoch, true, {});
    // The transaction is over, so the same partition is now merely inactive.
    const ProduceResult inactive = broker.produce("events", 1, records, 1, {}, "txn");
    EXPECT_EQ(inactive.error, Error::INVALID_TXN_STATE);
}

TEST(KafkaBrokerTest, TransactionTimeoutAbortsAndReleasesLSO) {
    Broker broker;
    broker.createTopic("events", 1, 1, {}, {});
    const auto producer = broker.initProducerID("txn", 1, "client");
    ASSERT_EQ(broker.addPartitionsToTxn("txn", producer.producerID, producer.producerEpoch,
                                        {{"events", {0}}}, {}).at({"events", 0}), Error::NONE);
    std::vector<ProducedRecord> records;
    records.push_back({std::nullopt, std::vector<uint8_t>{'v'}, 1000, {},
                       producer.producerID, producer.producerEpoch, 0});
    ASSERT_EQ(broker.produce("events", 0, records, -1, {}, "txn").error, Error::NONE);
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    try {
        broker.endTxn("txn", producer.producerID, producer.producerEpoch, true, {});
        FAIL() << "expired transaction committed";
    } catch (const BrokerError& error) {
        EXPECT_EQ(error.code, Error::INVALID_TXN_STATE);
    }
    const FetchResult fetched = broker.fetch("events", 0, 0, 1024, {}, true);
    EXPECT_EQ(fetched.lastStableOffset, 2);
    ASSERT_EQ(fetched.abortedTransactions.size(), 1U);
    ASSERT_EQ(fetched.records.size(), 2U);
    EXPECT_TRUE(fetched.records[1].control);
    EXPECT_FALSE(fetched.records[1].controlCommit);
}

TEST(KafkaBrokerTest, RetentionDoesNotDeleteOpenTransactionRecords) {
    Broker broker;
    broker.createTopic("events", 1, 1, {{"retention.ms", "1"}}, {});
    std::vector<ProducedRecord> stable;
    stable.push_back({std::nullopt, std::vector<uint8_t>{'a'}, 0, {}});
    ASSERT_EQ(broker.produce("events", 0, stable, 1, {}).error, Error::NONE);

    const auto producer = broker.initProducerID("txn", 30000, "client");
    ASSERT_EQ(producer.error, Error::NONE);
    ASSERT_EQ(broker.addPartitionsToTxn("txn", producer.producerID, producer.producerEpoch,
                                        {{"events", {0}}}, {}).at({"events", 0}), Error::NONE);
    std::vector<ProducedRecord> transactional;
    transactional.push_back({std::nullopt, std::vector<uint8_t>{'b'}, 0, {},
                             producer.producerID, producer.producerEpoch, 0});
    ASSERT_EQ(broker.produce("events", 0, transactional, 1, {}, "txn").error, Error::NONE);
    std::vector<ProducedRecord> later;
    later.push_back({std::nullopt, std::vector<uint8_t>{'c'}, 0, {}});
    ASSERT_EQ(broker.produce("events", 0, later, 1, {}).error, Error::NONE);

    const FetchResult fetched = broker.fetch("events", 0, 1, 1024, {});
    EXPECT_EQ(fetched.logStartOffset, 1);
    EXPECT_EQ(fetched.highWatermark, 3);
    ASSERT_EQ(fetched.records.size(), 2U);
    EXPECT_EQ(fetched.records[0].offset, 1);
    EXPECT_TRUE(fetched.records[0].transactional);
    EXPECT_EQ(fetched.records[1].offset, 2);
    EXPECT_EQ(broker.fetch("events", 0, 1, 1024, {}, true).lastStableOffset, 1);
}

TEST(KafkaBrokerTest, FileSyncFailureRollsBackUnpublishedProduce) {
    const std::string path = temporaryStatePath();
    std::remove(path.c_str());
    {
        Broker broker(nullptr, 1, path);
        broker.createTopic("events", 1, 1, {}, {});
        std::vector<ProducedRecord> first;
        first.push_back({std::nullopt, std::vector<uint8_t>{'a'}, 1000, {}});
        ASSERT_EQ(broker.produce("events", 0, first, 1, {}).error, Error::NONE);

        broker.failNextFileSyncForTest();
        std::vector<ProducedRecord> failed;
        failed.push_back({std::nullopt, std::vector<uint8_t>{'b'}, 1001, {}});
        EXPECT_EQ(broker.produce("events", 0, failed, 1, {}).error, Error::UNKNOWN_SERVER_ERROR);
        EXPECT_EQ(broker.fetch("events", 0, 0, 1024, {}).highWatermark, 1);

        Broker restored(nullptr, 1, path);
        ASSERT_TRUE(restored.load());
        EXPECT_EQ(restored.fetch("events", 0, 0, 1024, {}).highWatermark, 1);
    }
    std::remove(path.c_str());
}

TEST(KafkaBrokerTest, DirectorySyncFailureKeepsInstalledSnapshotAndMemory) {
    const std::string path = temporaryStatePath();
    std::remove(path.c_str());
    {
        Broker broker(nullptr, 1, path);
        broker.createTopic("events", 1, 1, {}, {});
        std::vector<ProducedRecord> first;
        first.push_back({std::nullopt, std::vector<uint8_t>{'a'}, 1000, {}});
        ASSERT_EQ(broker.produce("events", 0, first, 1, {}).error, Error::NONE);

        broker.failNextDirectorySyncForTest();
        std::vector<ProducedRecord> installed;
        installed.push_back({std::nullopt, std::vector<uint8_t>{'b'}, 1001, {}});
        const ProduceResult result = broker.produce("events", 0, installed, 1, {});
        ASSERT_EQ(result.error, Error::NONE) << result.error;
        EXPECT_EQ(result.baseOffset, 1);
        EXPECT_EQ(broker.fetch("events", 0, 0, 1024, {}).highWatermark, 2);

        Broker restored(nullptr, 1, path);
        ASSERT_TRUE(restored.load());
        const FetchResult fetched = restored.fetch("events", 0, 0, 1024, {});
        EXPECT_EQ(fetched.highWatermark, 2);
        ASSERT_EQ(fetched.records.size(), 2U);
        EXPECT_EQ(fetched.records[1].value, std::optional<std::vector<uint8_t>>(std::vector<uint8_t>{'b'}));
    }
    std::remove(path.c_str());
}

TEST(KafkaBrokerTest, SingleNodeElectionRequiresClusterAdministration) {
    Broker broker;
    broker.createTopic("events", 1, 1, {}, {});
    EXPECT_NO_THROW(broker.validatePartitionElection("events", 0, {}));
    EXPECT_THROW(broker.validatePartitionElection("events", 1, {}), BrokerError);

    const std::string aclPath = temporaryStatePath() + ".election-acl";
    {
        std::ofstream acl(aclPath);
        acl << "admin,cluster-admin,cluster\n";
    }
    MQTT::Auth auth;
    ASSERT_TRUE(auth.loadAcl(aclPath));
    Broker secured(&auth);
    secured.createTopic("events", 1, 1, {}, "admin");
    EXPECT_NO_THROW(secured.validatePartitionElection("events", 0, "admin"));
    try {
        secured.validatePartitionElection("events", 0, "intruder");
        FAIL() << "unauthorized election succeeded";
    } catch (const BrokerError& error) {
        EXPECT_EQ(error.code, Error::CLUSTER_AUTHORIZATION_FAILED);
    }
    std::remove(aclPath.c_str());
}

TEST(KafkaBrokerTest, DeleteRecordsNeedsTopicDelete) {
    // DeleteRecords is authorized on DELETE of the topic, which neither READ nor
    // WRITE implies, and it must never auto-create the topic it is pointed at.
    const std::string missing = temporaryStatePath() + ".missing.db";
    {
        MQTT::Auth auth;
        Broker broker(&auth, 1, missing);
        EXPECT_EQ(broker.deleteRecords("ghost", 0, -1, "anyone").error,
                  Error::UNKNOWN_TOPIC_OR_PARTITION);
        // A second attempt must fail the same way: the first one did not leave an
        // auto-created topic behind.
        EXPECT_EQ(broker.deleteRecords("ghost", 0, -1, "anyone").error,
                  Error::UNKNOWN_TOPIC_OR_PARTITION);
        broker.createTopic("events", 1, 1, {}, {});
        const OffsetResult allowed = broker.deleteRecords("events", 0, -1, "anyone");
        EXPECT_EQ(allowed.error, Error::NONE);
        EXPECT_EQ(allowed.offset, 0);
    }
    // A legacy read+write grant does not carry DELETE.
    const std::string aclPath = temporaryStatePath() + ".acl";
    {
        std::ofstream acl(aclPath);
        acl << "consumer,read,events\n"
               "consumer,write,events\n";
    }
    {
        MQTT::Auth auth;
        ASSERT_TRUE(auth.loadAcl(aclPath));
        Broker broker(&auth, 1, missing);
        broker.createTopic("events", 1, 1, {}, "consumer");
        EXPECT_EQ(broker.deleteRecords("events", 0, -1, "consumer").error,
                  Error::TOPIC_AUTHORIZATION_FAILED);
        // An explicit DELETE binding is what Apache checks.
        MQTT::Auth::AclBinding remove;
        remove.resourceType = MQTT::Auth::RESOURCE_TOPIC;
        remove.resourceName = "events";
        remove.principal = "User:*";
        remove.operation = MQTT::Auth::ACL_DELETE;
        ASSERT_TRUE(auth.createAcls({remove}));
        EXPECT_EQ(broker.deleteRecords("events", 0, -1, "consumer").error, Error::NONE);
    }
    std::remove(aclPath.c_str());
}

TEST(KafkaBrokerTest, FindCoordinatorKeyTypesAndDenials) {
    // FindCoordinator v1+ carries a KeyType: 0 is a group, 1 a transactional id,
    // and both are gated on DESCRIBE of their resource. CoordinatorType.forId
    // throws on anything else, which KafkaApis maps to UNKNOWN_SERVER_ERROR.
    const std::string aclPath = temporaryStatePath() + ".acl";
    {
        std::ofstream acl(aclPath);
        acl << "consumer,group-describe,workers\n"
               "consumer,txn-id-describe,orders\n";
    }
    MQTT::Auth auth;
    ASSERT_TRUE(auth.loadAcl(aclPath));
    Broker broker(&auth);
    const CoordinatorResult group = broker.coordinatorFor(0, "workers", "consumer");
    EXPECT_EQ(group.error, Error::NONE);
    EXPECT_EQ(group.brokerID, broker.brokerID());
    EXPECT_EQ(group.host, broker.advertisedHost());
    EXPECT_EQ(group.port, broker.advertisedPort());
    const CoordinatorResult txn = broker.coordinatorFor(1, "orders", "consumer");
    EXPECT_EQ(txn.error, Error::NONE);
    EXPECT_EQ(txn.host, broker.advertisedHost());
    // A denial reports the error and the "no node" endpoint (-1/""/-1).
    const CoordinatorResult intruder = broker.coordinatorFor(0, "workers", "intruder");
    EXPECT_EQ(intruder.error, Error::GROUP_AUTHORIZATION_FAILED);
    EXPECT_EQ(intruder.brokerID, -1);
    EXPECT_TRUE(intruder.host.empty());
    EXPECT_EQ(intruder.port, -1);
    const CoordinatorResult deniedTxn = broker.coordinatorFor(1, "orders", "intruder");
    EXPECT_EQ(deniedTxn.error, Error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED);
    EXPECT_EQ(deniedTxn.brokerID, -1);
    // A key type outside {GROUP, TRANSACTION} is a client bug.
    const CoordinatorResult bogus = broker.coordinatorFor(9, "workers", "consumer");
    EXPECT_EQ(bogus.error, Error::UNKNOWN_SERVER_ERROR);
    EXPECT_EQ(bogus.brokerID, -1);
    EXPECT_EQ(bogus.port, -1);
    std::remove(aclPath.c_str());
}

TEST(KafkaBrokerTest, OffsetDeletionAndDedicatedGroupACL) {
    const std::string aclPath = temporaryStatePath() + ".acl";
    {
        std::ofstream acl(aclPath);
        acl << "consumer,group-write,workers\n"
               "consumer,group-read,workers\n"
               "consumer,group-describe,workers\n"
               "consumer,cluster-admin,cluster\n";
    }
    MQTT::Auth auth;
    ASSERT_TRUE(auth.loadAcl(aclPath));
    Broker broker(&auth);
    broker.createTopic("events", 1, 1, {}, "consumer");
    EXPECT_THROW(broker.joinGroup("workers", "m", "c", "127.0.0.1", 10000, 3000,
                                  "consumer", "range", 10000, {}, "intruder"), BrokerError);
    const JoinGroupResult joined = joinAs(broker, "workers", "c", {}, "consumer", "range", {}, {},
                                          "consumer");
    Writer assignment;
    assignment.writeInt16(0);
    assignment.writeArrayLength(1);
    assignment.writeString("events");
    assignment.writeArrayLength(1);
    assignment.writeInt32(0);
    assignment.writeNullableBytes(nullptr);
    broker.syncGroup("workers", joined.memberID, joined.generation,
                     {{joined.memberID, assignment.finish()}}, "consumer");
    // A commit to a group that has live members must come from a member at the
    // current generation (validateOffsetCommit); generation -1 is reserved for
    // callers that store their own offsets.
    EXPECT_THROW(broker.commitOffset("workers", -1, "", "events", 0, 1, "consumer"),
                 BrokerError);
    broker.commitOffset("workers", joined.generation, joined.memberID, "events", 0, 1, "consumer");
    EXPECT_EQ(broker.fetchOffsets("workers", {{"events", 0}}, "consumer").at({"events", 0}).offset, 1);
    EXPECT_EQ(broker.fetchOffsets("workers", {{"events", 0}}, "intruder").at({"events", 0}).error,
              Error::GROUP_AUTHORIZATION_FAILED);
    // OffsetFetch v8 reports group-level failures once per group; the helper
    // behind it must agree with the per-partition path above.
    EXPECT_EQ(broker.groupFetchStatus("workers", "consumer"), Error::NONE);
    EXPECT_EQ(broker.groupFetchStatus("workers", "intruder"),
              Error::GROUP_AUTHORIZATION_FAILED);
    EXPECT_EQ(broker.groupFetchStatus("", "consumer"), Error::INVALID_GROUP_ID);
    // A store with bindings denies by default, so an unrelated group is refused
    // for a user who only has a grant on "workers".
    EXPECT_EQ(broker.groupFetchStatus("never-seen", "consumer"),
              Error::GROUP_AUTHORIZATION_FAILED);
    EXPECT_EQ(broker.describeGroups({"workers"}, "consumer").at(0).error, Error::NONE);
    EXPECT_EQ(broker.describeGroups({"workers"}, "intruder").at(0).error,
              Error::GROUP_AUTHORIZATION_FAILED);
    broker.commitOffset("workers", joined.generation, joined.memberID, "events", 0, -1, "consumer");
    // A tombstoned (or never-committed) partition reports offset = -1 with
    // error NONE so the consumer applies its own auto.offset.reset policy;
    // substituting logStartOffset would present "earliest" as a real commit.
    EXPECT_EQ(broker.fetchOffsets("workers", {{"events", 0}}, "consumer").at({"events", 0}).offset,
              -1);
    std::remove(aclPath.c_str());
}

TEST(KafkaBrokerTest, DeletesGroupsAndTheirOffsets) {
    const std::string path = temporaryStatePath();
    std::remove(path.c_str());
    {
        Broker broker(nullptr, 1, path);
        broker.createTopic("events", 1, 1, {}, {});
        std::vector<ProducedRecord> records;
        records.push_back({std::nullopt, std::vector<uint8_t>{'v'}, 1000, {}});
        ASSERT_EQ(broker.produce("events", 0, records, 1, {}).error, Error::NONE);
        broker.commitOffset("stale", -1, "", "events", 0, 1, {});
        // A group with live members cannot be deleted: the coordinator expects
        // the members to leave first.
        const JoinGroupResult joined = joinAs(broker, "live", "c", {});
        ASSERT_EQ(joined.members.size(), 1U);
        const auto results = broker.deleteGroups({"stale", "live", "absent"}, {});
        EXPECT_EQ(results.at("stale"), Error::NONE);
        EXPECT_EQ(results.at("live"), Error::NON_EMPTY_GROUP);
        EXPECT_EQ(results.at("absent"), Error::GROUP_ID_NOT_FOUND);
        // The committed offsets went with the group.
        EXPECT_EQ(broker.fetchOffsets("stale", {{"events", 0}}, {}).at({"events", 0}).offset, -1);
        // Leaving makes it deletable, and the deletion is durable.
        broker.leaveGroup("live", joined.memberID);
        EXPECT_EQ(broker.deleteGroups({"live"}, {}).at("live"), Error::NONE);
        ASSERT_TRUE(broker.flush());
    }
    {
        Broker reader(nullptr, 1, path);
        ASSERT_TRUE(reader.load());
        EXPECT_EQ(reader.fetchOffsets("stale", {{"events", 0}}, {}).at({"events", 0}).offset, -1);
        EXPECT_EQ(reader.fetchOffsets("live", {{"events", 0}}, {}).at({"events", 0}).offset, -1);
        for (const GroupDescription& group : reader.describeGroups({}, {})) {
            EXPECT_NE(group.groupID, "stale");
            EXPECT_NE(group.groupID, "live");
        }
    }
    std::remove(path.c_str());
}

TEST(KafkaBrokerTest, DeleteGroupsRequiresGroupDeletePermission) {
    const std::string aclPath = temporaryStatePath() + ".acl";
    {
        std::ofstream acl(aclPath);
        acl << "admin,cluster-admin,cluster\n"
               "consumer,group-write,workers\n"
               "consumer,group-read,workers\n"
               "consumer,group-delete,workers\n"
               "consumer,group-read,other\n"
               "consumer,group-write,other\n"
               "consumer,group-delete,other\n";
    }
    MQTT::Auth auth;
    ASSERT_TRUE(auth.loadAcl(aclPath));
    Broker broker(&auth);
    broker.createTopic("events", 1, 1, {}, "admin");
    broker.commitOffset("workers", -1, "", "events", 0, 1, "consumer");
    broker.commitOffset("other", -1, "", "events", 0, 1, "consumer");
    const auto denied = broker.deleteGroups({"other", "workers"}, "intruder");
    EXPECT_EQ(denied.at("other"), Error::GROUP_AUTHORIZATION_FAILED);
    EXPECT_EQ(denied.at("workers"), Error::GROUP_AUTHORIZATION_FAILED);
    EXPECT_EQ(broker.deleteGroups({"workers"}, "consumer").at("workers"), Error::NONE);
    EXPECT_EQ(broker.deleteGroups({"other"}, "consumer").at("other"), Error::NONE);
    std::remove(aclPath.c_str());
}

TEST(KafkaBrokerTest, DeletesGroupOffsets) {
    Broker broker;
    broker.createTopic("events", 1, 1, {}, {});
    broker.createTopic("other", 1, 1, {}, {});
    broker.commitOffset("idle", -1, "", "events", 0, 5, {});
    broker.commitOffset("idle", -1, "", "other", 0, 9, {});

    const Broker::OffsetDeleteResult result = broker.deleteGroupOffsets(
        "idle", {{"events", 0}, {"missing", 0}, {"events", 3}}, {});
    EXPECT_EQ(result.error, Error::NONE);
    EXPECT_EQ(result.partitions.at({"events", 0}), Error::NONE);
    // Unknown topics and partitions are answered before the coordinator runs.
    EXPECT_EQ(result.partitions.at({"missing", 0}), Error::UNKNOWN_TOPIC_OR_PARTITION);
    EXPECT_EQ(result.partitions.at({"events", 3}), Error::UNKNOWN_TOPIC_OR_PARTITION);
    // Only the requested offset went away.
    EXPECT_EQ(broker.fetchOffsets("idle", {{"events", 0}}, {}).at({"events", 0}).offset, -1);
    EXPECT_EQ(broker.fetchOffsets("idle", {{"other", 0}}, {}).at({"other", 0}).offset, 9);
    EXPECT_EQ(broker.deleteGroupOffsets("absent", {{"events", 0}}, {}).error,
              Error::GROUP_ID_NOT_FOUND);

    // A live consumer group keeps the offsets of the topics it still
    // subscribes to, but may drop the ones it unsubscribed from.
    Writer subscription;
    subscription.writeInt16(0);
    subscription.writeArrayLength(1);
    subscription.writeString("events");
    subscription.writeBytes({});
    broker.commitOffset("live", -1, "", "events", 0, 5, {});
    broker.commitOffset("live", -1, "", "other", 0, 7, {});
    (void)joinAs(broker, "live", "c", subscription.finish());
    const Broker::OffsetDeleteResult guarded =
        broker.deleteGroupOffsets("live", {{"events", 0}, {"other", 0}}, {});
    EXPECT_EQ(guarded.error, Error::NONE);
    EXPECT_EQ(guarded.partitions.at({"events", 0}), Error::GROUP_SUBSCRIBED_TO_TOPIC);
    EXPECT_EQ(guarded.partitions.at({"other", 0}), Error::NONE);
    EXPECT_EQ(broker.fetchOffsets("live", {{"events", 0}}, {}).at({"events", 0}).offset, 5);
    EXPECT_EQ(broker.fetchOffsets("live", {{"other", 0}}, {}).at({"other", 0}).offset, -1);

    // A non-consumer group with members cannot lose offsets at all.
    (void)joinAs(broker, "worker", "c", {}, "connect", "range");
    EXPECT_EQ(broker.deleteGroupOffsets("worker", {{"events", 0}}, {}).error,
              Error::NON_EMPTY_GROUP);
}

TEST(KafkaBrokerTest, OffsetCommitValidatesMembersAndGenerations) {
    Broker broker;
    broker.createTopic("events", 1, 1, {}, {});
    const auto commitError = [&](const std::string& group, int32_t generation,
                                 const std::string& member, const std::string& instance = {}) {
        try {
            broker.commitOffset(group, generation, member, "events", 0, 5, {}, -1, instance);
        } catch (const BrokerError& error) {
            return error.code;
        }
        return Error::NONE;
    };

    // GroupCoordinator.handleCommitOffsets: an unknown group is created only for
    // an offset-only commit; a generation-tagged commit names a cohort the
    // coordinator never handed a generation to.
    EXPECT_EQ(commitError("fresh", 0, ""), Error::ILLEGAL_GENERATION);
    EXPECT_EQ(commitError("fresh", -1, ""), Error::NONE);
    EXPECT_EQ(broker.fetchOffsets("fresh", {{"events", 0}}, {}).at({"events", 0}).offset, 5);

    // A group with a live member admits only that member's commit at the
    // current generation; generation -1 is not a wildcard.
    const JoinGroupResult joined = joinAs(broker, "live", "c");
    ASSERT_EQ(joined.members.size(), 1U);
    EXPECT_EQ(commitError("live", -1, ""), Error::UNKNOWN_MEMBER_ID);
    EXPECT_EQ(commitError("live", -1, "ghost"), Error::UNKNOWN_MEMBER_ID);
    EXPECT_EQ(commitError("live", -1, joined.memberID), Error::ILLEGAL_GENERATION);
    EXPECT_EQ(commitError("live", joined.generation + 1, joined.memberID),
              Error::ILLEGAL_GENERATION);
    // A join leaves the group in CompletingRebalance, the one live state that
    // refuses a validated commit (the member has the assignment but has not
    // synced yet).
    EXPECT_EQ(commitError("live", joined.generation, joined.memberID),
              Error::REBALANCE_IN_PROGRESS);
    broker.syncGroup("live", joined.memberID, joined.generation, groupAssignment({joined.memberID}));
    EXPECT_EQ(commitError("live", joined.generation, joined.memberID), Error::NONE);

    // Once the only member leaves, the group is empty again and an offset-only
    // commit is allowed even when it echoes a member id.
    broker.leaveGroup("live", joined.memberID);
    EXPECT_EQ(commitError("live", -1, joined.memberID), Error::NONE);

    // A member leaving a two-member group starts a rebalance without dropping
    // the survivor: its commit at the new generation is still accepted, since
    // only CompletingRebalance refuses one (Kafka's doCommitOffsets keeps
    // PreparingRebalance open and treats the commit as a heartbeat).
    const JoinGroupResult first = joinAs(broker, "leaving", "a");
    const JoinGroupResult second = joinAs(broker, "leaving", "b");
    ASSERT_EQ(second.generation, first.generation + 1);
    broker.syncGroup("leaving", first.memberID, second.generation,
                     groupAssignment({first.memberID, second.memberID}));
    broker.syncGroup("leaving", second.memberID, second.generation, {});
    ASSERT_EQ(broker.describeGroups({"leaving"}, {}).at(0).state, "Stable");
    broker.leaveGroup("leaving", first.memberID);
    ASSERT_EQ(broker.describeGroups({"leaving"}, {}).at(0).state, "PreparingRebalance");
    EXPECT_EQ(commitError("leaving", second.generation + 1, second.memberID), Error::NONE);
}

TEST(KafkaBrokerTest, TopicAutoCreateKnob) {
    // Default: auto-create on, the historical behaviour of this broker and
    // Apache Kafka's classic auto.create.topics.enable default.
    Broker defaultBroker;
    std::vector<ProducedRecord> records(1);
    records[0].value = std::vector<uint8_t>{'x'};
    records[0].timestamp = 1;
    EXPECT_EQ(defaultBroker.produce("fresh.topic", 0, records, 1, "").error, Error::NONE);
    EXPECT_FALSE(defaultBroker.partitions("fresh.topic").empty());

    // With the knob off, Produce and Metadata both answer
    // UNKNOWN_TOPIC_OR_PARTITION instead of creating the topic.
    Broker strict(nullptr, 1, {}, 1024 * 1024, 1024LL * 1024 * 1024, "localhost", 9092, false);
    EXPECT_EQ(strict.produce("fresh.topic", 0, records, 1, "").error,
              Error::UNKNOWN_TOPIC_OR_PARTITION);
    EXPECT_EQ(strict.topics({"fresh.topic"}, true, "", false).at(0).error,
              Error::UNKNOWN_TOPIC_OR_PARTITION);
    EXPECT_TRUE(strict.partitions("fresh.topic").empty());

    // Explicit creation (CreateTopics / the state file) still works with the
    // knob off: only *implicit* creation is gated.
    Broker explicitBroker(nullptr, 1, {}, 1024 * 1024, 1024LL * 1024 * 1024,
                          "localhost", 9092, false);
    explicitBroker.createTopic("managed", 1, 1, {}, "");
    EXPECT_EQ(explicitBroker.produce("managed", 0, records, 1, "").error, Error::NONE);
}

TEST(KafkaBrokerTest, OffsetFetchAuthorizesDescribeAndHidesDeniedTopics) {
    const std::string aclPath = temporaryStatePath() + ".offset-fetch-acl";
    {
        std::ofstream acl(aclPath);
        acl << "admin,read,events\n"
               "admin,write,events\n"
               "admin,group-read,workers\n"
               "admin,cluster-admin,cluster\n"
               // OffsetFetch gates the group on DESCRIBE, not READ.
               "consumer,group-describe,workers\n";
    }
    MQTT::Auth auth;
    ASSERT_TRUE(auth.loadAcl(aclPath));
    Broker broker(&auth);
    broker.createTopic("events", 1, 1, {}, "admin");
    broker.commitOffset("workers", -1, "", "events", 0, 1, "admin");
    // A null topics array must not leak offsets of a topic the caller cannot
    // DESCRIBE: the topic disappears from the answer instead of being reported
    // as an error (KafkaApis.fetchAllOffsetsForGroup).
    EXPECT_TRUE(broker.fetchOffsets("workers", {}, "consumer").empty());
    // Naming the topic still gets the per-partition error.
    const auto result = broker.fetchOffsets("workers", {{"events", 0}}, "consumer");
    EXPECT_EQ(result.at({"events", 0}).error, Error::TOPIC_AUTHORIZATION_FAILED);
    // Group READ alone is not enough to describe a group's offsets.
    const std::string readOnlyAcl = temporaryStatePath() + ".offset-fetch-read-acl";
    {
        std::ofstream acl(readOnlyAcl);
        acl << "consumer,group-read,workers\n"
               "admin,cluster-admin,cluster\n";
    }
    MQTT::Auth readOnlyAuth;
    ASSERT_TRUE(readOnlyAuth.loadAcl(readOnlyAcl));
    Broker readOnlyBroker(&readOnlyAuth);
    readOnlyBroker.createTopic("events", 1, 1, {}, "admin");
    readOnlyBroker.commitOffset("workers", -1, "", "events", 0, 1, "consumer");
    EXPECT_EQ(readOnlyBroker.groupFetchStatus("workers", "consumer"),
              Error::GROUP_AUTHORIZATION_FAILED);
    std::remove(aclPath.c_str());
    std::remove(readOnlyAcl.c_str());
}

TEST(KafkaBrokerTest, OffsetForLeaderEpochReportsLogEndAndFences) {
    Broker broker;
    broker.createTopic("events", 2, 1, {}, {});
    std::vector<ProducedRecord> records;
    for (int i = 0; i < 3; ++i) {
        records.push_back({std::nullopt, std::vector<uint8_t>{'v'}, 1000 + i, {}});
    }
    ASSERT_EQ(broker.produce("events", 0, records, 1, {}).error, Error::NONE);

    // Epoch 0 is the live epoch: its end offset is the log end offset.
    const EpochEndOffset current = broker.lastOffsetForLeaderEpoch("events", 0, 0, 0, {});
    EXPECT_EQ(current.error, Error::NONE);
    EXPECT_EQ(current.leaderEpoch, 0);
    EXPECT_EQ(current.endOffset, 3);

    // -1 skips the fence, as legacy clients send.
    EXPECT_EQ(broker.lastOffsetForLeaderEpoch("events", 0, -1, 0, {}).endOffset, 3);

    // A caller whose current epoch is ahead of this broker is unknown to us;
    // an epoch newer than any recorded one is undefined, not an error.
    EXPECT_EQ(broker.lastOffsetForLeaderEpoch("events", 0, 1, 0, {}).error,
              Error::UNKNOWN_LEADER_EPOCH);
    const EpochEndOffset future = broker.lastOffsetForLeaderEpoch("events", 0, 0, 5, {});
    EXPECT_EQ(future.error, Error::NONE);
    EXPECT_EQ(future.endOffset, -1);

    EXPECT_EQ(broker.lastOffsetForLeaderEpoch("missing", 0, 0, 0, {}).error,
              Error::UNKNOWN_TOPIC_OR_PARTITION);
    EXPECT_EQ(broker.lastOffsetForLeaderEpoch("events", 9, 0, 0, {}).error,
              Error::UNKNOWN_TOPIC_OR_PARTITION);
}

TEST(KafkaBrokerTest, LeaderEpochCacheSurvivesRestart) {
    const std::string path = temporaryStatePath() + ".epoch";
    std::filesystem::remove(path);
    std::filesystem::remove(path + ".offset");
    std::filesystem::remove_all(path + ".d");
    {
        Broker writer(nullptr, 1, path);
        writer.createTopic("events", 1, 1, {}, {});
        std::vector<ProducedRecord> records;
        records.push_back({std::nullopt, std::vector<uint8_t>{'v'}, 1000, {}});
        ASSERT_EQ(writer.produce("events", 0, records, 1, {}).error, Error::NONE);
        ASSERT_TRUE(writer.flush());
    }
    {
        Broker reader(nullptr, 1, path);
        ASSERT_TRUE(reader.load());
        const EpochEndOffset result = reader.lastOffsetForLeaderEpoch("events", 0, 0, 0, {});
        EXPECT_EQ(result.error, Error::NONE);
        EXPECT_EQ(result.leaderEpoch, 0);
        EXPECT_EQ(result.endOffset, 1);
    }
    std::filesystem::remove(path);
    std::filesystem::remove(path + ".offset");
    std::filesystem::remove_all(path + ".d");
}

TEST(KafkaBrokerTest, DescribeLogDirsReportsPartitionSizes) {
    Broker broker;
    broker.createTopic("logs", 2, 1, {}, {});
    std::vector<ProducedRecord> records;
    records.push_back({std::nullopt, std::vector<uint8_t>{'v'}, 1000, {}});
    ASSERT_EQ(broker.produce("logs", 0, records, 1, {}).error, Error::NONE);

    const auto all = broker.logDirInfo({}, true, {});
    ASSERT_EQ(all.size(), 2U);
    int64_t filled = -1;
    int64_t empty = -1;
    for (const auto& entry : all) {
        EXPECT_EQ(entry.offsetLag, 0);
        EXPECT_GE(entry.size, 0);
        if (entry.partition == 0) filled = entry.size;
        if (entry.partition == 1) empty = entry.size;
    }
    EXPECT_GT(filled, 0);
    EXPECT_GE(filled, empty);
    EXPECT_FALSE(broker.logDirectory().empty());

    const auto only = broker.logDirInfo({{"logs", {1}}}, false, {});
    ASSERT_EQ(only.size(), 1U);
    EXPECT_EQ(only[0].partition, 1);
    EXPECT_TRUE(broker.logDirInfo({{"logs", {9}}}, false, {}).empty());
    EXPECT_TRUE(broker.logDirInfo({{"missing", {}}}, false, {}).empty());
}

TEST(KafkaBrokerTest, TransactionIntrospectionReportsOngoingAndEmpty) {
    Broker broker;
    broker.createTopic("txn", 2, 1, {}, {});

    // An idempotent producer (no transactional id) must stay invisible.
    const InitProducerResult idempotent = broker.initProducerID("", 0, "plain-client", {});
    ASSERT_EQ(idempotent.error, Error::NONE);

    const InitProducerResult init = broker.initProducerID("orders-tx", 60000, "client", {});
    ASSERT_EQ(init.error, Error::NONE);

    // Freshly initialised, nothing open yet.
    const TransactionDescription idle = broker.describeTransaction("orders-tx", {});
    EXPECT_EQ(idle.error, Error::NONE);
    EXPECT_EQ(idle.state, "Empty");
    EXPECT_EQ(idle.producerID, init.producerID);
    EXPECT_EQ(idle.producerEpoch, init.producerEpoch);
    EXPECT_EQ(idle.transactionTimeoutMs, 60000);
    EXPECT_EQ(idle.transactionStartTimeMs, -1);
    EXPECT_TRUE(idle.topics.empty());

    std::vector<std::string> unknown;
    auto summaries = broker.listTransactions({}, {}, -1, unknown, {});
    ASSERT_EQ(summaries.size(), 1U);
    EXPECT_EQ(summaries[0].transactionalID, "orders-tx");
    EXPECT_EQ(summaries[0].state, "Empty");
    EXPECT_TRUE(unknown.empty());

    // Enrol two partitions and write a record: the transaction is open and
    // both enrolled and written partitions are reported.
    const auto added = broker.addPartitionsToTxn("orders-tx", init.producerID, init.producerEpoch,
                                                 {{"txn", {0, 1}}}, {});
    ASSERT_EQ(added.size(), 2U);
    ASSERT_EQ(added.at({"txn", 0}), Error::NONE);
    std::vector<ProducedRecord> records;
    records.push_back({std::nullopt, std::vector<uint8_t>{'v'}, 1000, {}});
    records.back().producerID = init.producerID;
    records.back().producerEpoch = init.producerEpoch;
    records.back().sequence = 0;
    ASSERT_EQ(broker.produce("txn", 0, records, 1, {}, "orders-tx").error, Error::NONE);

    const TransactionDescription ongoing = broker.describeTransaction("orders-tx", {});
    EXPECT_EQ(ongoing.error, Error::NONE);
    EXPECT_EQ(ongoing.state, "Ongoing");
    EXPECT_GT(ongoing.transactionStartTimeMs, 0);
    ASSERT_EQ(ongoing.topics.size(), 1U);
    EXPECT_EQ(ongoing.topics.at("txn"), (std::vector<int32_t>{0, 1}));

    summaries = broker.listTransactions({"Ongoing"}, {}, -1, unknown, {});
    ASSERT_EQ(summaries.size(), 1U);
    EXPECT_EQ(summaries[0].state, "Ongoing");
    EXPECT_TRUE(broker.listTransactions({"Empty"}, {}, -1, unknown, {}).empty());
    EXPECT_TRUE(broker.listTransactions({}, {init.producerID + 1}, -1, unknown, {}).empty());
    EXPECT_EQ(broker.listTransactions({}, {init.producerID}, -1, unknown, {}).size(), 1U);

    summaries = broker.listTransactions({"Bogus", "PrepareCommit"}, {}, -1, unknown, {});
    ASSERT_EQ(unknown.size(), 1U);
    EXPECT_EQ(unknown[0], "Bogus");
    // PrepareCommit is a valid filter, so it simply matches nothing.
    EXPECT_TRUE(summaries.empty());

    // KIP-994: a non-negative duration filter drops transactions that started
    // that recently. The transaction above was opened milliseconds ago, so a
    // one-hour filter hides it even though the state matches.
    unknown.clear();
    EXPECT_TRUE(broker.listTransactions({}, {}, 3600000, unknown, {}).empty());
    EXPECT_TRUE(unknown.empty());

    // Completing the transaction resets its start timestamp to 0, and Kafka
    // filters on `now - start <= filter`, so the long-finished transaction is
    // reported again under the same filter while `-1` keeps everything.
    broker.endTxn("orders-tx", init.producerID, init.producerEpoch, true, {});
    summaries = broker.listTransactions({}, {}, 3600000, unknown, {});
    ASSERT_EQ(summaries.size(), 1U);
    EXPECT_EQ(summaries[0].state, "Empty");
    EXPECT_EQ(broker.listTransactions({}, {}, -1, unknown, {}).size(), 1U);
}

TEST(KafkaBrokerTest, DescribeTransactionRejectsUnknownIDs) {
    Broker broker;
    broker.createTopic("txn", 1, 1, {}, {});
    const InitProducerResult idempotent = broker.initProducerID("", 0, "plain-client", {});
    ASSERT_EQ(idempotent.error, Error::NONE);

    const TransactionDescription missing = broker.describeTransaction("never-seen", {});
    EXPECT_EQ(missing.error, Error::TRANSACTIONAL_ID_NOT_FOUND);
    EXPECT_EQ(missing.transactionalID, "never-seen");

    std::vector<std::string> unknown;
    EXPECT_TRUE(broker.listTransactions({}, {}, -1, unknown, {}).empty());
    std::vector<std::string> stateFilters;
    EXPECT_TRUE(broker.listTransactions({}, {idempotent.producerID}, -1, unknown, {}).empty());
}

TEST(KafkaBrokerTest, TransactionIntrospectionSurvivesRestart) {
    const std::string path = temporaryStatePath() + ".txn";
    std::filesystem::remove(path);
    std::filesystem::remove(path + ".offset");
    std::filesystem::remove_all(path + ".d");
    int64_t producerID = -1;
    {
        Broker writer(nullptr, 1, path);
        writer.createTopic("txn", 1, 1, {}, {});
        const InitProducerResult init = writer.initProducerID("tx", 60000, "client", {});
        ASSERT_EQ(init.error, Error::NONE);
        producerID = init.producerID;
        ASSERT_EQ(writer.addPartitionsToTxn("tx", init.producerID, init.producerEpoch,
                                            {{"txn", {0}}}, {}).size(), 1U);
        ASSERT_TRUE(writer.flush());
    }
    {
        Broker reader(nullptr, 1, path);
        ASSERT_TRUE(reader.load());
        const TransactionDescription description = reader.describeTransaction("tx", {});
        EXPECT_EQ(description.error, Error::NONE);
        EXPECT_EQ(description.state, "Ongoing");
        EXPECT_EQ(description.producerID, producerID);
        ASSERT_EQ(description.topics.size(), 1U);
        EXPECT_EQ(description.topics.at("txn"), (std::vector<int32_t>{0}));
        std::vector<std::string> unknown;
        ASSERT_EQ(reader.listTransactions({}, {}, -1, unknown, {}).size(), 1U);
    }
    std::filesystem::remove(path);
    std::filesystem::remove(path + ".offset");
    std::filesystem::remove_all(path + ".d");
}

TEST(KafkaBrokerTest, DescribeProducersReportsIdempotentAndTransactionalState) {
    Broker broker;
    broker.createTopic("dp", 2, 1, {}, {});

    // Idempotent producers must be registered first, exactly as a client does
    // with InitProducerID; only then does the broker track their sequence.
    const InitProducerResult idem = broker.initProducerID("", 0, "idem-client", {});
    ASSERT_EQ(idem.error, Error::NONE);

    std::vector<ProducedRecord> records;
    for (int32_t sequence = 0; sequence < 3; ++sequence) {
        ProducedRecord record;
        record.value = std::vector<uint8_t>{'v'};
        record.producerID = idem.producerID;
        record.producerEpoch = idem.producerEpoch;
        record.sequence = sequence;
        records.push_back(record);
    }
    ASSERT_EQ(broker.produce("dp", 0, records, 1, {}).error, Error::NONE);

    const auto idempotent = broker.describeProducers("dp", {0, 1}, {});
    ASSERT_EQ(idempotent.size(), 2U);
    EXPECT_EQ(idempotent[0].error, Error::NONE);
    ASSERT_EQ(idempotent[0].activeProducers.size(), 1U);
    EXPECT_EQ(idempotent[0].activeProducers[0].producerID, idem.producerID);
    EXPECT_EQ(idempotent[0].activeProducers[0].producerEpoch, idem.producerEpoch);
    EXPECT_EQ(idempotent[0].activeProducers[0].lastSequence, 2);
    EXPECT_EQ(idempotent[0].activeProducers[0].currentTxnStartOffset, -1);
    EXPECT_GT(idempotent[0].activeProducers[0].lastTimestamp, 0);
    EXPECT_EQ(idempotent[0].activeProducers[0].lastOffset, 2);
    // Partition 1 never saw a producer.
    EXPECT_EQ(idempotent[1].error, Error::NONE);
    EXPECT_TRUE(idempotent[1].activeProducers.empty());

    const auto unknownPartition = broker.describeProducers("dp", {9}, {});
    ASSERT_EQ(unknownPartition.size(), 1U);
    EXPECT_EQ(unknownPartition[0].error, Error::UNKNOWN_TOPIC_OR_PARTITION);
    EXPECT_FALSE(unknownPartition[0].errorMessage.empty());
    EXPECT_EQ(broker.describeProducers("nope", {0}, {})[0].error,
              Error::UNKNOWN_TOPIC_OR_PARTITION);

    // A transactional producer on the same partition: the open transaction's
    // first offset is where its records start.
    const InitProducerResult init = broker.initProducerID("dp-tx", 60000, "client", {});
    ASSERT_EQ(init.error, Error::NONE);
    ASSERT_EQ(broker.addPartitionsToTxn("dp-tx", init.producerID, init.producerEpoch,
                                        {{"dp", {0}}}, {}).size(), 1U);
    std::vector<ProducedRecord> txnRecords;
    ProducedRecord first;
    first.value = std::vector<uint8_t>{'t'};
    first.producerID = init.producerID;
    first.producerEpoch = init.producerEpoch;
    first.sequence = 0;
    txnRecords.push_back(first);
    ASSERT_EQ(broker.produce("dp", 0, txnRecords, 1, {}, "dp-tx").error, Error::NONE);

    auto described = broker.describeProducers("dp", {0}, {});
    ASSERT_EQ(described[0].activeProducers.size(), 2U);
    // Newest writer first.
    EXPECT_EQ(described[0].activeProducers[0].producerID, init.producerID);
    EXPECT_EQ(described[0].activeProducers[0].currentTxnStartOffset, 3);
    EXPECT_EQ(described[0].activeProducers[0].lastSequence, 0);
    EXPECT_EQ(described[0].activeProducers[1].producerID, idem.producerID);

    // A second record inside the same transaction keeps the same start offset.
    txnRecords.front().sequence = 1;
    ASSERT_EQ(broker.produce("dp", 0, txnRecords, 1, {}, "dp-tx").error, Error::NONE);
    described = broker.describeProducers("dp", {0}, {});
    EXPECT_EQ(described[0].activeProducers[0].currentTxnStartOffset, 3);
    EXPECT_EQ(described[0].activeProducers[0].lastSequence, 1);

    // The commit marker closes the transaction but keeps the producer visible.
    broker.endTxn("dp-tx", init.producerID, init.producerEpoch, true, {});
    described = broker.describeProducers("dp", {0}, {});
    ASSERT_EQ(described[0].activeProducers.size(), 2U);
    EXPECT_EQ(described[0].activeProducers[0].producerID, init.producerID);
    EXPECT_EQ(described[0].activeProducers[0].currentTxnStartOffset, -1);
    EXPECT_EQ(described[0].activeProducers[0].lastSequence, 1);
}

TEST(KafkaBrokerTest, DescribeProducersRebuildsFromTheLogAfterRestart) {
    const std::string path = temporaryStatePath() + ".prod";
    std::filesystem::remove(path);
    std::filesystem::remove(path + ".offset");
    std::filesystem::remove_all(path + ".d");
    {
        Broker writer(nullptr, 1, path);
        writer.createTopic("dp", 1, 1, {}, {});
        const InitProducerResult idem = writer.initProducerID("", 0, "idem-client", {});
        ASSERT_EQ(idem.error, Error::NONE);
        std::vector<ProducedRecord> records;
        for (int32_t sequence = 0; sequence < 4; ++sequence) {
            ProducedRecord record;
            record.value = std::vector<uint8_t>{'v'};
            record.producerID = idem.producerID;
            record.producerEpoch = idem.producerEpoch;
            record.sequence = sequence;
            records.push_back(record);
        }
        ASSERT_EQ(writer.produce("dp", 0, records, 1, {}).error, Error::NONE);
        ASSERT_TRUE(writer.flush());
    }
    {
        Broker reader(nullptr, 1, path);
        ASSERT_TRUE(reader.load());
        const auto described = reader.describeProducers("dp", {0}, {});
        ASSERT_EQ(described[0].activeProducers.size(), 1U);
        EXPECT_EQ(described[0].activeProducers[0].producerID, 1);
        EXPECT_EQ(described[0].activeProducers[0].producerEpoch, 0);
        EXPECT_EQ(described[0].activeProducers[0].lastSequence, 3);
        EXPECT_EQ(described[0].activeProducers[0].lastOffset, 3);
        EXPECT_EQ(described[0].activeProducers[0].currentTxnStartOffset, -1);
    }
    std::filesystem::remove(path);
    std::filesystem::remove(path + ".offset");
    std::filesystem::remove_all(path + ".d");
}

TEST(KafkaBrokerTest, InitProducerIdBumpsEpochForTheCurrentProducer) {
    Broker broker;
    const InitProducerResult fresh = broker.initProducerID("bump", 30000, "client", {});
    ASSERT_EQ(fresh.error, Error::NONE);
    EXPECT_EQ(fresh.producerEpoch, 0);

    // Without an expected pair the coordinator still bumps in place, which is
    // what an older client that just retried InitProducerId sees.
    const InitProducerResult bumped = broker.initProducerID("bump", 30000, "client", {});
    EXPECT_EQ(bumped.error, Error::NONE);
    EXPECT_EQ(bumped.producerID, fresh.producerID);
    EXPECT_EQ(bumped.producerEpoch, fresh.producerEpoch + 1);

    // KIP-360 explicit resume: presenting the id and epoch we hold bumps it
    // again instead of allocating a new producer id.
    const InitProducerResult resumed =
        broker.initProducerID("bump", 30000, "client", {}, bumped.producerID, bumped.producerEpoch);
    EXPECT_EQ(resumed.error, Error::NONE);
    EXPECT_EQ(resumed.producerID, fresh.producerID);
    EXPECT_EQ(resumed.producerEpoch, bumped.producerEpoch + 1);
}

TEST(KafkaBrokerTest, InitProducerIdFencesStaleProducerWithoutTouchingState) {
    Broker broker;
    broker.createTopic("ft", 1, 1, {}, {});
    const InitProducerResult first = broker.initProducerID("fence", 30000, "client", {});
    const InitProducerResult second = broker.initProducerID("fence", 30000, "client", {});
    ASSERT_EQ(first.error, Error::NONE);
    ASSERT_EQ(second.error, Error::NONE);
    EXPECT_EQ(second.producerID, first.producerID);
    EXPECT_EQ(second.producerEpoch, first.producerEpoch + 1);

    // The superseded incarnation is fenced (KIP-360) and learns nothing.
    const InitProducerResult fenced =
        broker.initProducerID("fence", 30000, "client", {}, first.producerID, first.producerEpoch);
    EXPECT_EQ(fenced.error, Error::PRODUCER_FENCED);
    EXPECT_EQ(fenced.producerID, -1);
    EXPECT_EQ(fenced.producerEpoch, -1);

    // The fencing attempt must not disturb the live producer.
    const TransactionDescription description = broker.describeTransaction("fence", {});
    EXPECT_EQ(description.error, Error::NONE);
    EXPECT_EQ(description.producerID, second.producerID);
    EXPECT_EQ(description.producerEpoch, second.producerEpoch);
    EXPECT_EQ(description.state, "Empty");
    EXPECT_EQ(broker.addPartitionsToTxn("fence", second.producerID, second.producerEpoch,
                                       {{"ft", {0}}}, {}).at({"ft", 0}), Error::NONE);
}

TEST(KafkaBrokerTest, IdempotentProducerGetsAFreshIdOnEveryInit) {
    Broker broker;
    const InitProducerResult first = broker.initProducerID("", 0, "plain-client", {});
    const InitProducerResult second = broker.initProducerID("", 0, "plain-client", {});
    ASSERT_EQ(first.error, Error::NONE);
    ASSERT_EQ(second.error, Error::NONE);
    EXPECT_EQ(first.producerEpoch, 0);
    EXPECT_EQ(second.producerEpoch, 0);
    EXPECT_NE(second.producerID, first.producerID);
}

TEST(KafkaBrokerTest, InitProducerIdRotationLeavesALoadableSnapshot) {
    const std::string path = temporaryStatePath() + ".bump";
    std::filesystem::remove(path);
    std::filesystem::remove(path + ".offset");
    std::filesystem::remove_all(path + ".d");
    int64_t producerID = -1;
    int16_t producerEpoch = -1;
    {
        Broker writer(nullptr, 1, path);
        writer.createTopic("bt", 1, 1, {}, {});
        // Two initialisations rotate the idempotent producer, which used to
        // leave stale sequence entries with a sentinel epoch in the snapshot.
        ASSERT_EQ(writer.initProducerID("", 0, "plain", {}).error, Error::NONE);
        const InitProducerResult init = writer.initProducerID("", 0, "plain", {});
        ASSERT_EQ(init.error, Error::NONE);
        const InitProducerResult bumped = writer.initProducerID("", 0, "plain", {});
        ASSERT_EQ(bumped.error, Error::NONE);
        const InitProducerResult txn = writer.initProducerID("bt-tx", 30000, "client", {});
        ASSERT_EQ(txn.error, Error::NONE);
        const InitProducerResult resumed =
            writer.initProducerID("bt-tx", 30000, "client", {}, txn.producerID, txn.producerEpoch);
        ASSERT_EQ(resumed.error, Error::NONE);
        producerID = resumed.producerID;
        producerEpoch = resumed.producerEpoch;
        ASSERT_TRUE(writer.flush());
    }
    {
        Broker reader(nullptr, 1, path);
        ASSERT_TRUE(reader.load());
        const TransactionDescription description = reader.describeTransaction("bt-tx", {});
        EXPECT_EQ(description.error, Error::NONE);
        EXPECT_EQ(description.producerID, producerID);
        EXPECT_EQ(description.producerEpoch, producerEpoch);
    }
    std::filesystem::remove(path);
    std::filesystem::remove(path + ".offset");
    std::filesystem::remove_all(path + ".d");
}

TEST(KafkaBrokerTest, CreateTopicValidateOnlyDoesNotCreate) {
    Broker broker;
    // The dry run passes every check but leaves the topic map untouched.
    broker.createTopic("dry", 2, 1, {{"retention.ms", "1000"}}, {}, true);
    EXPECT_EQ(broker.partitions("dry").size(), 0U);
    EXPECT_EQ(broker.topics({"dry"}, false, "", false).at(0).error,
              Error::UNKNOWN_TOPIC_OR_PARTITION);

    // Validation still runs: bad topology, name and config all throw.
    EXPECT_THROW(broker.createTopic("dry", 0, 1, {}, {}, true), BrokerError);
    EXPECT_THROW(broker.createTopic("dry", 1, 2, {}, {}, true), BrokerError);
    EXPECT_THROW(broker.createTopic("bad/topic", 1, 1, {}, {}, true), BrokerError);
    EXPECT_THROW(broker.createTopic("dry", 1, 1, {{"segment.bytes", "10"}}, {}, true),
                 BrokerError);

    broker.createTopic("dry", 2, 1, {}, {});
    EXPECT_EQ(broker.partitions("dry").size(), 2U);
    // Existence is checked before the dry-run short circuit.
    try {
        broker.createTopic("dry", 2, 1, {}, {}, true);
        FAIL() << "expected TOPIC_ALREADY_EXISTS";
    } catch (const BrokerError& error) {
        EXPECT_EQ(error.code, Error::TOPIC_ALREADY_EXISTS);
    }
}

TEST(KafkaBrokerTest, CreatePartitionsValidateOnlyDoesNotCreate) {
    Broker broker;
    broker.createTopic("parts", 1, 1, {}, {});
    broker.createPartitions("parts", 3, {}, true);
    EXPECT_EQ(broker.partitions("parts").size(), 1U);
    // Failing validations still fire on a dry run.
    EXPECT_THROW(broker.createPartitions("parts", 1, {}, true), BrokerError);
    EXPECT_THROW(broker.createPartitions("missing", 2, {}, true), BrokerError);
    broker.createPartitions("parts", 3, {}, false);
    EXPECT_EQ(broker.partitions("parts").size(), 3U);
}

TEST(KafkaBrokerTest, AlterConfigsReplacesTopicConfigs) {
    Broker broker;
    broker.createTopic("cfg", 1, 1, {{"retention.ms", "1000"}}, {});

    // Full replace: the sent set becomes the whole dynamic config.
    broker.alterTopicConfigs("cfg", {{"cleanup.policy", "compact", 0},
                                     {"segment.bytes", "2048", 0}}, false, {});
    auto meta = broker.topics({"cfg"}, false, "", false);
    ASSERT_EQ(meta.size(), 1U);
    EXPECT_EQ(meta[0].configs.at("cleanup.policy"), "compact");
    EXPECT_EQ(meta[0].configs.at("segment.bytes"), "2048");
    EXPECT_EQ(meta[0].configs.count("retention.ms"), 0U); // omitted key reset

    // validate_only checks the values but does not persist.
    broker.alterTopicConfigs("cfg", {{"retention.ms", "5000", 0}}, true, {});
    meta = broker.topics({"cfg"}, false, "", false);
    EXPECT_EQ(meta[0].configs.count("retention.ms"), 0U);

    // A bad value leaves the previous config untouched.
    EXPECT_THROW(broker.alterTopicConfigs("cfg", {{"segment.bytes", "10", 0}}, false, {}),
                 BrokerError);
    meta = broker.topics({"cfg"}, false, "", false);
    EXPECT_EQ(meta[0].configs.at("segment.bytes"), "2048");

    // Unknown key and unknown topic are both rejected.
    EXPECT_THROW(broker.alterTopicConfigs("cfg", {{"nope.key", "1", 0}}, false, {}),
                 BrokerError);
    EXPECT_THROW(broker.alterTopicConfigs("missing", {{"retention.ms", "1", 0}}, false, {}),
                 BrokerError);
}

TEST(KafkaBrokerTest, IncrementalAlterConfigsSetDeleteAndRejectsAppend) {
    Broker broker;
    broker.createTopic("inc", 1, 1, {{"retention.ms", "1000"}, {"segment.bytes", "4096"}}, {});

    // SET upserts one key and leaves the others alone.
    broker.incrementTopicConfigs("inc", {{"retention.ms", "2000", 0},
                                         {"cleanup.policy", "compact", 0}}, false, {});
    auto meta = broker.topics({"inc"}, false, "", false);
    EXPECT_EQ(meta[0].configs.at("retention.ms"), "2000");
    EXPECT_EQ(meta[0].configs.at("cleanup.policy"), "compact");
    EXPECT_EQ(meta[0].configs.at("segment.bytes"), "4096"); // untouched

    // DELETE removes just that key.
    broker.incrementTopicConfigs("inc", {{"cleanup.policy", "", 1}}, false, {});
    meta = broker.topics({"inc"}, false, "", false);
    EXPECT_EQ(meta[0].configs.count("cleanup.policy"), 0U);
    EXPECT_EQ(meta[0].configs.at("retention.ms"), "2000");

    // validate_only does not persist.
    broker.incrementTopicConfigs("inc", {{"retention.ms", "9999", 0}}, true, {});
    meta = broker.topics({"inc"}, false, "", false);
    EXPECT_EQ(meta[0].configs.at("retention.ms"), "2000");

    // APPEND (2) / SUBTRACT (3) are rejected for scalar configs.
    EXPECT_THROW(broker.incrementTopicConfigs("inc", {{"retention.ms", "1", 2}}, false, {}),
                 BrokerError);
    EXPECT_THROW(broker.incrementTopicConfigs("inc", {{"retention.ms", "1", 3}}, false, {}),
                 BrokerError);
    EXPECT_THROW(broker.incrementTopicConfigs("inc", {{"retention.ms", "bad", 0}}, false, {}),
                 BrokerError);
}

TEST(KafkaBrokerTest, AlterConfigsSurviveRestart) {
    const std::string path = temporaryStatePath() + ".cfg";
    std::filesystem::remove(path);
    std::filesystem::remove(path + ".offset");
    std::filesystem::remove_all(path + ".d");
    {
        Broker writer(nullptr, 1, path);
        writer.createTopic("cfg", 1, 1, {}, {});
        writer.alterTopicConfigs("cfg", {{"retention.ms", "1234", 0}}, false, {});
        writer.incrementTopicConfigs("cfg", {{"cleanup.policy", "compact", 0}}, false, {});
        ASSERT_TRUE(writer.flush());
    }
    {
        Broker reader(nullptr, 1, path);
        ASSERT_TRUE(reader.load());
        const auto meta = reader.topics({"cfg"}, false, "", false);
        ASSERT_EQ(meta.size(), 1U);
        EXPECT_EQ(meta[0].configs.at("retention.ms"), "1234");
        EXPECT_EQ(meta[0].configs.at("cleanup.policy"), "compact");
    }
    std::filesystem::remove(path);
    std::filesystem::remove(path + ".offset");
    std::filesystem::remove_all(path + ".d");
}

TEST(KafkaBrokerTest, AclBindingsSurviveASnapshotRoundTrip) {
    const std::string path = temporaryStatePath() + ".acls";
    std::remove(path.c_str());
    {
        MQTT::Auth auth;
        Broker writer(&auth, 1, path);
        MQTT::Auth::AclBinding binding;
        binding.resourceType = MQTT::Auth::RESOURCE_TOPIC;
        binding.resourceName = "orders.";
        binding.patternType = MQTT::Auth::PATTERN_PREFIXED;
        binding.principal = "User:alice";
        binding.host = "*";
        binding.operation = MQTT::Auth::ACL_READ;
        binding.permissionType = MQTT::Auth::PERMISSION_DENY;
        ASSERT_TRUE(writer.createAcls({binding}));
        ASSERT_TRUE(writer.flush());
    }
    {
        MQTT::Auth auth;
        Broker reader(&auth, 1, path);
        ASSERT_TRUE(reader.load());
        const auto bindings = auth.aclBindings();
        ASSERT_EQ(bindings.size(), 1U);
        EXPECT_EQ(bindings[0].resourceType, MQTT::Auth::RESOURCE_TOPIC);
        EXPECT_EQ(bindings[0].resourceName, "orders.");
        EXPECT_EQ(bindings[0].patternType, MQTT::Auth::PATTERN_PREFIXED);
        EXPECT_EQ(bindings[0].principal, "User:alice");
        EXPECT_EQ(bindings[0].operation, MQTT::Auth::ACL_READ);
        EXPECT_EQ(bindings[0].permissionType, MQTT::Auth::PERMISSION_DENY);
        EXPECT_TRUE(auth.isKafkaTopicForbidden("alice", "orders.eu", MQTT::Auth::KafkaTopicOperation::READ));
    }
    std::remove(path.c_str());
}

TEST(KafkaBrokerTest, MetadataReportsUnauthorizedTopicsAsSuch)
{
    MQTT::Auth auth;
    Broker broker(&auth, 1);
    broker.createTopic("visible", 1, 1, {}, {});
    broker.createTopic("config-only", 1, 1, {}, {});
    broker.createTopic("hidden", 1, 1, {}, {});

    MQTT::Auth::AclBinding read;
    read.resourceType = MQTT::Auth::RESOURCE_TOPIC;
    read.resourceName = "visible";
    read.principal = "User:*";
    read.operation = MQTT::Auth::ACL_READ;
    MQTT::Auth::AclBinding config = read;
    config.resourceName = "config-only";
    config.operation = MQTT::Auth::ACL_DESCRIBE_CONFIGS;
    MQTT::Auth::AclBinding deny = read;
    deny.resourceName = "hidden";
    deny.permissionType = MQTT::Auth::PERMISSION_DENY;
    deny.operation = MQTT::Auth::ACL_DESCRIBE;
    ASSERT_TRUE(auth.createAcls({read, config, deny}));
    EXPECT_FALSE(auth.isKafkaTopicForbidden("alice", "visible",
                                            MQTT::Auth::KafkaTopicOperation::DESCRIBE));
    EXPECT_EQ(auth.kafkaAuthorizedOperations("alice", MQTT::Auth::RESOURCE_TOPIC, "visible"),
              (1 << MQTT::Auth::ACL_READ) | (1 << MQTT::Auth::ACL_DESCRIBE));

    const auto named = broker.topics({"visible", "config-only", "hidden"}, false, "alice", false);
    ASSERT_EQ(named.size(), 3U);
    // READ implies DESCRIBE, so the readable topic stays visible.
    EXPECT_EQ(named[0].error, Error::NONE);
    // A binding on the topic that grants nothing DESCRIBE accepts (READ, WRITE,
    // DELETE, ALTER or DESCRIBE itself) hides it...
    EXPECT_EQ(named[1].error, Error::TOPIC_AUTHORIZATION_FAILED);
    // ...and so does an explicit DENY, but a *named* topic is reported as
    // unauthorized rather than as missing (KafkaApis only hides existence in
    // the "all topics" listing).
    EXPECT_EQ(named[2].error, Error::TOPIC_AUTHORIZATION_FAILED);

    // With no name requested, unauthorized topics are simply omitted.
    const auto all = broker.topics({}, false, "alice", true);
    ASSERT_EQ(all.size(), 1U);
    EXPECT_EQ(all[0].name, "visible");
}

TEST(KafkaBrokerTest, TopicIDLookupRoundsTripThroughTheName)
{
    Broker broker;
    broker.createTopic("orders", 1, 1, {}, {});
    const std::vector<uint8_t> id = topicIDFor("orders");
    ASSERT_EQ(id.size(), 16U);
    // The id is deterministic, so it survives a restart.
    EXPECT_EQ(topicIDFor("orders"), id);
    EXPECT_NE(topicIDFor("payments"), id);
    EXPECT_EQ(broker.topicNameForID(id), std::optional<std::string>("orders"));
    EXPECT_EQ(broker.topicNameForID(std::vector<uint8_t>(16, 7)), std::nullopt);
}

} // namespace Kafka
