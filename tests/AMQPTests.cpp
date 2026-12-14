#include "AMQPBroker.h"
#include "AMQPConnection.h"
#include "AMQPStore.h"
#include "AMQPWire.h"
#include <gtest/gtest.h>
#include <cstdio>
#include <future>
#include <memory>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

using namespace AMQP;

TEST(AMQPWireTests, MethodFrameRoundTrip) {
    const std::vector<uint8_t> arguments = {0, 1, 2, 3};
    const auto encoded = encodeMethod(CLASS_CHANNEL, 10, arguments, 7, 4096);

    ASSERT_EQ(encoded.size(), 16u);
    EXPECT_EQ(encoded[0], FRAME_METHOD);
    EXPECT_EQ(encoded[1], 0);
    EXPECT_EQ(encoded[2], 7);
    EXPECT_EQ(encoded[3], 0);
    EXPECT_EQ(encoded[4], 0);
    EXPECT_EQ(encoded[5], 0);
    EXPECT_EQ(encoded[6], 8);
    EXPECT_EQ(encoded[7], 0);
    EXPECT_EQ(encoded[8], 20);
    EXPECT_EQ(encoded[9], 0);
    EXPECT_EQ(encoded[10], 10);
    EXPECT_EQ(encoded[11], 0);
    EXPECT_EQ(encoded[15], FRAME_END);

    Frame frame;
    frame.type = FRAME_METHOD;
    frame.channel = 7;
    frame.payload.assign(encoded.begin() + 7, encoded.end() - 1);
    const Method decoded = decodeMethod(frame);
    EXPECT_EQ(decoded.classID, CLASS_CHANNEL);
    EXPECT_EQ(decoded.methodID, 10u);
    EXPECT_EQ(decoded.arguments, arguments);
}

TEST(AMQPWireTests, ContentHeaderUsesZeroMethodWeight) {
    const std::vector<uint8_t> properties = {0, 0};
    const auto encoded = encodeContentHeader(3, CLASS_BASIC, 71, 0x0102030405060708ULL,
                                             properties, 4096);

    ASSERT_EQ(encoded.size(), 22u);
    EXPECT_EQ(encoded[0], FRAME_HEADER);
    EXPECT_EQ(encoded[1], 0);
    EXPECT_EQ(encoded[2], 3);
    EXPECT_EQ(encoded[7], 0);
    EXPECT_EQ(encoded[8], CLASS_BASIC);
    EXPECT_EQ(encoded[9], 0);
    EXPECT_EQ(encoded[10], 0);
    EXPECT_EQ(encoded[19], properties[0]);
    EXPECT_EQ(encoded[20], properties[1]);
    EXPECT_EQ(encoded[21], FRAME_END);
}

TEST(AMQPWireTests, FieldTableRoundTrip) {
    auto nested = std::make_shared<FieldTable>();
    nested->emplace("enabled", true);
    nested->emplace("name", std::string("value"));
    auto table = std::make_shared<FieldTable>();
    table->emplace("nested", nested);
    table->emplace("count", uint32_t{42});
    table->emplace("ratio", 1.5);
    table->emplace("payload", std::vector<uint8_t>{0, 1, 255});
    table->emplace("long", std::string(300, 'z'));

    Writer writer;
    writer.table(table);
    Reader reader(writer.data());
    const auto decoded = reader.table();
    EXPECT_TRUE(reader.done());
    ASSERT_EQ(decoded->size(), table->size());
    ASSERT_EQ(decoded->at("count").index(), 7u);
    ASSERT_EQ(decoded->at("ratio").index(), 11u);
    ASSERT_EQ(decoded->at("payload").index(), 14u);
    EXPECT_EQ(std::get<uint32_t>(decoded->at("count")), 42u);
    EXPECT_DOUBLE_EQ(std::get<double>(decoded->at("ratio")), 1.5);
    EXPECT_EQ(std::get<std::vector<uint8_t>>(decoded->at("payload")),
              (std::vector<uint8_t>{0, 1, 255}));
    EXPECT_EQ(std::get<std::string>(decoded->at("long")), std::string(300, 'z'));
    const auto decodedNestedValue = decoded->at("nested");
    ASSERT_EQ(decodedNestedValue.index(), 16u);
    ASSERT_TRUE(std::holds_alternative<std::shared_ptr<FieldTable>>(decodedNestedValue));
    const auto decodedNested = std::get<std::shared_ptr<FieldTable>>(decodedNestedValue);
    ASSERT_TRUE(std::holds_alternative<bool>(decodedNested->at("enabled")));
    ASSERT_TRUE(std::holds_alternative<std::string>(decodedNested->at("name")));
    EXPECT_TRUE(std::get<bool>(decodedNested->at("enabled")));
    EXPECT_EQ(std::get<std::string>(decodedNested->at("name")), "value");
}

TEST(AMQPWireTests, FrameMaxIncludesHeaderAndTerminator) {
    EXPECT_EQ(encodeFrame(FRAME_BODY, 1, std::vector<uint8_t>(4088), 4096).size(), 4096u);
    EXPECT_THROW(encodeFrame(FRAME_BODY, 1, std::vector<uint8_t>(4089), 4096), WireError);
    EXPECT_THROW(encodeFrame(FRAME_BODY, 1, {}, 7), WireError);
}

TEST(AMQPWireTests, RejectsTruncatedAndTrailingInput) {
    const std::vector<uint8_t> oneByte = {0};
    EXPECT_THROW((Reader(oneByte).u16()), WireError);
    const std::vector<uint8_t> value = {1};
    Reader reader(value);
    EXPECT_EQ(reader.u8(), 1u);
    EXPECT_TRUE(reader.done());
    EXPECT_NO_THROW(reader.requireEnd());
    const std::vector<uint8_t> trailing = {1, 2};
    Reader trailingReader(trailing);
    (void)trailingReader.u8();
    EXPECT_THROW(trailingReader.requireEnd(), WireError);
    EXPECT_THROW((Writer{}.shortString(std::string(256, 'x'))), WireError);
}

TEST(AMQPBrokerTests, TopicWildcardsMatchWholeWords) {
    EXPECT_TRUE(Broker::topicMatches("orders._new", "orders._new"));
    EXPECT_TRUE(Broker::topicMatches("orders.eu-#", "orders.eu-#"));
    EXPECT_TRUE(Broker::topicMatches("a.#.b", "a.x.y.b"));
    EXPECT_FALSE(Broker::topicMatches("a.#.b", "a.x.y.c"));
    EXPECT_TRUE(Broker::topicMatches("orders.*", "orders.created"));
    EXPECT_FALSE(Broker::topicMatches("orders.*", "orders.created.detail"));
    EXPECT_FALSE(Broker::topicMatches("orders.*", "payments.created"));
    EXPECT_TRUE(Broker::topicMatches("orders.#", "orders"));
    EXPECT_TRUE(Broker::topicMatches("orders.#", "orders.created.detail"));
    EXPECT_TRUE(Broker::topicMatches("#", "anything.at.all"));
    EXPECT_FALSE(Broker::topicMatches("orders.#", "payments.created"));
}

TEST(AMQPBrokerTests, DirectAndFanoutRouting) {
    Broker broker;
    broker.declareExchange("direct.test", "direct", false, false, false, false, 1);
    broker.declareExchange("fanout.test", "fanout", false, false, false, false, 1);
    ASSERT_EQ(broker.declareQueue("queue.a", false, false, false, false, 1), "queue.a");
    ASSERT_EQ(broker.declareQueue("queue.b", false, false, false, false, 1), "queue.b");
    broker.bindQueue("queue.a", "direct.test", "key", 1);
    broker.bindQueue("queue.a", "fanout.test", "", 1);
    broker.bindQueue("queue.b", "fanout.test", "", 1);

    Message message;
    message.exchange = "direct.test";
    message.routingKey = "key";
    message.body = {'x'};
    EXPECT_TRUE(broker.publish(message, "", false, false, 1).routed);
    EXPECT_EQ(broker.queueMessageCount("queue.a"), 1u);
    EXPECT_EQ(broker.queueMessageCount("queue.b"), 0u);

    message.exchange = "fanout.test";
    broker.publish(message, "", false, false, 1);
    EXPECT_EQ(broker.queueMessageCount("queue.a"), 2u);
    EXPECT_EQ(broker.queueMessageCount("queue.b"), 1u);
}

TEST(AMQPBrokerTests, ImmediateWithoutConsumersDoesNotQueue) {
    Broker broker;
    broker.declareQueue("queue.immediate", false, false, false, false, 1);
    Message message;
    message.routingKey = "queue.immediate";
    message.body = {'x'};
    const PublishResult result = broker.publish(message, "", false, true, 1);
    EXPECT_TRUE(result.routed);
    EXPECT_EQ(result.immediateDeliveries, 0u);
    EXPECT_EQ(broker.queueMessageCount("queue.immediate"), 0u);
}

TEST(AMQPBrokerTests, QueueRedeclarationAndLifecycle) {
    Broker broker;
    broker.declareQueue("queue.lifecycle", false, true, false, false, 1);
    EXPECT_THROW(broker.declareQueue("queue.lifecycle", false, false, false, false, 1),
                 BrokerError);
    EXPECT_THROW(broker.declareQueue("queue.missing", true, false, false, false, 1),
                 BrokerError);

    Message message;
    message.routingKey = "queue.lifecycle";
    message.body = {'a'};
    message.body.push_back('b');
    broker.publish(message, "", false, false, 1);
    broker.publish(message, "", false, false, 1);
    EXPECT_EQ(broker.purgeQueue("queue.lifecycle", 1), 2u);
    EXPECT_EQ(broker.deleteQueue("queue.lifecycle", false, false, 1), 0u);
    EXPECT_THROW(broker.queueMessageCount("queue.lifecycle"), BrokerError);
}

TEST(AMQPBrokerTests, QueueRedeclarationChecksAutoDeleteAndArguments) {
    Broker broker;
    Writer firstArguments;
    auto table = std::make_shared<FieldTable>();
    table->emplace("x-max-length", uint32_t{10});
    firstArguments.table(table);
    const auto arguments = firstArguments.data();
    broker.declareQueue("queue.equivalent", false, true, false, true, 1, arguments);
    EXPECT_NO_THROW(broker.declareQueue("queue.equivalent", false, true, false, true, 1,
                                        arguments));
    EXPECT_THROW(broker.declareQueue("queue.equivalent", false, true, false, false, 1,
                                     arguments), BrokerError);
    EXPECT_THROW(broker.declareQueue("queue.equivalent", false, true, false, true, 1),
                 BrokerError);
}

TEST(AMQPBrokerTests, PassiveDeclarationHonorsExclusiveOwnership) {
    Broker broker;
    broker.declareQueue("queue.exclusive", false, false, true, false, 1);
    EXPECT_EQ(broker.declareQueue("queue.exclusive", true, false, false, false, 1),
              "queue.exclusive");
    EXPECT_THROW(broker.declareQueue("queue.exclusive", true, false, false, false, 2),
                 BrokerError);
}

TEST(AMQPBrokerTests, UnbindHonorsExclusiveQueueOwnership) {
    Broker broker;
    broker.declareExchange("unbind.exchange", "direct", false, false, false, false, 1);
    broker.declareQueue("unbind.queue", false, false, true, false, 1);
    broker.bindQueue("unbind.queue", "unbind.exchange", "key", 1);

    EXPECT_THROW(broker.unbindQueue("unbind.queue", "unbind.exchange", "key", 2),
                 BrokerError);
    Message message;
    message.exchange = "unbind.exchange";
    message.routingKey = "key";
    message.body = {'x'};
    EXPECT_TRUE(broker.publish(message, "", false, false, 1).routed);
    EXPECT_EQ(broker.queueMessageCount("unbind.queue"), 1u);

    EXPECT_NO_THROW(broker.unbindQueue("unbind.queue", "unbind.exchange", "key", 1));
    EXPECT_FALSE(broker.publish(message, "", false, false, 1).routed);
    EXPECT_EQ(broker.queueMessageCount("unbind.queue"), 1u);
}

TEST(AMQPBrokerTests, AutoDeleteExchangeIsRemovedAfterLastBinding) {
    Broker broker;
    broker.declareExchange("auto.exchange", "direct", false, false, true, false, 1);
    broker.declareQueue("queue.auto", false, false, false, false, 1);
    broker.bindQueue("queue.auto", "auto.exchange", "key", 1);
    EXPECT_NO_THROW(broker.declareExchange("auto.exchange", "direct", true, false, true,
                                           false, 1));
    broker.unbindQueue("queue.auto", "auto.exchange", "key", 1);
    EXPECT_THROW(broker.declareExchange("auto.exchange", "direct", true, false, true,
                                        false, 1), BrokerError);
}

TEST(AMQPBrokerTests, BuiltInExchangeAcceptsEncodedEmptyArguments) {
    Broker broker;
    Writer arguments;
    arguments.table(std::make_shared<FieldTable>());
    EXPECT_NO_THROW(broker.declareExchange("amq.direct", "direct", false, true, false,
                                           false, 1, arguments.data()));
    auto table = std::make_shared<FieldTable>();
    table->emplace("alternate-exchange", std::string("other"));
    Writer nonEmpty;
    nonEmpty.table(table);
    EXPECT_THROW(broker.declareExchange("amq.direct", "direct", false, true, false,
                                        false, 1, nonEmpty.data()), BrokerError);
}

TEST(AMQPBrokerTests, HeadersExchangeMatchesAllAnyAndFieldTypes) {
    Broker broker;
    broker.declareExchange("headers.test", "headers", false, false, false, false, 1);
    for (const std::string& name : {"queue.all", "queue.any", "queue.typed"}) {
        broker.declareQueue(name, false, false, false, false, 1);
    }
    auto bind = [&](const std::string& queue, const std::string& match,
                    const FieldValue& second, bool includeFormat = true) {
        auto table = std::make_shared<FieldTable>();
        table->emplace("x-match", match);
        if (includeFormat) table->emplace("format", std::string("text"));
        table->emplace("color", second);
        Writer writer;
        writer.table(table);
        broker.bindQueue(queue, "headers.test", "", 1, writer.data());
    };
    bind("queue.all", "all", std::string("blue"));
    bind("queue.any", "any", std::string("red"), false);
    bind("queue.typed", "all", uint32_t{1});

    Message message;
    message.exchange = "headers.test";
    message.headers = std::make_shared<FieldTable>();
    message.body = {'x'};
    message.headers->emplace("format", std::string("text"));
    message.headers->emplace("color", std::string("blue"));
    EXPECT_TRUE(broker.publish(message, "", false, false, 1).routed);
    EXPECT_EQ(broker.queueMessageCount("queue.all"), 1u);
    EXPECT_EQ(broker.queueMessageCount("queue.any"), 0u);

    message.headers->at("color") = std::string("red");
    broker.publish(message, "", false, false, 1);
    EXPECT_EQ(broker.queueMessageCount("queue.all"), 1u);
    EXPECT_EQ(broker.queueMessageCount("queue.any"), 1u);

    message.headers->at("color") = uint32_t{1};
    broker.publish(message, "", false, false, 1);
    EXPECT_EQ(broker.queueMessageCount("queue.typed"), 1u);
    message.headers->at("color") = std::string("1");
    broker.publish(message, "", false, false, 1);
    EXPECT_EQ(broker.queueMessageCount("queue.typed"), 1u);
}

TEST(AMQPBrokerTests, HeadersBindingRequiresValidMatchArgument) {
    Broker broker;
    broker.declareExchange("headers.invalid", "headers", false, false, false, false, 1);
    broker.declareQueue("queue.headers", false, false, false, false, 1);
    Writer missing;
    missing.table(std::make_shared<FieldTable>());
    EXPECT_THROW(broker.bindQueue("queue.headers", "headers.invalid", "", 1, missing.data()),
                 BrokerError);
    auto table = std::make_shared<FieldTable>();
    table->emplace("x-match", std::string("some"));
    Writer invalid;
    invalid.table(table);
    EXPECT_THROW(broker.bindQueue("queue.headers", "headers.invalid", "", 1, invalid.data()),
                 BrokerError);
}

TEST(AMQPStoreTests, DurableTopologyBindingsAndMessagesSurviveRestart) {
    const std::string path = "/tmp/flowmq_amqp_store_" + std::to_string(::getpid());
    std::remove(path.c_str());
    std::remove((path + ".tmp").c_str());
    {
        Store store(path, std::chrono::milliseconds(1000));
        Broker broker(nullptr, 4096, 1024 * 1024, &store);
        broker.declareExchange("durable.exchange", "direct", false, true, false, false, 1);
        broker.declareQueue("durable.queue", false, true, false, false, 1);
        broker.declareQueue("volatile.queue", false, false, false, false, 1);
        broker.bindQueue("durable.queue", "durable.exchange", "jobs", 1);
        Message message;
        message.exchange = "durable.exchange";
        message.routingKey = "jobs";
        message.properties = {0x90, 0x00, 4, 't', 'e', 'x', 't'};
        message.body = {'p', 'e', 'r', 's', 'i', 's', 't'};
        ASSERT_TRUE(broker.publish(message, "", false, false, 1, true).routed);
        ASSERT_TRUE(broker.flush());

        PersistedState loaded;
        std::string error;
        ASSERT_TRUE(store.load(loaded, &error)) << error;
        Broker restored(nullptr, 4096, 1024 * 1024, &store);
        restored.restoreState(loaded);
        EXPECT_EQ(restored.queueMessageCount("durable.queue"), 1u);
        EXPECT_THROW(restored.queueMessageCount("volatile.queue"), BrokerError);
        EXPECT_NO_THROW(restored.declareExchange("durable.exchange", "direct", false, true,
                                                 false, false, 1));
        auto delivery = restored.get("durable.queue", 1);
        ASSERT_TRUE(delivery);
        EXPECT_EQ(delivery->body, message.body);
        EXPECT_EQ(delivery->properties, message.properties);
        restored.publish(message, "", false, false, 1);
        EXPECT_EQ(restored.queueMessageCount("durable.queue"), 1u);
    }
    std::remove(path.c_str());
    std::remove((path + ".tmp").c_str());
}

//! Regression test for the writeSnapshot lock-order rework: a snapshot whose
//! evaluation starts before another writer's must never roll the persisted
//! file back to older state once it finally reaches writeMutex. Before the
//! rework this was an ABBA deadlock (background writer: writeMutex -> broker
//! mutex; flush: broker mutex -> writeMutex); the ticket check now also keeps
//! the file monotonic when the slow evaluation loses the race.
TEST(AMQPStoreTests, StaleSnapshotDoesNotOverwriteNewerState) {
    const std::string path = "/tmp/flowmq_amqp_store_gen_" + std::to_string(::getpid());
    std::remove(path.c_str());
    std::remove((path + ".tmp").c_str());
    {
        Store store(path, std::chrono::milliseconds(60000));

        PersistedState stale;
        stale.exchanges.push_back({"stale.exchange", "direct", true, false, false, {}});

        PersistedState fresh;
        fresh.exchanges.push_back({"fresh.exchange", "direct", true, false, false, {}});

        // stale takes its ticket first, then stalls mid-evaluation; fresh
        // completes a whole write in the meantime and must win the file.
        std::promise<void> evaluationStarted;
        std::promise<void> releaseEvaluation;
        auto staleWrite = std::async(std::launch::async, [&]() {
            return store.flushNow([&]() -> PersistedState {
                evaluationStarted.set_value();
                releaseEvaluation.get_future().wait();
                return stale;
            });
        });
        // EXPECT (not ASSERT) throughout so every failure path still releases
        // the gate below and the async writer can never hang the suite.
        EXPECT_EQ(evaluationStarted.get_future().wait_for(std::chrono::seconds(5)),
                  std::future_status::ready)
            << "stale snapshot never started evaluating";
        EXPECT_TRUE(store.flushNow([&]() { return fresh; }));
        releaseEvaluation.set_value();
        EXPECT_EQ(staleWrite.wait_for(std::chrono::seconds(5)), std::future_status::ready)
            << "stale snapshot write did not complete (deadlock?)";
        EXPECT_TRUE(staleWrite.get());

        PersistedState loaded;
        std::string error;
        ASSERT_TRUE(store.load(loaded, &error)) << error;
        ASSERT_EQ(loaded.exchanges.size(), 1U);
        EXPECT_EQ(loaded.exchanges[0].name, "fresh.exchange");
    }
    std::remove(path.c_str());
    std::remove((path + ".tmp").c_str());
}

TEST(AMQPStoreTests, ConfirmedImmediateWithoutConsumersDoesNotReappear) {
    const std::string path = "/tmp/flowmq_amqp_immediate_" + std::to_string(::getpid());
    std::remove(path.c_str());
    std::remove((path + ".tmp").c_str());
    {
        Store store(path, std::chrono::milliseconds(1000));
        Broker broker(nullptr, 4096, 1024 * 1024, &store);
        broker.declareQueue("durable.immediate", false, true, false, false, 1);
        Message message;
        message.routingKey = "durable.immediate";
        message.body = {'x'};
        const PublishResult result = broker.publish(message, "", false, true, 1, true);
        EXPECT_TRUE(result.routed);
        EXPECT_EQ(result.immediateDeliveries, 0u);
        ASSERT_TRUE(broker.flush());

        PersistedState loaded;
        std::string error;
        ASSERT_TRUE(store.load(loaded, &error)) << error;
        Broker restored(nullptr, 4096, 1024 * 1024, &store);
        restored.restoreState(loaded);
        EXPECT_EQ(restored.queueMessageCount("durable.immediate"), 0u);
    }
    std::remove(path.c_str());
    std::remove((path + ".tmp").c_str());
}

TEST(AMQPBrokerTests, TransactionPublishFailureRollsBackQueueAndSnapshot) {
    const std::string path = "/tmp/flowmq_amqp_tx_failure_" + std::to_string(::getpid());
    std::remove(path.c_str());
    std::remove((path + ".tmp").c_str());
    {
        Store store(path, std::chrono::milliseconds(1000));
        Broker broker(nullptr, 4096, 1024 * 1024, &store);
        broker.declareQueue("durable.tx", false, true, false, false, 1);
        ASSERT_TRUE(broker.flush());
        Message message;
        message.routingKey = "durable.tx";
        message.body = {'x'};
        const std::vector<TransactionPublish> publishes{TransactionPublish{message, false, false}};
        std::vector<PublishResult> results;

        broker.failNextFlushForTest();
        EXPECT_FALSE(broker.commitTransaction(publishes, nullptr, "", results));
        EXPECT_EQ(broker.queueMessageCount("durable.tx"), 0u);
        PersistedState loaded;
        std::string error;
        ASSERT_TRUE(store.load(loaded, &error)) << error;
        Broker restored(nullptr, 4096, 1024 * 1024, &store);
        restored.restoreState(loaded);
        EXPECT_EQ(restored.queueMessageCount("durable.tx"), 0u);

        ASSERT_TRUE(broker.commitTransaction(publishes, nullptr, "", results));
        ASSERT_EQ(results.size(), 1u);
        EXPECT_TRUE(results[0].routed);
        EXPECT_EQ(broker.queueMessageCount("durable.tx"), 1u);
        ASSERT_TRUE(store.load(loaded, &error)) << error;
        restored.restoreState(loaded);
        EXPECT_EQ(restored.queueMessageCount("durable.tx"), 1u);
    }
    std::remove(path.c_str());
    std::remove((path + ".tmp").c_str());
}

TEST(AMQPBrokerTests, TransactionAcknowledgementFailureKeepsDeliveryAndSnapshot) {
    const std::string path = "/tmp/flowmq_amqp_tx_ack_" + std::to_string(::getpid());
    std::remove(path.c_str());
    std::remove((path + ".tmp").c_str());
    int sockets[2];
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
    {
        Store store(path, std::chrono::milliseconds(1000));
        Broker broker(nullptr, 4096, 1024 * 1024, &store);
        auto connection = std::make_shared<Connection>(sockets[0], &broker, nullptr, 1000,
                                                       1024 * 1024);
        const uint64_t connectionID = broker.registerConnection(connection);
        connection->openChannelForTest(1, "consumer", "durable.ack");
        broker.declareQueue("durable.ack", false, true, false, false, connectionID);
        broker.consume(connection, 1, "durable.ack", "consumer", false, false, false,
                       connectionID);
        broker.declareQueue("durable.peer", false, true, false, false, connectionID);
        connection->openChannelForTest(2, "peer", "durable.peer");
        broker.consume(connection, 2, "durable.peer", "peer", false, false, false, connectionID);
        broker.bindQueue("durable.ack", "amq.fanout", "", connectionID);
        broker.bindQueue("durable.peer", "amq.fanout", "", connectionID);
        Message message;
        message.exchange = "amq.fanout";
        message.body = {'x'};
        ASSERT_TRUE(broker.publish(message, "", false, false, connectionID).routed);
        const auto unacked = connection->snapshotUnacked();
        ASSERT_EQ(unacked.size(), 2u);
        ASSERT_EQ(unacked.front().queue, "durable.ack");
        ASSERT_EQ(unacked.front().deliveryTag, unacked.back().deliveryTag);
        ASSERT_TRUE(broker.flush());
        TransactionAcknowledgements settled{*connection, 1, {}};
        settled.byTag.emplace(unacked.front().deliveryTag,
                              TransactionAcknowledgement{unacked.front(), false});
        std::vector<PublishResult> results;

        broker.failNextFlushForTest();
        EXPECT_FALSE(broker.commitTransaction({}, &settled, "", results));
        EXPECT_EQ(connection->snapshotUnacked().size(), 2u);
        PersistedState loaded;
        std::string error;
        ASSERT_TRUE(store.load(loaded, &error)) << error;
        Broker restored(nullptr, 4096, 1024 * 1024, &store);
        restored.restoreState(loaded);
        EXPECT_EQ(restored.queueMessageCount("durable.ack"), 1u);
        EXPECT_EQ(restored.queueMessageCount("durable.peer"), 1u);

        ASSERT_TRUE(broker.commitTransaction({}, &settled, "", results));
        const auto remaining = connection->snapshotUnacked();
        ASSERT_EQ(remaining.size(), 1u);
        EXPECT_EQ(remaining.front().queue, "durable.peer");
        ASSERT_TRUE(store.load(loaded, &error)) << error;
        restored.restoreState(loaded);
        EXPECT_EQ(restored.queueMessageCount("durable.ack"), 0u);
        ASSERT_EQ(restored.queueMessageCount("durable.peer"), 1u);
        const auto recovered = restored.get("durable.peer", connectionID, true);
        ASSERT_NE(recovered, nullptr);
        EXPECT_TRUE(recovered->redelivered);
        EXPECT_EQ(recovered->body, message.body);
    }
    ::close(sockets[1]);
    std::remove(path.c_str());
    std::remove((path + ".tmp").c_str());
}

TEST(AMQPStoreTests, RejectsMalformedState) {
    const std::string path = "/tmp/flowmq_amqp_bad_store_" + std::to_string(::getpid());
    Store store(path, std::chrono::milliseconds(1000));
    for (const std::string& contents : {
             std::string("FLOWMQ-AMQP-STATE-1\nqueue zz 1 0 -\nend\n"),
             std::string("FLOWMQ-AMQP-STATE-1\nend\nqueue zz 1 0 -\n")}) {
        std::FILE* file = std::fopen(path.c_str(), "wb");
        ASSERT_NE(file, nullptr);
        std::fputs(contents.c_str(), file);
        std::fclose(file);
        PersistedState state;
        std::string error;
        EXPECT_FALSE(store.load(state, &error));
    }
    std::remove(path.c_str());
}
