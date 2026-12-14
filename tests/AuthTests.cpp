#include <gtest/gtest.h>
#include "../src/Auth.h"
#include "../src/Scram.h"
#include "../src/Broker.h"
#include "../src/Session.h"
#include "../src/Message.h"
#include "TestClient.h"
#include <cstdio>
#include <fstream>
#include <string>

namespace MQTT {

namespace {
//! Write `content` to a temporary file and return its path
std::string writeTemp(const std::string &name, const std::string &content) {
    std::string path = "/tmp/flowmq_auth_" + std::to_string(::getpid()) + "_" + name;
    std::ofstream out(path, std::ios::binary);
    out << content;
    out.close();
    return path;
}

SubscriptionOptions optionsFor(QoS qos = QoS::QOS_0) {
    return SubscriptionOptions{qos, false, false,
                               RetainHandling::DO_NOT_SEND_RETAINED_MESSAGES};
}
} // namespace

TEST(AuthTest, Sha256MatchesKnownVectors)
{
    // Standard test vectors
    EXPECT_EQ(Auth::hashPassword("", ""),
              std::string("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"));
    EXPECT_EQ(Auth::hashPassword("", "abc"),
              std::string("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"));
    EXPECT_EQ(Auth::hashPassword("salt", "password"),
              Auth::hashPassword("salt", "password"));
    EXPECT_NE(Auth::hashPassword("salt1", "password"),
              Auth::hashPassword("salt2", "password"));
}

TEST(AuthTest, AuthDisabledAllowsEveryone)
{
    Auth auth;
    EXPECT_FALSE(auth.authRequired());
    EXPECT_TRUE(auth.authenticate("anyone", ""));
    EXPECT_TRUE(auth.authenticate("", ""));
    EXPECT_FALSE(auth.aclEnabled());
    EXPECT_FALSE(auth.isForbidden("", "a/b", true));
    EXPECT_FALSE(auth.isForbidden("", "a/b", false));
}

TEST(AuthTest, PlaintextUsers)
{
    auto path = writeTemp("users_plain", "alice:secret\n# a comment\nbob:pw2\n");
    Auth auth;
    std::string error;
    ASSERT_TRUE(auth.loadUsers(path, &error)) << error;
    ::remove(path.c_str());

    EXPECT_TRUE(auth.authRequired());
    EXPECT_TRUE(auth.authenticate("alice", "secret"));
    EXPECT_TRUE(auth.authenticate("bob", "pw2"));
    EXPECT_FALSE(auth.authenticate("alice", "wrong"));
    EXPECT_FALSE(auth.authenticate("alice", ""));
    EXPECT_FALSE(auth.authenticate("mallory", "secret"));
    // No ACL file: authenticated users may do anything
    EXPECT_FALSE(auth.isForbidden("alice", "a/b", true));
}

TEST(AuthTest, HashedUsers)
{
    std::string salt = "deadbeef";
    std::string hash = Auth::hashPassword(salt, "s3cret");
    auto path = writeTemp("users_hash", "carol:$sha256$" + salt + ":" + hash + "\n");
    Auth auth;
    std::string error;
    ASSERT_TRUE(auth.loadUsers(path, &error)) << error;
    ::remove(path.c_str());

    EXPECT_TRUE(auth.authenticate("carol", "s3cret"));
    EXPECT_FALSE(auth.authenticate("carol", "s3cret2"));
}

TEST(AuthTest, MalformedUserFileIsRejected)
{
    auto path = writeTemp("users_bad", "no-colon-here\n");
    Auth auth;
    std::string error;
    EXPECT_FALSE(auth.loadUsers(path, &error));
    EXPECT_FALSE(error.empty());
    ::remove(path.c_str());
}

TEST(AuthTest, Pbkdf2UsersAuthenticate)
{
    const std::string salt = "a1b2c3d4e5f60718";
    const uint32_t iterations = 100000;
    const std::string hash = Auth::pbkdf2Password(salt, "s3cret", iterations);
    auto path = writeTemp("users_pbkdf2", "dave:$pbkdf2-sha256$" +
                                            std::to_string(iterations) + "$" + salt + "$" +
                                            hash + "\n");
    Auth auth;
    std::string error;
    ASSERT_TRUE(auth.loadUsers(path, &error)) << error;
    ::remove(path.c_str());

    EXPECT_TRUE(auth.authenticate("dave", "s3cret"));
    EXPECT_FALSE(auth.authenticate("dave", "s3cret2"));
    EXPECT_FALSE(auth.authenticate("dave", ""));
}

TEST(AuthTest, Pbkdf2DiffersFromSingleSha256)
{
    // The whole point of the new scheme: the same salt/password must not produce
    // the legacy digest, so a file migrated to PBKDF2 is not crackable with the
    // cheaper single-hash attack.
    const std::string salt = "0011223344556677";
    EXPECT_NE(Auth::pbkdf2Password(salt, "pw", 1000), Auth::hashPassword(salt, "pw"));
    // Salt and iteration count both matter.
    EXPECT_NE(Auth::pbkdf2Password(salt, "pw", 1000), Auth::pbkdf2Password(salt, "pw", 2000));
    EXPECT_NE(Auth::pbkdf2Password(salt, "pw", 1000),
              Auth::pbkdf2Password("ffeeddccbbaa9988", "pw", 1000));
}

TEST(AuthTest, Pbkdf2EntryRejectsBadIterationCount)
{
    for (const std::string &bad : {std::string("0"), std::string("abc"), std::string("12x"),
                                   std::string(" 1000"), std::string("+1000"),
                                   std::string("-1")}) {
        const std::string validDigest = Auth::pbkdf2Password("aabb", "password", 1000);
        auto path = writeTemp("users_pbkdf2_bad", "eve:$pbkdf2-sha256$" + bad +
                                                      "$aabb$" + validDigest + "\n");
        Auth auth;
        std::string error;
        EXPECT_FALSE(auth.loadUsers(path, &error)) << "iterations=" << bad;
        EXPECT_NE(error.find("invalid PBKDF2 iteration count"), std::string::npos)
            << "iterations=" << bad << ": " << error;
        ::remove(path.c_str());
    }
}

TEST(AuthTest, MalformedHashHexIsAConfigError)
{
    // A truncated/odd-length or non-hex digest must fail the load rather than
    // silently decoding to a prefix (which would make the stored credential
    // shorter than it looks).
    for (const std::string &bad : {std::string("abc"), std::string("zz"), std::string("00zz"),
                                   std::string("00"), std::string(std::string(64, '0') + "00")}) {
        auto path = writeTemp("users_badhex", "frank:$sha256$deadbeef:" + bad + "\n");
        Auth auth;
        std::string error;
        EXPECT_FALSE(auth.loadUsers(path, &error)) << "hash=" << bad;
        EXPECT_FALSE(error.empty());
        ::remove(path.c_str());
    }
}

TEST(AuthTest, LegacySha256EntryStillWorks)
{
    // Backward compatibility: an existing $sha256$ file must keep authenticating
    // exactly as before the PBKDF2 scheme was added.
    const std::string salt = "cafebabe";
    auto path = writeTemp("users_legacy",
                          "gina:$sha256$" + salt + ":" + Auth::hashPassword(salt, "old") + "\n");
    Auth auth;
    std::string error;
    ASSERT_TRUE(auth.loadUsers(path, &error)) << error;
    ::remove(path.c_str());
    EXPECT_TRUE(auth.authenticate("gina", "old"));
    EXPECT_FALSE(auth.authenticate("gina", "wrong"));
}

TEST(AuthTest, ExplicitlyEmptyUsersFileDeniesEveryone)
{
    auto path = writeTemp("users_empty", "# no accounts configured\n");
    Auth auth;
    std::string error;
    ASSERT_TRUE(auth.loadUsers(path, &error)) << error;
    ::remove(path.c_str());

    EXPECT_TRUE(auth.authRequired());
    EXPECT_FALSE(auth.authenticate("anyone", ""));
    EXPECT_FALSE(auth.authenticate("", ""));
}

TEST(AuthTest, ExplicitlyEmptyAclFileDeniesEveryTopic)
{
    auto path = writeTemp("acl_empty", "# no grants configured\n");
    Auth auth;
    std::string error;
    ASSERT_TRUE(auth.loadAcl(path, &error)) << error;
    ::remove(path.c_str());

    EXPECT_TRUE(auth.aclEnabled());
    EXPECT_TRUE(auth.isForbidden("anyone", "a/b", true));
    EXPECT_TRUE(auth.isForbidden("anyone", "a/b", false));
    EXPECT_TRUE(auth.isForbiddenSubscribe("anyone", "#"));
}

TEST(AuthTest, MissingFileIsReported)
{
    Auth auth;
    std::string error;
    EXPECT_FALSE(auth.loadUsers("/nonexistent/users.txt", &error));
    EXPECT_FALSE(error.empty());
    EXPECT_FALSE(auth.loadAcl("/nonexistent/acl.txt", &error));
    EXPECT_FALSE(error.empty());
}

TEST(AuthTest, AclAllowsAndDeniesPerDirection)
{
    auto users = writeTemp("users_acl", "alice:pw\nbob:pw\n");
    auto acl = writeTemp("acl_rules",
                         "alice,read,sensors/#\n"
                         "alice,write,commands/alice\n"
                         "bob,read,#\n");
    Auth auth;
    ASSERT_TRUE(auth.loadUsers(users));
    ASSERT_TRUE(auth.loadAcl(acl));
    ::remove(users.c_str());
    ::remove(acl.c_str());

    EXPECT_TRUE(auth.aclEnabled());

    // alice may read anything under sensors/ and write only to her command topic
    EXPECT_FALSE(auth.isForbidden("alice", "sensors/temp", false));
    EXPECT_FALSE(auth.isForbidden("alice", "sensors/a/b", false));
    EXPECT_TRUE(auth.isForbidden("alice", "other/topic", false));
    EXPECT_FALSE(auth.isForbidden("alice", "commands/alice", true));
    EXPECT_TRUE(auth.isForbidden("alice", "commands/bob", true));
    // read and write are separate rights
    EXPECT_TRUE(auth.isForbidden("alice", "sensors/temp", true));
    EXPECT_TRUE(auth.isForbidden("alice", "commands/alice", false));

    // bob may read everything but write nothing
    EXPECT_FALSE(auth.isForbidden("bob", "anything/at/all", false));
    EXPECT_TRUE(auth.isForbidden("bob", "anything/at/all", true));
}

TEST(AuthTest, AclWildcardUserAppliesToEveryone)
{
    auto users = writeTemp("users_wild", "alice:pw\n");
    auto acl = writeTemp("acl_wild", "*,read,public/#\n");
    Auth auth;
    ASSERT_TRUE(auth.loadUsers(users));
    ASSERT_TRUE(auth.loadAcl(acl));
    ::remove(users.c_str());
    ::remove(acl.c_str());

    EXPECT_FALSE(auth.isForbidden("alice", "public/news", false));
    EXPECT_FALSE(auth.isForbidden("nobody", "public/news", false));
    EXPECT_TRUE(auth.isForbidden("alice", "private/secret", false));
}

//! End-to-end: read ACL is enforced when a session hands a message to its client
TEST(AuthTest, SessionDeliveryHonoursReadAcl)
{
    auto users = writeTemp("users_deliver", "alice:pw\n");
    auto acl = writeTemp("acl_deliver", "alice,read,allowed/#\n");
    Auth auth;
    ASSERT_TRUE(auth.loadUsers(users));
    ASSERT_TRUE(auth.loadAcl(acl));
    ::remove(users.c_str());
    ::remove(acl.c_str());

    Broker broker(&auth);
    auto session = std::make_shared<Session>(&broker, "acl-sub");
    session->setUsername("alice");
    session->connect(session, /*persistent=*/false);
    auto client = test::attach(*session);
    session->subscribe("allowed/t", optionsFor());
    session->subscribe("denied/t", optionsFor());

    broker.publish(Message("allowed/t", "seen"));
    broker.publish(Message("denied/t", "hidden"));

    ASSERT_EQ(client->size(), 1u);
    EXPECT_EQ(std::string(client->delivered[0].payload.begin(), client->delivered[0].payload.end()),
              "seen");
}

TEST(AuthTest, SessionWithoutAclAllowsEverything)
{
    Broker broker;  // no Auth attached
    auto session = std::make_shared<Session>(&broker, "open-sub");
    session->connect(session, /*persistent=*/false);
    auto client = test::attach(*session);
    session->subscribe("any/t", optionsFor());

    broker.publish(Message("any/t", "x"));

    EXPECT_EQ(client->size(), 1u);
}

//! End-to-end: a retained message on a topic the user may not read is hidden
TEST(AuthTest, RetainedMessagesAreFilteredByReadAcl)
{
    auto users = writeTemp("users_ret", "alice:pw\n");
    auto acl = writeTemp("acl_ret",
                         "alice,read,public/#\n"
                         "alice,read,private/ok\n");
    Auth auth;
    ASSERT_TRUE(auth.loadUsers(users));
    ASSERT_TRUE(auth.loadAcl(acl));
    ::remove(users.c_str());
    ::remove(acl.c_str());

    Broker broker(&auth);
    // Stored by an "author" that is allowed to publish everywhere (no auth on
    // the broker side when publishing directly, as in a system publisher)
    broker.publish(Message("public/news", "visible", QoS::QOS_0, true));
    broker.publish(Message("private/ok", "visible", QoS::QOS_0, true));
    broker.publish(Message("private/secret", "hidden", QoS::QOS_0, true));

    auto session = std::make_shared<Session>(&broker, "ret-sub");
    session->setUsername("alice");
    session->connect(session, /*persistent=*/false);
    auto client = test::attach(*session);
    auto options = SubscriptionOptions{QoS::QOS_0, false, false,
                                       RetainHandling::SEND_RETAINED_MESSAGES_AT_SUBSCRIBE};

    // Wildcard filter covering both public and private topics
    session->subscribe("#", options);
    session->deliverRetained("#", options, /*isNewSubscription=*/true);
    session->flush();

    ASSERT_EQ(client->size(), 2u);
    for (const auto &message : client->delivered) {
        EXPECT_NE(message.topic, "private/secret");
    }
}

namespace {
Auth::AclBinding aclBinding(Auth::ResourceType type, const std::string& name,
                             Auth::AclOperation operation,
                             Auth::PermissionType permission = Auth::PERMISSION_ALLOW,
                             Auth::PatternType pattern = Auth::PATTERN_LITERAL,
                             const std::string& principal = "User:*",
                             const std::string& host = "*") {
    Auth::AclBinding binding;
    binding.resourceType = type;
    binding.resourceName = name;
    binding.patternType = pattern;
    binding.principal = principal;
    binding.host = host;
    binding.operation = operation;
    binding.permissionType = permission;
    return binding;
}

Auth::AclFilter aclFilter(Auth::ResourceType type, const std::string& name,
                          Auth::PatternType pattern = Auth::PATTERN_ANY) {
    Auth::AclFilter filter;
    filter.resourceType = type;
    filter.resourceName = name;
    filter.patternType = pattern;
    return filter;
}
} // namespace

TEST(AuthAclTest, CreateIsIdempotentAndDeleteEchoesTheMatchedBindings)
{
    Auth auth;
    EXPECT_TRUE(auth.describeAcls(aclFilter(Auth::RESOURCE_ANY, "")).empty());

    const auto read = aclBinding(Auth::RESOURCE_TOPIC, "orders", Auth::ACL_READ);
    const auto write = aclBinding(Auth::RESOURCE_TOPIC, "orders", Auth::ACL_WRITE);
    EXPECT_TRUE(auth.createAcls({read, write}));
    // A duplicate is a silent no-op, exactly like AclAuthorizer.addAcls.
    EXPECT_FALSE(auth.createAcls({read}));
    EXPECT_EQ(auth.describeAcls(aclFilter(Auth::RESOURCE_ANY, "")).size(), 2U);

    const auto results =
        auth.deleteAcls({aclFilter(Auth::RESOURCE_TOPIC, "orders", Auth::PATTERN_MATCH)});
    ASSERT_EQ(results.size(), 1U);
    EXPECT_EQ(results[0].error, 0);
    EXPECT_EQ(results[0].matched.size(), 2U);
    EXPECT_TRUE(auth.describeAcls(aclFilter(Auth::RESOURCE_ANY, "")).empty());
}

TEST(AuthAclTest, DescribeHonoursThePatternTypeFilter)
{
    Auth auth;
    auth.createAcls({aclBinding(Auth::RESOURCE_TOPIC, "orders", Auth::ACL_READ),
                     aclBinding(Auth::RESOURCE_TOPIC, "orders.", Auth::ACL_WRITE,
                                Auth::PERMISSION_ALLOW, Auth::PATTERN_PREFIXED)});

    // A LITERAL/PREFIXED filter only matches bindings of that pattern type,
    // while MATCH resolves the name against the binding's own pattern.
    EXPECT_EQ(auth.describeAcls(aclFilter(Auth::RESOURCE_TOPIC, "orders",
                                         Auth::PATTERN_LITERAL))
                  .size(),
              1U);
    EXPECT_EQ(auth.describeAcls(aclFilter(Auth::RESOURCE_TOPIC, "orders.",
                                         Auth::PATTERN_PREFIXED))
                  .size(),
              1U);
    EXPECT_EQ(auth.describeAcls(aclFilter(Auth::RESOURCE_TOPIC, "orders.eu",
                                         Auth::PATTERN_MATCH))
                  .size(),
              1U);
    EXPECT_EQ(auth.describeAcls(aclFilter(Auth::RESOURCE_TOPIC, "orders.eu",
                                         Auth::PATTERN_LITERAL))
                  .size(),
              0U);
    // An empty name is a wildcard, so the resource type alone filters.
    EXPECT_EQ(auth.describeAcls(aclFilter(Auth::RESOURCE_ANY, "")).size(), 2U);
    EXPECT_TRUE(auth.describeAcls(aclFilter(Auth::RESOURCE_GROUP, "")).empty());
}

TEST(AuthAclTest, DenyWinsOverAllowAndAnEmptyStoreHasNoOpinion)
{
    Auth auth;
    // No binding mentions the topic, so the broker stays open.
    EXPECT_FALSE(auth.isKafkaTopicForbidden("alice", "orders", Auth::KafkaTopicOperation::READ));

    auth.createAcls({aclBinding(Auth::RESOURCE_TOPIC, "orders", Auth::ACL_READ)});
    EXPECT_FALSE(auth.isKafkaTopicForbidden("alice", "orders", Auth::KafkaTopicOperation::READ));
    // A resource with bindings but none for WRITE is forbidden: Kafka's
    // allow.everyone.if.no.acl.found only covers resources with no ACL at all.
    EXPECT_TRUE(auth.isKafkaTopicForbidden("alice", "orders", Auth::KafkaTopicOperation::WRITE));
    // READ implies DESCRIBE (AclAuthorizer#allowAclExists), so metadata keeps
    // showing a topic the caller may read.
    EXPECT_FALSE(
        auth.isKafkaTopicForbidden("alice", "orders", Auth::KafkaTopicOperation::DESCRIBE));
    // Another topic is untouched by the binding above.
    EXPECT_FALSE(auth.isKafkaTopicForbidden("alice", "payments", Auth::KafkaTopicOperation::READ));

    auth.createAcls(
        {aclBinding(Auth::RESOURCE_TOPIC, "orders", Auth::ACL_READ, Auth::PERMISSION_DENY)});
    EXPECT_TRUE(auth.isKafkaTopicForbidden("alice", "orders", Auth::KafkaTopicOperation::READ));
    // DENY is exact: the DENY on READ does not withdraw the implied DESCRIBE.
    EXPECT_FALSE(
        auth.isKafkaTopicForbidden("alice", "orders", Auth::KafkaTopicOperation::DESCRIBE));

    auth.deleteAcls({aclFilter(Auth::RESOURCE_TOPIC, "orders")});
    EXPECT_FALSE(auth.isKafkaTopicForbidden("alice", "orders", Auth::KafkaTopicOperation::READ));
}

TEST(AuthAclTest, AuthorizedOperationsReportTheSupportedSet)
{
    Auth auth;
    // The bitfield is 1 << AclOperation.code, not the code itself (KIP-430).
    auto bit = [](int8_t operation) { return int32_t{1} << operation; };
    const int32_t allTopic = Auth::allAclOperations(Auth::RESOURCE_TOPIC);
    EXPECT_EQ(allTopic, bit(Auth::ACL_READ) | bit(Auth::ACL_WRITE) | bit(Auth::ACL_CREATE) |
                            bit(Auth::ACL_DESCRIBE) | bit(Auth::ACL_DELETE) | bit(Auth::ACL_ALTER) |
                            bit(Auth::ACL_DESCRIBE_CONFIGS) | bit(Auth::ACL_ALTER_CONFIGS));
    // Nothing is configured, so every supported operation is authorized.
    EXPECT_EQ(auth.kafkaAuthorizedOperations("alice", Auth::RESOURCE_TOPIC, "orders"),
              allTopic);
    EXPECT_EQ(auth.kafkaAuthorizedOperations("alice", Auth::RESOURCE_CLUSTER, "kafka-cluster"),
              Auth::allAclOperations(Auth::RESOURCE_CLUSTER));

    auth.createAcls({aclBinding(Auth::RESOURCE_TOPIC, "orders", Auth::ACL_READ)});
    // An ALLOW on READ leaves only READ and the DESCRIBE it implies: a resource
    // with bindings denies the operations no binding grants.
    EXPECT_EQ(auth.kafkaAuthorizedOperations("alice", Auth::RESOURCE_TOPIC, "orders"),
              bit(Auth::ACL_READ) | bit(Auth::ACL_DESCRIBE));
    // A resource with no binding keeps the open fallback.
    EXPECT_EQ(auth.kafkaAuthorizedOperations("alice", Auth::RESOURCE_TOPIC, "payments"),
              allTopic);

    auth.createAcls(
        {aclBinding(Auth::RESOURCE_TOPIC, "orders", Auth::ACL_READ, Auth::PERMISSION_DENY)});
    // DENY wins over ALLOW for READ but leaves the implied DESCRIBE alone.
    EXPECT_EQ(auth.kafkaAuthorizedOperations("alice", Auth::RESOURCE_TOPIC, "orders"),
              bit(Auth::ACL_DESCRIBE));

    // Prefix bindings cover the whole namespace the bitfield is asked about.
    auth.createAcls({aclBinding(Auth::RESOURCE_GROUP, "workers.", Auth::ACL_READ,
                                Auth::PERMISSION_ALLOW, Auth::PATTERN_PREFIXED)});
    EXPECT_EQ(auth.kafkaAuthorizedOperations("alice", Auth::RESOURCE_GROUP, "workers.a"),
              bit(Auth::ACL_READ) | bit(Auth::ACL_DESCRIBE));
    // GROUP supports only READ/DESCRIBE/DELETE, never WRITE.
    EXPECT_EQ(Auth::allAclOperations(Auth::RESOURCE_GROUP),
              bit(Auth::ACL_READ) | bit(Auth::ACL_DESCRIBE) | bit(Auth::ACL_DELETE));
}

TEST(AuthAclTest, ValidateRejectsTheShapesKafkaRejects)
{
    EXPECT_EQ(Auth::validateAclBinding(aclBinding(Auth::RESOURCE_TOPIC, "orders",
                                                  Auth::ACL_READ)),
              "");

    EXPECT_FALSE(Auth::validateAclBinding(aclBinding(Auth::RESOURCE_UNKNOWN, "orders",
                                                    Auth::ACL_READ))
                     .empty());
    EXPECT_FALSE(Auth::validateAclBinding(aclBinding(Auth::RESOURCE_TOPIC, "",
                                                    Auth::ACL_READ))
                     .empty());
    // The CLUSTER resource has exactly one legal name.
    EXPECT_FALSE(Auth::validateAclBinding(aclBinding(Auth::RESOURCE_CLUSTER, "cluster",
                                                    Auth::ACL_ALTER))
                     .empty());
    EXPECT_FALSE(Auth::validateAclBinding(aclBinding(Auth::RESOURCE_TOPIC, "orders",
                                                    Auth::ACL_READ, Auth::PERMISSION_ALLOW,
                                                    Auth::PATTERN_ANY))
                     .empty());
    EXPECT_FALSE(Auth::validateAclBinding(aclBinding(Auth::RESOURCE_TOPIC, "orders",
                                                    Auth::ACL_READ,
                                                    Auth::PERMISSION_ALLOW,
                                                    Auth::PATTERN_LITERAL, ""))
                     .empty());
    EXPECT_FALSE(Auth::validateAclBinding(aclBinding(Auth::RESOURCE_TOPIC, "orders",
                                                    Auth::ACL_READ,
                                                    Auth::PERMISSION_ALLOW,
                                                    Auth::PATTERN_LITERAL, "User:*", ""))
                     .empty());
    EXPECT_FALSE(Auth::validateAclBinding(aclBinding(Auth::RESOURCE_TOPIC, "orders",
                                                    Auth::ACL_ANY))
                     .empty());
    EXPECT_FALSE(Auth::validateAclBinding(aclBinding(Auth::RESOURCE_TOPIC, "orders",
                                                    Auth::ACL_READ, Auth::PERMISSION_ANY))
                     .empty());
}

TEST(AuthTest, ScramIngredientsForPlaintextUser) {
    // A plaintext account yields a stable per-user salt and 4096 iterations
    // (Kafka's minimum), and SaltedPassword must equal PBKDF2 of the password
    // with exactly that salt and count, or a real SCRAM client can never log in.
    auto path = writeTemp("users_scram_plain", "erin:s3cret\n");
    Auth auth;
    std::string error;
    ASSERT_TRUE(auth.loadUsers(path, &error)) << error;
    ::remove(path.c_str());

    std::string salt, saltedPassword;
    uint32_t iterations = 0;
    ASSERT_TRUE(auth.scramIngredients("erin", false, &salt, &iterations, &saltedPassword));
    EXPECT_EQ(iterations, 4096U);
    EXPECT_EQ(saltedPassword, Kafka::scramPbkdf2(false, "s3cret", salt, iterations));

    // The salt is stable, so a second query and a restart agree.
    std::string salt2, salted2;
    uint32_t iterations2 = 0;
    ASSERT_TRUE(auth.scramIngredients("erin", false, &salt2, &iterations2, &salted2));
    EXPECT_EQ(salt, salt2);
    EXPECT_EQ(saltedPassword, salted2);

    // Unknown users get nothing.
    std::string s3, p3;
    uint32_t i3 = 0;
    EXPECT_FALSE(auth.scramIngredients("nobody", false, &s3, &i3, &p3));
}

TEST(AuthTest, ScramIngredientsForPbkdf2User) {
    // A $pbkdf2-sha256$ account can answer SCRAM-SHA-256 (the stored digest is
    // SaltedPassword) but never SCRAM-SHA-512 (a SHA-256 digest cannot be
    // reinterpreted as a SHA-512 one).
    const std::string saltText = "0102030405060708";
    const uint32_t iterations = 4096;
    const std::string hash = Auth::pbkdf2Password(saltText, "s3cret", iterations);
    auto path = writeTemp("users_scram_pbkdf2",
                          "frank:$pbkdf2-sha256$" + std::to_string(iterations) + "$" + saltText +
                              "$" + hash + "\n");
    Auth auth;
    std::string error;
    ASSERT_TRUE(auth.loadUsers(path, &error)) << error;
    ::remove(path.c_str());

    std::string salt, saltedPassword;
    uint32_t got = 0;
    ASSERT_TRUE(auth.scramIngredients("frank", false, &salt, &got, &saltedPassword));
    EXPECT_EQ(salt, saltText);  // the hex text is the salt PBKDF2 was keyed with
    EXPECT_EQ(got, iterations);
    // SaltedPassword is the raw digest, so a SHA-256 SCRAM proof verifies.
    EXPECT_EQ(saltedPassword, Kafka::scramPbkdf2(false, "s3cret", saltText, iterations));
    EXPECT_EQ(saltedPassword.size(), 32U);

    std::string s, p;
    uint32_t i = 0;
    EXPECT_FALSE(auth.scramIngredients("frank", true, &s, &i, &p));
}

TEST(AuthTest, ScramIngredientsForLegacySha256User) {
    // The legacy single-digest scheme cannot produce a SaltedPassword, so SCRAM
    // is simply unavailable for such a user.
    const std::string salt = "abcd1234";
    const std::string hash = Auth::hashPassword(salt, "s3cret");
    auto path = writeTemp("users_scram_sha256", "gina:$sha256$" + salt + ":" + hash + "\n");
    Auth auth;
    std::string error;
    ASSERT_TRUE(auth.loadUsers(path, &error)) << error;
    ::remove(path.c_str());

    std::string s, p;
    uint32_t i = 0;
    EXPECT_FALSE(auth.scramIngredients("gina", false, &s, &i, &p));
    EXPECT_FALSE(auth.scramIngredients("gina", true, &s, &i, &p));
}

TEST(AuthTest, ScramIngredientsWithoutUserDatabase) {
    Auth auth;  // no users loaded: authRequired() is false
    std::string s, p;
    uint32_t i = 0;
    EXPECT_FALSE(auth.scramIngredients("anyone", false, &s, &i, &p));
}

} // namespace MQTT
