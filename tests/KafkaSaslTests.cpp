#include <gtest/gtest.h>
#include "../src/Auth.h"
#include "../src/KafkaBroker.h"
#include "../src/KafkaConnection.h"
#include "../src/KafkaErrors.h"
#include "../src/KafkaWire.h"
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>
#include <unistd.h>

namespace Kafka {
namespace {

constexpr int32_t CORRELATION_ID = 4242;
constexpr int16_t SASL_HANDSHAKE_API = 17;
constexpr int16_t SASL_AUTHENTICATE_API = 36;

//! SaslAuthenticate is the only API here that is flexible, and only from v2.
//! SaslHandshake declares flexibleVersions "none".
bool flexible(int16_t apiKey, int16_t version) {
    return apiKey == SASL_AUTHENTICATE_API && version >= 2;
}

//! One request frame: header v1 (+ tagged fields for a flexible API) and body.
//! parseRequestHeader() reads it back exactly as the reactor does.
std::vector<uint8_t> requestFrame(int16_t apiKey, int16_t version,
                                  const std::vector<uint8_t>& body) {
    Writer writer;
    writer.writeInt16(apiKey);
    writer.writeInt16(version);
    writer.writeInt32(CORRELATION_ID);
    const std::string clientID = "sasl-test";
    writer.writeNullableString(&clientID);
    if (flexible(apiKey, version)) writer.writeUnsignedVarint(0);
    writer.writeRaw(body);
    return writer.finish();
}

std::vector<uint8_t> exchange(Broker& broker, MQTT::Auth* auth, Session& session, int16_t apiKey,
                              int16_t version, const std::vector<uint8_t>& body) {
    Reader reader(requestFrame(apiKey, version, body));
    const RequestHeader header = parseRequestHeader(reader);
    std::vector<uint8_t> response = handleRequest(broker, auth, session, -1, header, reader);
    // Connection::run() rejects a handler that leaves body bytes behind, which
    // costs the client its response. Catch that here instead of in e2e.
    EXPECT_EQ(reader.remaining(), 0U) << "handler left request bytes unread";
    return response;
}

//! Strip the correlation id and, for a flexible API, the empty response header
//! tagged fields so tests can compare the body byte for byte.
std::vector<uint8_t> responseBody(int16_t apiKey, int16_t version,
                                  const std::vector<uint8_t>& response) {
    EXPECT_GE(response.size(), 4U);
    Reader correlation(std::vector<uint8_t>(response.begin(), response.begin() + 4));
    EXPECT_EQ(correlation.readInt32(), CORRELATION_ID);
    size_t offset = 4;
    if (flexible(apiKey, version)) {
        EXPECT_LT(offset, response.size());
        if (offset < response.size()) {
            EXPECT_EQ(response[offset], 0) << "response header tagged fields";
            ++offset;
        }
    }
    if (offset > response.size()) offset = response.size();
    return std::vector<uint8_t>(response.begin() + offset, response.end());
}

std::vector<uint8_t> handshakeBody(const std::string& mechanism) {
    Writer writer;
    writer.writeString(mechanism);
    return writer.finish();
}

std::vector<uint8_t> tokenBody(const std::vector<uint8_t>& token, bool flexibleBody) {
    Writer writer;
    if (flexibleBody) {
        writer.writeCompactNullableBytes(&token);
        writer.writeUnsignedVarint(0); // request tagged fields
    } else {
        writer.writeNullableBytes(&token);
    }
    return writer.finish();
}

std::vector<uint8_t> plainToken(const std::string& authzid, const std::string& user,
                                const std::string& password) {
    std::vector<uint8_t> token;
    token.insert(token.end(), authzid.begin(), authzid.end());
    token.push_back(0);
    token.insert(token.end(), user.begin(), user.end());
    token.push_back(0);
    token.insert(token.end(), password.begin(), password.end());
    return token;
}

//! The successful SaslAuthenticate body for one version: no error, no message,
//! an empty (never null) token, no session expiry and no response tags.
std::vector<uint8_t> expectedSuccess(int16_t version) {
    Writer writer;
    writer.writeInt16(Error::NONE);
    const std::vector<uint8_t> empty;
    if (version >= 2) {
        writer.writeCompactNullableString(nullptr);
        writer.writeCompactNullableBytes(&empty);
    } else {
        writer.writeNullableString(nullptr);
        writer.writeNullableBytes(&empty);
    }
    if (version >= 1) writer.writeInt64(0);
    if (version >= 2) writer.writeUnsignedVarint(0);
    return writer.finish();
}

//! The failure body: code, message, a null token and no session expiry.
std::vector<uint8_t> expectedFailure(int16_t version, int16_t error,
                                     const std::string& message) {
    Writer writer;
    writer.writeInt16(error);
    if (version >= 2) {
        writer.writeCompactNullableString(&message);
        writer.writeCompactNullableBytes(nullptr);
    } else {
        writer.writeNullableString(&message);
        writer.writeNullableBytes(nullptr);
    }
    if (version >= 1) writer.writeInt64(0);
    if (version >= 2) writer.writeUnsignedVarint(0);
    return writer.finish();
}

std::string writeUsersFile(const std::string& contents) {
    const std::string path =
        (std::filesystem::temp_directory_path() /
         ("flowmq-kafka-sasl-" + std::to_string(::getpid()) + ".users"))
            .string();
    std::ofstream out(path, std::ios::trunc);
    out << contents;
    out.close();
    return path;
}

} // namespace

TEST(KafkaConnectionTest, SaslAuthenticateWritesEachVersionShape)
{
    Broker broker;
    const std::string path = writeUsersFile("alice:secret\n");
    MQTT::Auth auth;
    std::string error;
    ASSERT_TRUE(auth.loadUsers(path, &error)) << error;
    ::remove(path.c_str());
    ASSERT_TRUE(auth.authRequired());

    const std::vector<uint8_t> token = plainToken("", "alice", "secret");

    // SaslHandshake v1: error 0 and the enabled mechanisms. A broker with a
    // user database adds the two SCRAM variants, because it can derive a
    // credential from a stored password.
    {
        Session session;
        const std::vector<uint8_t> handshake =
            exchange(broker, &auth, session, SASL_HANDSHAKE_API, 1, handshakeBody("PLAIN"));
        Reader reader(responseBody(SASL_HANDSHAKE_API, 1, handshake));
        EXPECT_EQ(reader.readInt16(), Error::NONE);
        EXPECT_EQ(reader.readStringArray(),
                  (std::vector<std::string>{"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"}));
        EXPECT_EQ(reader.remaining(), 0U);
        EXPECT_TRUE(session.saslHandshakeComplete);
        EXPECT_EQ(session.saslMechanism, "PLAIN");
        EXPECT_FALSE(session.authenticated);
    }

    // v0 ends after the token, v1 appends SessionLifetimeMs and v2 makes every
    // field compact and adds the tagged fields.
    for (int16_t version = 0; version <= 2; ++version) {
        Session session;
        exchange(broker, &auth, session, SASL_HANDSHAKE_API, 1, handshakeBody("PLAIN"));
        const std::vector<uint8_t> response =
            exchange(broker, &auth, session, SASL_AUTHENTICATE_API, version,
                     tokenBody(token, flexible(SASL_AUTHENTICATE_API, version)));
        EXPECT_EQ(responseBody(SASL_AUTHENTICATE_API, version, response),
                  expectedSuccess(version))
            << "v" << version;
        EXPECT_TRUE(session.authenticated);
        EXPECT_EQ(session.user, "alice");
        EXPECT_FALSE(session.authenticationFailed);
    }

    // Golden bytes for the flexible frame: error 0, null message, empty token
    // (varint 1, not 0), lifetime 0, empty tagged fields.
    {
        Session session;
        exchange(broker, &auth, session, SASL_HANDSHAKE_API, 1, handshakeBody("PLAIN"));
        const std::vector<uint8_t> response =
            exchange(broker, &auth, session, SASL_AUTHENTICATE_API, 2, tokenBody(token, true));
        EXPECT_EQ(responseBody(SASL_AUTHENTICATE_API, 2, response),
                  (std::vector<uint8_t>{0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0}));
    }
}

TEST(KafkaConnectionTest, SaslAuthenticateRejectsBadCredentialsAndState)
{
    Broker broker;
    const std::string path = writeUsersFile("alice:secret\n");
    MQTT::Auth auth;
    std::string error;
    ASSERT_TRUE(auth.loadUsers(path, &error)) << error;
    ::remove(path.c_str());

    // Every version reports a failed exchange with the same code and text,
    // using that version's field layout.
    for (int16_t version = 0; version <= 2; ++version) {
        const bool flexibleBody = flexible(SASL_AUTHENTICATE_API, version);
        Session session;
        exchange(broker, &auth, session, SASL_HANDSHAKE_API, 1, handshakeBody("PLAIN"));
        const std::vector<uint8_t> response =
            exchange(broker, &auth, session, SASL_AUTHENTICATE_API, version,
                     tokenBody(plainToken("", "alice", "wrong"), flexibleBody));
        // An unknown user (mallory) and a wrong password answer identically.
        EXPECT_EQ(responseBody(SASL_AUTHENTICATE_API, version, response),
                  expectedFailure(version, Error::SASL_AUTHENTICATION_FAILED,
                                  "Authentication failed: Invalid username or password"))
            << "v" << version;
        EXPECT_FALSE(session.authenticated);
        EXPECT_TRUE(session.authenticationFailed);

        Session unknown;
        exchange(broker, &auth, unknown, SASL_HANDSHAKE_API, 1, handshakeBody("PLAIN"));
        EXPECT_EQ(responseBody(SASL_AUTHENTICATE_API, version,
                               exchange(broker, &auth, unknown, SASL_AUTHENTICATE_API, version,
                                        tokenBody(plainToken("", "mallory", "secret"),
                                                  flexibleBody))),
                  expectedFailure(version, Error::SASL_AUTHENTICATION_FAILED,
                                  "Authentication failed: Invalid username or password"))
            << "v" << version;
    }

    // The token text follows PlainSaslServer.extractTokens: exactly three
    // NUL-separated tokens, both credentials non-empty, and an authzid that is
    // either empty or the username. A trailing NUL produces a fourth token.
    struct Rejection {
        std::vector<uint8_t> token;
        std::string message;
    };
    const std::string trailingNul("\0alice\0secret\0", 14);
    const std::string twoTokens("alice\0secret", 12);
    const std::vector<Rejection> rejections = {
        {{}, "Invalid SASL/PLAIN response: expected 3 tokens, got 1"},
        {std::vector<uint8_t>(twoTokens.begin(), twoTokens.end()),
         "Invalid SASL/PLAIN response: expected 3 tokens, got 2"},
        {std::vector<uint8_t>(trailingNul.begin(), trailingNul.end()),
         "Invalid SASL/PLAIN response: expected 3 tokens, got 4"},
        {plainToken("", "", "secret"), "Authentication failed: username not specified"},
        {plainToken("", "alice", ""), "Authentication failed: password not specified"},
        {plainToken("bob", "alice", "secret"),
         "Authentication failed: Client requested an authorization id that is different from "
         "username"},
    };
    for (const Rejection& rejection : rejections) {
        Session session;
        exchange(broker, &auth, session, SASL_HANDSHAKE_API, 1, handshakeBody("PLAIN"));
        const std::vector<uint8_t> response =
            exchange(broker, &auth, session, SASL_AUTHENTICATE_API, 1,
                     tokenBody(rejection.token, false));
        EXPECT_EQ(responseBody(SASL_AUTHENTICATE_API, 1, response),
                  expectedFailure(1, Error::SASL_AUTHENTICATION_FAILED, rejection.message));
        EXPECT_FALSE(session.authenticated);
        EXPECT_TRUE(session.authenticationFailed);
    }

    // A token before SaslHandshake is ILLEGAL_SASL_STATE, as in
    // SaslServerAuthenticator, and the connection closes after the frame.
    {
        Session session;
        const std::vector<uint8_t> response =
            exchange(broker, &auth, session, SASL_AUTHENTICATE_API, 2,
                     tokenBody(plainToken("", "alice", "secret"), true));
        EXPECT_EQ(responseBody(SASL_AUTHENTICATE_API, 2, response),
                  expectedFailure(2, Error::ILLEGAL_SASL_STATE,
                                  "Unexpected SASL_AUTHENTICATE before SASL_HANDSHAKE"));
        EXPECT_FALSE(session.authenticated);
        EXPECT_TRUE(session.authenticationFailed);
    }

    // An unknown mechanism is answered with the enabled list and then ends the
    // connection: the handshake never completes.
    {
        Session session;
        const std::vector<uint8_t> handshake =
            exchange(broker, &auth, session, SASL_HANDSHAKE_API, 1,
                     handshakeBody("GSSAPI"));
        Reader reader(responseBody(SASL_HANDSHAKE_API, 1, handshake));
        EXPECT_EQ(reader.readInt16(), Error::UNSUPPORTED_SASL_MECHANISM);
        EXPECT_EQ(reader.readStringArray(),
                  (std::vector<std::string>{"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"}));
        EXPECT_EQ(reader.remaining(), 0U);
        EXPECT_FALSE(session.saslHandshakeComplete);
        EXPECT_TRUE(session.authenticationFailed);
    }

    // Without a password file nothing is verified: the broker stays open, like
    // every other listener without FLOWMQ_PASSWORD_FILE.
    {
        Session session;
        exchange(broker, nullptr, session, SASL_HANDSHAKE_API, 1, handshakeBody("PLAIN"));
        const std::vector<uint8_t> response =
            exchange(broker, nullptr, session, SASL_AUTHENTICATE_API, 2,
                     tokenBody(plainToken("", "anyone", "whatever"), true));
        EXPECT_EQ(responseBody(SASL_AUTHENTICATE_API, 2, response), expectedSuccess(2));
        EXPECT_TRUE(session.authenticated);
        EXPECT_EQ(session.user, "anyone");
    }
}

TEST(KafkaConnectionTest, SaslScramSha256RoundTrip)
{
    Broker broker;
    const std::string path = writeUsersFile("alice:secret\n");
    MQTT::Auth auth;
    std::string error;
    ASSERT_TRUE(auth.loadUsers(path, &error)) << error;
    ::remove(path.c_str());

    Session session;
    const std::vector<uint8_t> handshake =
        exchange(broker, &auth, session, SASL_HANDSHAKE_API, 1,
                 handshakeBody("SCRAM-SHA-256"));
    Reader hs(responseBody(SASL_HANDSHAKE_API, 1, handshake));
    EXPECT_EQ(hs.readInt16(), Error::NONE);
    (void)hs.readStringArray();
    EXPECT_TRUE(session.saslHandshakeComplete);
    EXPECT_EQ(session.saslMechanism, "SCRAM-SHA-256");

    // Round one: client-first. The server answers server-first, whose salt and
    // iteration count the client needs to derive the proof.
    const std::string clientNonce = "clientnonce123";
    const std::string clientFirst = "n,,n=alice,r=" + clientNonce;
    auto roundTrip = [&](const std::string& text) {
        const std::vector<uint8_t> bytes(text.begin(), text.end());
        return responseBody(SASL_AUTHENTICATE_API, 2,
                            exchange(broker, &auth, session, SASL_AUTHENTICATE_API, 2,
                                     tokenBody(bytes, true)));
    };
    auto serverFirstBody = roundTrip(clientFirst);
    Reader sf(serverFirstBody);
    EXPECT_EQ(sf.readInt16(), Error::NONE);
    ASSERT_FALSE(sf.readCompactNullableString(error));  // message null on success
    const std::vector<uint8_t> serverFirstBytes = sf.readCompactNullableBytes();
    const std::string serverFirst(serverFirstBytes.begin(), serverFirstBytes.end());
    EXPECT_EQ(sf.readInt64(), 0);
    EXPECT_EQ(sf.readUnsignedVarint(), 0U);
    EXPECT_FALSE(session.authenticated);

    // Parse r=..., s=..., i=... to build the client-final message.
    auto attribute = [&](const std::string& key) -> std::string {
        size_t at = serverFirst.find(key + "=");
        EXPECT_NE(at, std::string::npos) << key;
        size_t start = at + key.size() + 1;
        size_t end = serverFirst.find(',', start);
        return serverFirst.substr(start, end == std::string::npos ? std::string::npos
                                                                  : end - start);
    };
    const std::string nonce = attribute("r");
    EXPECT_EQ(nonce.compare(0, clientNonce.size(), clientNonce), 0);
    std::string salt;
    ASSERT_TRUE(scramBase64Decode(attribute("s"), &salt));
    const uint32_t iterations = static_cast<uint32_t>(std::stoul(attribute("i")));
    const std::string saltedPassword = scramPbkdf2(false, "secret", salt, iterations);
    const std::string clientFinalNoProof = "c=biws,r=" + nonce;
    const std::string authMessage = clientFirst.substr(3) + "," + serverFirst + "," +
                                    clientFinalNoProof;
    const std::string clientKey = scramHmac(false, saltedPassword, "Client Key");
    const std::string storedKey = scramHash(false, clientKey);
    const std::string clientSignature = scramHmac(false, storedKey, authMessage);
    std::string proof = clientKey;
    for (size_t i = 0; i < proof.size(); ++i) {
        proof[i] = static_cast<char>(proof[i] ^ clientSignature[i]);
    }
    const std::string clientFinal = clientFinalNoProof + ",p=" + scramBase64(proof);

    // Round two: the server verifies the proof and returns its signature.
    Reader sfinal(roundTrip(clientFinal));
    EXPECT_EQ(sfinal.readInt16(), Error::NONE);
    ASSERT_FALSE(sfinal.readCompactNullableString(error));
    const std::vector<uint8_t> serverFinalBytes = sfinal.readCompactNullableBytes();
    EXPECT_EQ(sfinal.readInt64(), 0);
    EXPECT_EQ(sfinal.readUnsignedVarint(), 0U);
    const std::string serverFinal(serverFinalBytes.begin(), serverFinalBytes.end());
    const std::string serverKey = scramHmac(false, saltedPassword, "Server Key");
    const std::string serverSignature = scramHmac(false, serverKey, authMessage);
    EXPECT_EQ(serverFinal, "v=" + scramBase64(serverSignature));

    EXPECT_TRUE(session.authenticated);
    EXPECT_EQ(session.user, "alice");
    EXPECT_FALSE(session.authenticationFailed);
}

TEST(KafkaConnectionTest, SaslScramRejectsWrongPassword)
{
    Broker broker;
    const std::string path = writeUsersFile("alice:secret\n");
    MQTT::Auth auth;
    std::string error;
    ASSERT_TRUE(auth.loadUsers(path, &error)) << error;
    ::remove(path.c_str());

    Session session;
    exchange(broker, &auth, session, SASL_HANDSHAKE_API, 1, handshakeBody("SCRAM-SHA-256"));

    auto roundTrip = [&](const std::string& text) {
        const std::vector<uint8_t> bytes(text.begin(), text.end());
        return responseBody(SASL_AUTHENTICATE_API, 2,
                            exchange(broker, &auth, session, SASL_AUTHENTICATE_API, 2,
                                     tokenBody(bytes, true)));
    };
    // Unknown user fails on the first step with the generic message.
    Reader first(roundTrip("n,,n=mallory,r=abc"));
    EXPECT_EQ(first.readInt16(), Error::SASL_AUTHENTICATION_FAILED);
    std::string message;
    EXPECT_TRUE(first.readCompactNullableString(message));
    EXPECT_EQ(message, "Authentication failed during authentication due to invalid credentials "
                       "with SASL mechanism SCRAM-SHA-256");
    EXPECT_TRUE(session.authenticationFailed);
}

TEST(KafkaConnectionTest, SaslUnsupportedVersionsReturnVersionedErrorFrames)
{
    Broker broker;
    Session session;
    // SaslHandshake stops at v1: the error frame keeps the v1 layout and Kafka
    // leaves the mechanism list empty for an unsupported version.
    const std::vector<uint8_t> handshake =
        exchange(broker, nullptr, session, SASL_HANDSHAKE_API, 2, handshakeBody("PLAIN"));
    EXPECT_EQ(responseBody(SASL_HANDSHAKE_API, 2, handshake),
              (std::vector<uint8_t>{0, 35, 0, 0, 0, 0}));

    // SaslAuthenticate stops at v2, so v3+ is answered in the flexible shape.
    for (int16_t version = 3; version <= 4; ++version) {
        const std::vector<uint8_t> response =
            exchange(broker, nullptr, session, SASL_AUTHENTICATE_API, version,
                     tokenBody(plainToken("", "alice", "secret"), true));
        Reader reader(responseBody(SASL_AUTHENTICATE_API, version, response));
        EXPECT_EQ(reader.readInt16(), Error::UNSUPPORTED_VERSION) << "v" << version;
        std::string message = "sentinel";
        EXPECT_FALSE(reader.readCompactNullableString(message));
        EXPECT_TRUE(reader.readCompactNullableBytes().empty());
        EXPECT_EQ(reader.readInt64(), 0);
        EXPECT_EQ(reader.readUnsignedVarint(), 0U);
        EXPECT_EQ(reader.remaining(), 0U);
    }
}

} // namespace Kafka
