#ifndef KAFKA_CONNECTION_H
#define KAFKA_CONNECTION_H

#include "KafkaBroker.h"
#include "KafkaWire.h"
#include "Scram.h"
#include "TLS.h"
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

namespace Kafka {

struct RequestHeader {
    int16_t apiKey = 0;
    int16_t apiVersion = 0;
    int32_t correlationID = 0;
    std::string clientID;
};

//! Per-connection protocol state that outlives a single request: the
//! authenticated identity and the acks=0 "send no response" latch. It is kept
//! apart from the socket so the I/O loop can own the descriptor while a worker
//! thread runs the handler - exactly one request per connection is in flight,
//! so the state needs no lock of its own.
struct Session {
    //! Authenticated user, empty for an unauthenticated connection.
    std::string user;
    bool authenticated = false;
    //! Whether this listener requires SASL before any other request.
    bool authenticationRequired = false;
    //! Set by a failed SASL_AUTHENTICATE: the response still goes out, then the
    //! connection is closed.
    bool authenticationFailed = false;
    //! SaslHandshake accepted a mechanism. A token that arrives before the
    //! handshake is ILLEGAL_SASL_STATE, like SaslServerAuthenticator.
    bool saslHandshakeComplete = false;
    //! The mechanism the handshake settled on ("PLAIN", "SCRAM-SHA-256", ...).
    //! Empty until a handshake succeeds.
    std::string saslMechanism;
    //! SCRAM state for this connection, created on the first token and reset by
    //! every SaslHandshake.
    std::unique_ptr<ScramServer> scram;
    //! KIP-368. The session lifetime the broker advertised in the last
    //! successful authentication (0 = no expiry, the default). When positive, the
    //! client must re-authenticate before \p sessionExpiry or the broker drops the
    //! connection on its next non-handshake request.
    int64_t sessionLifetimeMs = 0;
    std::chrono::steady_clock::time_point sessionExpiry;
    //! Broker's connections.max.reauth.ms (0 = re-authentication disabled). A
    //! non-zero value is what makes the broker advertise a session lifetime.
    int64_t reauthMs = 0;
    //! A SaslHandshake on an already-authenticated session began a
    //! re-authentication. By completion the principal must be unchanged
    //! (Kafka's "Cannot change principals during re-authentication").
    bool reauthenticating = false;
    std::string reauthPreviousUser;
    //! Produce with acks=0: the request is applied but no response is sent.
    bool suppressResponse = false;
};

//! Read the Apache RequestHeader (v1/v2) that precedes every request body.
RequestHeader parseRequestHeader(Reader& reader);

//! Whether this API key/version uses the flexible (compact, tagged) request
//! header. Everything except AlterPartitions uses header v1, as KIP-511
//! requires for ApiVersions too.
bool hasFlexibleRequestHeader(const RequestHeader& header);

//! Run one request body through the handler table. Returns the response payload
//! (correlation id first, no length prefix); an empty result combined with
//! session.suppressResponse means "no response at all".
std::vector<uint8_t> handleRequest(Broker& broker, MQTT::Auth* auth, Session& session,
                                   int descriptor, const RequestHeader& header, Reader& reader);

class Connection : public std::enable_shared_from_this<Connection> {
public:
    Connection(int socket, Broker* broker, std::shared_ptr<MQTT::TLSContext> TLS,
               int writeTimeoutMs, size_t maxRequestBytes, MQTT::Auth* auth = nullptr,
               bool authenticationRequired = false, int64_t reauthMs = 0);
    ~Connection();
    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;

    void run();
    void shutdown();
    void close();
    void setUsername(std::string username) { session.user = std::move(username); }

private:
    int descriptor;
    Broker* broker;
    std::shared_ptr<MQTT::TLSContext> TLS;
    std::unique_ptr<MQTT::SecureTransport> transport;
    size_t maxRequestBytes;
    MQTT::Auth* auth = nullptr;
    Session session;
    std::atomic<bool> closed{false};
    std::mutex closeMutex;

    bool readExact(uint8_t* data, size_t size);
    bool writeAll(const uint8_t* data, size_t size);
    std::vector<uint8_t> dispatch(const RequestHeader& header, Reader& reader);
};

} // namespace Kafka

#endif
