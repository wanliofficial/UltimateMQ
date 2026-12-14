#ifndef KAFKA_SCRAM_H
#define KAFKA_SCRAM_H

#include <cstdint>
#include <functional>
#include <stdexcept>
#include <string>

namespace Kafka {

//! One SASL/SCRAM credential in the form the server needs it (RFC 5802):
//! SaltedPassword plus the salt and iteration count that produced it. The
//! broker stores only the password digest, so this structure is derived on
//! demand rather than persisted.
struct ScramCredential {
    std::string saltedPassword;
    std::string salt;
    uint32_t iterations = 0;
};

//! A SASL failure. The text is *not* sent to the client: Kafka answers every
//! such error with one mechanism-level "invalid credentials" message so that a
//! probe cannot tell an unknown user from a bad proof.
class ScramError : public std::runtime_error {
public:
    explicit ScramError(const std::string& message) : std::runtime_error(message) {}
};

//! A failure whose message is safe and intended for the client. Kafka has the
//! same split (SaslException vs SaslAuthenticationException) and forwards only
//! the latter.
class ScramClientError : public ScramError {
public:
    explicit ScramClientError(const std::string& message) : ScramError(message) {}
};

//! Server side of RFC 5802 SASL/SCRAM for a single connection: one exchange of
//! client-first -> server-first -> client-final -> server-final.
//!
//! The credential is looked up on the first step through \p lookup, so a
//! broker with no user database simply fails the exchange. \p serverNonce
//! exists for tests: RFC 7677 pins the server nonce in its test vectors, and a
//! random one would make the transcript unreproducible.
class ScramServer {
public:
    //! \p sha512 tells the lookup which hash the mechanism uses, because a
    //! stored PBKDF2-HMAC-SHA256 digest can only answer the SHA-256 variant.
    using CredentialLookup =
        std::function<bool(const std::string& username, bool sha512, ScramCredential*)>;

    ScramServer(std::string mechanism, CredentialLookup lookup,
                std::string serverNonce = std::string());

    //! Consume one client message and return the server's reply. Throws
    //! ScramError when the exchange must fail.
    std::string step(const std::string& message);

    bool complete() const { return state_ == State::Complete; }
    //! Authenticated user name, valid once complete().
    const std::string& username() const { return username_; }
    bool sha512() const { return sha512_; }

private:
    enum class State { ClientFirst, ClientFinal, Complete };

    std::string handleClientFirst(const std::string& message);
    std::string handleClientFinal(const std::string& message);

    std::string mechanism_;
    bool sha512_ = false;
    CredentialLookup lookup_;
    std::string serverNonce_;
    State state_ = State::ClientFirst;

    std::string username_;
    //! client-first-message-bare and the exact server-first text, both needed
    //! verbatim in the auth message, plus the gs2 header the client proved
    //! knowledge of through the channel-binding attribute.
    std::string clientFirstBare_;
    std::string serverFirst_;
    std::string gs2Header_;
    //! client nonce + server nonce, as sent in server-first and required back
    //! in client-final.
    std::string nonce_;
    ScramCredential credential_;
};

// --- primitives (shared with the tests) -------------------------------------

std::string scramBase64(const std::string& bytes);
//! Strict standard base64: four-character groups, padding only at the end.
bool scramBase64Decode(const std::string& text, std::string* out);
std::string scramHmac(bool sha512, const std::string& key, const std::string& message);
std::string scramHash(bool sha512, const std::string& bytes);
//! PBKDF2-HMAC-SHA256/512 (RFC 5802 `Hi`).
std::string scramPbkdf2(bool sha512, const std::string& password, const std::string& salt,
                        uint32_t iterations);

} // namespace Kafka

#endif
