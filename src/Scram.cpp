#include "Scram.h"
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>
#include <vector>

namespace Kafka {
namespace {

//! ScramMechanism.minIterations in Kafka 3.8 (both variants).
constexpr uint32_t kMinIterations = 4096;

const EVP_MD* digestOf(bool sha512) { return sha512 ? EVP_sha512() : EVP_sha256(); }

size_t hashLength(bool sha512) { return sha512 ? 64U : 32U; }

bool printable(const std::string& value) {
    if (value.empty()) return false;
    for (const char ch : value) {
        const unsigned char byte = static_cast<unsigned char>(ch);
        if (byte < 0x21 || byte > 0x7e) return false;
    }
    return true;
}

//! Decode the RFC 5802 saslname escapes ("=2C" for ',', "=3D" for '='). A bare
//! '=' or any other escape is invalid, exactly like ScramFormatter.username().
std::string decodeSaslName(const std::string& value) {
    std::string out;
    out.reserve(value.size());
    for (size_t i = 0; i < value.size(); ++i) {
        if (value[i] != '=') {
            out.push_back(value[i]);
            continue;
        }
        if (i + 2 >= value.size()) throw ScramError("Invalid SCRAM username: " + value);
        const std::string code = value.substr(i, 3);
        if (code == "=2C") {
            out.push_back(',');
        } else if (code == "=3D") {
            out.push_back('=');
        } else {
            throw ScramError("Invalid SCRAM username: " + value);
        }
        i += 2;
    }
    return out;
}

std::string randomNonce() {
    unsigned char bytes[18];
    if (RAND_bytes(bytes, static_cast<int>(sizeof(bytes))) != 1) {
        throw ScramError("Cannot generate a SCRAM nonce");
    }
    static const char kAlphabet[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    std::string out;
    out.reserve(24);
    for (size_t i = 0; i < sizeof(bytes); i += 3) {
        const uint32_t chunk = (static_cast<uint32_t>(bytes[i]) << 16) |
                               (static_cast<uint32_t>(bytes[i + 1]) << 8) |
                               static_cast<uint32_t>(bytes[i + 2]);
        out.push_back(kAlphabet[(chunk >> 18) & 0x3f]);
        out.push_back(kAlphabet[(chunk >> 12) & 0x3f]);
        out.push_back(kAlphabet[(chunk >> 6) & 0x3f]);
        out.push_back(kAlphabet[chunk & 0x3f]);
    }
    return out;
}

} // namespace

std::string scramBase64(const std::string& bytes) {
    static const char kAlphabet[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    out.reserve((bytes.size() + 2) / 3 * 4);
    size_t i = 0;
    for (; i + 2 < bytes.size(); i += 3) {
        const uint32_t chunk = (static_cast<uint32_t>(static_cast<unsigned char>(bytes[i])) << 16) |
                               (static_cast<uint32_t>(static_cast<unsigned char>(bytes[i + 1])) << 8) |
                               static_cast<uint32_t>(static_cast<unsigned char>(bytes[i + 2]));
        out.push_back(kAlphabet[(chunk >> 18) & 0x3f]);
        out.push_back(kAlphabet[(chunk >> 12) & 0x3f]);
        out.push_back(kAlphabet[(chunk >> 6) & 0x3f]);
        out.push_back(kAlphabet[chunk & 0x3f]);
    }
    const size_t rest = bytes.size() - i;
    if (rest == 1) {
        const uint32_t chunk = static_cast<uint32_t>(static_cast<unsigned char>(bytes[i])) << 16;
        out.push_back(kAlphabet[(chunk >> 18) & 0x3f]);
        out.push_back(kAlphabet[(chunk >> 12) & 0x3f]);
        out.push_back('=');
        out.push_back('=');
    } else if (rest == 2) {
        const uint32_t chunk = (static_cast<uint32_t>(static_cast<unsigned char>(bytes[i])) << 16) |
                               (static_cast<uint32_t>(static_cast<unsigned char>(bytes[i + 1])) << 8);
        out.push_back(kAlphabet[(chunk >> 18) & 0x3f]);
        out.push_back(kAlphabet[(chunk >> 12) & 0x3f]);
        out.push_back(kAlphabet[(chunk >> 6) & 0x3f]);
        out.push_back('=');
    }
    return out;
}

bool scramBase64Decode(const std::string& text, std::string* out) {
    if (text.size() % 4 != 0) return false;
    auto value = [](char ch) -> int {
        if (ch >= 'A' && ch <= 'Z') return ch - 'A';
        if (ch >= 'a' && ch <= 'z') return ch - 'a' + 26;
        if (ch >= '0' && ch <= '9') return ch - '0' + 52;
        if (ch == '+') return 62;
        if (ch == '/') return 63;
        return -1;
    };
    std::string decoded;
    decoded.reserve(text.size() / 4 * 3);
    for (size_t i = 0; i < text.size(); i += 4) {
        const bool last = i + 4 == text.size();
        const int a = value(text[i]);
        const int b = value(text[i + 1]);
        if (a < 0 || b < 0) return false;
        const bool pad1 = text[i + 2] == '=';
        const bool pad2 = text[i + 3] == '=';
        if (pad1 && !pad2) return false;
        if ((pad1 || pad2) && !last) return false;
        const int c = pad1 ? 0 : value(text[i + 2]);
        const int d = pad2 ? 0 : value(text[i + 3]);
        if (c < 0 || d < 0) return false;
        const uint32_t chunk = (static_cast<uint32_t>(a) << 18) |
                               (static_cast<uint32_t>(b) << 12) |
                               (static_cast<uint32_t>(c) << 6) | static_cast<uint32_t>(d);
        decoded.push_back(static_cast<char>((chunk >> 16) & 0xff));
        if (!pad1) decoded.push_back(static_cast<char>((chunk >> 8) & 0xff));
        if (!pad2) decoded.push_back(static_cast<char>(chunk & 0xff));
    }
    out->assign(decoded);
    return true;
}

std::string scramHmac(bool sha512, const std::string& key, const std::string& message) {
    unsigned char out[EVP_MAX_MD_SIZE];
    unsigned int length = 0;
    if (HMAC(digestOf(sha512), key.data(), static_cast<int>(key.size()),
             reinterpret_cast<const unsigned char*>(message.data()), message.size(), out,
             &length) == nullptr) {
        throw ScramError("HMAC failed");
    }
    return std::string(reinterpret_cast<const char*>(out), length);
}

std::string scramHash(bool sha512, const std::string& bytes) {
    unsigned char out[EVP_MAX_MD_SIZE];
    unsigned int length = 0;
    if (EVP_Digest(bytes.data(), bytes.size(), out, &length, digestOf(sha512), nullptr) != 1) {
        throw ScramError("digest failed");
    }
    return std::string(reinterpret_cast<const char*>(out), length);
}

std::string scramPbkdf2(bool sha512, const std::string& password, const std::string& salt,
                        uint32_t iterations) {
    unsigned char out[EVP_MAX_MD_SIZE];
    const size_t length = hashLength(sha512);
    if (PKCS5_PBKDF2_HMAC(password.data(), static_cast<int>(password.size()),
                          reinterpret_cast<const unsigned char*>(salt.data()),
                          static_cast<int>(salt.size()), static_cast<int>(iterations),
                          digestOf(sha512), static_cast<int>(length), out) != 1) {
        throw ScramError("PBKDF2 failed");
    }
    return std::string(reinterpret_cast<const char*>(out), length);
}

ScramServer::ScramServer(std::string mechanism, CredentialLookup lookup, std::string serverNonce)
    : mechanism_(std::move(mechanism)), lookup_(std::move(lookup)),
      serverNonce_(std::move(serverNonce)) {
    if (mechanism_ == "SCRAM-SHA-512") {
        sha512_ = true;
    } else if (mechanism_ != "SCRAM-SHA-256") {
        throw ScramError("Unsupported SCRAM mechanism " + mechanism_);
    }
}

std::string ScramServer::step(const std::string& message) {
    switch (state_) {
    case State::ClientFirst:
        return handleClientFirst(message);
    case State::ClientFinal:
        return handleClientFinal(message);
    case State::Complete:
        break;
    }
    throw ScramError("SCRAM exchange already completed");
}

std::string ScramServer::handleClientFirst(const std::string& message) {
    // gs2-header: "n," or "y," (no channel binding), optionally followed by an
    // authorization identity "a=<saslname>,". Kafka's parser accepts only "n,"
    // and ignores "y,"; accepting "y" too is the RFC 5802 reading, while
    // "p=" (channel binding) cannot be honoured here and is refused.
    const std::string malformed = "Invalid SCRAM client first message format: " + message;
    if (message.empty()) throw ScramError(malformed);
    if (message[0] == 'p') throw ScramError("Channel binding is not supported");
    if (message.size() < 2 || (message[0] != 'n' && message[0] != 'y') || message[1] != ',') {
        throw ScramError(malformed);
    }
    size_t pos = 2;
    std::string authorizationID;
    if (message.compare(pos, 2, "a=") == 0) {
        const size_t comma = message.find(',', pos);
        if (comma == std::string::npos) throw ScramError(malformed);
        authorizationID = message.substr(pos + 2, comma - pos - 2);
        pos = comma;
    }
    if (pos >= message.size() || message[pos] != ',') throw ScramError(malformed);
    ++pos;
    gs2Header_ = message.substr(0, pos);
    clientFirstBare_ = message.substr(pos);

    const size_t afterName = clientFirstBare_.find(',');
    if (afterName == std::string::npos) throw ScramError(malformed);
    const std::string nameField = clientFirstBare_.substr(0, afterName);
    if (nameField.compare(0, 2, "n=") != 0) throw ScramError(malformed);
    const size_t afterNonce = clientFirstBare_.find(',', afterName + 1);
    const size_t nonceEnd = afterNonce == std::string::npos ? clientFirstBare_.size() : afterNonce;
    const std::string nonceField = clientFirstBare_.substr(afterName + 1, nonceEnd - afterName - 1);
    if (nonceField.compare(0, 2, "r=") != 0) throw ScramError(malformed);
    const std::string clientNonce = nonceField.substr(2);
    if (!printable(clientNonce)) throw ScramError(malformed);

    username_ = decodeSaslName(nameField.substr(2));
    if (authorizationID.empty()) {
        // No authorization identity: the client authenticates as itself.
    } else if (decodeSaslName(authorizationID) != username_) {
        throw ScramClientError(
            "Authentication failed: Client requested an authorization id that is different from "
            "username");
    }
    if (!lookup_ || !lookup_(username_, sha512_, &credential_)) {
        throw ScramError("Authentication failed: Invalid user credentials");
    }
    if (credential_.iterations < kMinIterations || credential_.iterations > 16384) {
        throw ScramError("Iterations " + std::to_string(credential_.iterations) +
                         " is outside the supported range " + std::to_string(kMinIterations) +
                         "-16384 for " + mechanism_);
    }
    if (serverNonce_.empty()) serverNonce_ = randomNonce();
    nonce_ = clientNonce + serverNonce_;
    serverFirst_ = "r=" + nonce_ + ",s=" + scramBase64(credential_.salt) +
                   ",i=" + std::to_string(credential_.iterations);
    state_ = State::ClientFinal;
    return serverFirst_;
}

std::string ScramServer::handleClientFinal(const std::string& message) {
    const std::string malformed = "Invalid SCRAM client final message format: " + message;
    // The proof is last, so splitting on ",p=" leaves the attributes that the
    // auth message has to reproduce verbatim.
    const size_t proofAt = message.rfind(",p=");
    if (proofAt == std::string::npos) throw ScramError(malformed);
    const std::string withoutProof = message.substr(0, proofAt);
    const std::string proofText = message.substr(proofAt + 3);
    if (withoutProof.compare(0, 2, "c=") != 0) throw ScramError(malformed);
    const size_t afterChannel = withoutProof.find(',');
    if (afterChannel == std::string::npos) throw ScramError(malformed);
    const std::string channel = withoutProof.substr(2, afterChannel - 2);
    if (withoutProof.compare(afterChannel + 1, 2, "r=") != 0) throw ScramError(malformed);
    const size_t afterNonceField = withoutProof.find(',', afterChannel + 1);
    const size_t nonceEnd =
        afterNonceField == std::string::npos ? withoutProof.size() : afterNonceField;
    const std::string nonce = withoutProof.substr(afterChannel + 3, nonceEnd - afterChannel - 3);

    // RFC 5802 5.1: the c= attribute must echo the gs2 header the client sent.
    // (Apache Kafka's ScramSaslServer decodes it but never compares it.)
    std::string channelBytes;
    if (!scramBase64Decode(channel, &channelBytes) || channelBytes != gs2Header_) {
        throw ScramError("Channel binding does not match the gs2 header");
    }
    if (nonce != nonce_) throw ScramError("Nonce mismatch");

    std::string proof;
    if (!scramBase64Decode(proofText, &proof) || proof.size() != hashLength(sha512_)) {
        throw ScramError("Invalid client proof");
    }
    const std::string authMessage = clientFirstBare_ + "," + serverFirst_ + "," + withoutProof;
    const std::string clientKey = scramHmac(sha512_, credential_.saltedPassword, "Client Key");
    const std::string storedKey = scramHash(sha512_, clientKey);
    const std::string clientSignature = scramHmac(sha512_, storedKey, authMessage);
    std::string recovered = proof;
    for (size_t i = 0; i < recovered.size(); ++i) {
        recovered[i] = static_cast<char>(recovered[i] ^ clientSignature[i]);
    }
    const std::string computedStoredKey = scramHash(sha512_, recovered);
    if (CRYPTO_memcmp(computedStoredKey.data(), storedKey.data(), storedKey.size()) != 0) {
        throw ScramError("Invalid client credentials");
    }
    const std::string serverKey = scramHmac(sha512_, credential_.saltedPassword, "Server Key");
    const std::string serverSignature = scramHmac(sha512_, serverKey, authMessage);
    credential_ = ScramCredential{};  // Kafka clears it as soon as the proof checks out
    state_ = State::Complete;
    return "v=" + scramBase64(serverSignature);
}

} // namespace Kafka
