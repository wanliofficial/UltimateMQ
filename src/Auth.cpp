#include "Auth.h"
#include "Topic.h"
#include <fstream>
#include <sstream>
#include <cstring>
#include <stdexcept>
#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <tuple>
#include <openssl/evp.h>

namespace MQTT {

// --- Minimal, self-contained SHA-256 (public domain style implementation) ---
namespace {
struct Sha256 {
    uint32_t state[8];
    uint64_t bitlen = 0;
    uint8_t data[64];
    size_t datalen = 0;

    static uint32_t rotr(uint32_t x, uint32_t n) { return (x >> n) | (x << (32 - n)); }

    void init() {
        state[0] = 0x6a09e667; state[1] = 0xbb67ae85; state[2] = 0x3c6ef372; state[3] = 0xa54ff53a;
        state[4] = 0x510e527f; state[5] = 0x9b05688c; state[6] = 0x1f83d9ab; state[7] = 0x5be0cd19;
        datalen = 0;
        bitlen = 0;
    }

    void transform(const uint8_t* data) {
        static const uint32_t k[64] = {
            0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
            0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
            0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
            0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
            0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
            0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
            0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
            0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2
        };
        uint32_t m[64];
        for (int i = 0, j = 0; i < 16; ++i, j += 4)
            m[i] = (data[j] << 24) | (data[j + 1] << 16) | (data[j + 2] << 8) | data[j + 3];
        for (int i = 16; i < 64; ++i) {
            uint32_t s0 = rotr(m[i - 15], 7) ^ rotr(m[i - 15], 18) ^ (m[i - 15] >> 3);
            uint32_t s1 = rotr(m[i - 2], 17) ^ rotr(m[i - 2], 19) ^ (m[i - 2] >> 10);
            m[i] = m[i - 16] + s0 + m[i - 7] + s1;
        }
        uint32_t a = state[0], b = state[1], c = state[2], d = state[3];
        uint32_t e = state[4], f = state[5], g = state[6], h = state[7];
        for (int i = 0; i < 64; ++i) {
            uint32_t S1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
            uint32_t ch = (e & f) ^ (~e & g);
            uint32_t t1 = h + S1 + ch + k[i] + m[i];
            uint32_t S0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
            uint32_t maj = (a & b) ^ (a & c) ^ (b & c);
            uint32_t t2 = S0 + maj;
            h = g; g = f; f = e; e = d + t1;
            d = c; c = b; b = a; a = t1 + t2;
        }
        state[0] += a; state[1] += b; state[2] += c; state[3] += d;
        state[4] += e; state[5] += f; state[6] += g; state[7] += h;
    }

    void update(const uint8_t* in, size_t len) {
        for (size_t i = 0; i < len; ++i) {
            data[datalen++] = in[i];
            if (datalen == 64) {
                transform(data);
                bitlen += 512;
                datalen = 0;
            }
        }
    }

    void final(uint8_t* hash) {
        size_t i = datalen;
        data[i++] = 0x80;
        if (datalen < 56) {
            while (i < 56) data[i++] = 0;
        } else {
            while (i < 64) data[i++] = 0;
            transform(data);
            memset(data, 0, 56);
        }
        bitlen += datalen * 8;
        for (int j = 0; j < 8; ++j)
            data[56 + j] = static_cast<uint8_t>(bitlen >> (56 - j * 8));
        transform(data);
        for (int j = 0; j < 8; ++j) {
            hash[j * 4] = static_cast<uint8_t>(state[j] >> 24);
            hash[j * 4 + 1] = static_cast<uint8_t>(state[j] >> 16);
            hash[j * 4 + 2] = static_cast<uint8_t>(state[j] >> 8);
            hash[j * 4 + 3] = static_cast<uint8_t>(state[j]);
        }
    }
};

std::string trim(const std::string& s) {
    size_t a = s.find_first_not_of(" \t\r\n");
    if (a == std::string::npos) return "";
    size_t b = s.find_last_not_of(" \t\r\n");
    return s.substr(a, b - a + 1);
}

//! Decode a hex string to bytes, rejecting malformed input instead of silently
//! stopping at the first bad nibble. The users file is configuration, so a
//! truncated or corrupted hash must be a load error, not a credential that
//! quietly becomes "no password".
bool decodeHexStrict(const std::string& hex, std::string& out) {
    if (hex.size() % 2 != 0) {
        return false;
    }
    out.clear();
    out.reserve(hex.size() / 2);
    for (size_t i = 0; i + 1 < hex.size(); i += 2) {
        auto nibble = [](char c) -> int {
            if (c >= '0' && c <= '9') return c - '0';
            if (c >= 'a' && c <= 'f') return c - 'a' + 10;
            if (c >= 'A' && c <= 'F') return c - 'A' + 10;
            return -1;
        };
        const int hi = nibble(hex[i]);
        const int lo = nibble(hex[i + 1]);
        if (hi < 0 || lo < 0) {
            return false;
        }
        out.push_back(static_cast<char>((hi << 4) | lo));
    }
    return true;
}

//! PBKDF2-HMAC-SHA256. Key stretching is what makes a pre-hashed password file
//! resistant to offline cracking: a single salted SHA-256 can be brute-forced
//! at billions of guesses per second on a GPU, while the iteration count here
//! costs an attacker the same work per guess.
std::string pbkdf2Sha256(const std::string& password, const std::string& salt,
                         uint32_t iterations) {
    unsigned char out[32];
    if (PKCS5_PBKDF2_HMAC(password.data(), static_cast<int>(password.size()),
                          reinterpret_cast<const unsigned char*>(salt.data()),
                          static_cast<int>(salt.size()), static_cast<int>(iterations),
                          EVP_sha256(), static_cast<int>(sizeof(out)), out) != 1) {
        // Cannot happen for valid inputs; refuse rather than compare a bogus
        // digest (an empty return never equals a stored hash).
        return std::string();
    }
    static const char* digits = "0123456789abcdef";
    std::string hex;
    hex.reserve(sizeof(out) * 2);
    for (unsigned char c : out) {
        hex.push_back(digits[c >> 4]);
        hex.push_back(digits[c & 0x0f]);
    }
    return hex;
}

//! PBKDF2 with the selected digest, returning the raw digest bytes. SCRAM needs
//! the derived key itself (SaltedPassword), not its hex form.
std::string pbkdf2Raw(const std::string& password, const std::string& salt, uint32_t iterations,
                      bool sha512) {
    unsigned char out[64];
    const int length = sha512 ? 64 : 32;
    if (PKCS5_PBKDF2_HMAC(password.data(), static_cast<int>(password.size()),
                          reinterpret_cast<const unsigned char*>(salt.data()),
                          static_cast<int>(salt.size()), static_cast<int>(iterations),
                          sha512 ? EVP_sha512() : EVP_sha256(), length, out) != 1) {
        return std::string();
    }
    return std::string(reinterpret_cast<const char*>(out), static_cast<size_t>(length));
}
} // namespace

std::string Auth::sha256(const std::string& data) {
    Sha256 ctx;
    ctx.init();
    ctx.update(reinterpret_cast<const uint8_t*>(data.data()), data.size());
    uint8_t out[32];
    ctx.final(out);
    return toHex(out, 32);
}

std::string Auth::toHex(const uint8_t* data, size_t len) {
    static const char* digits = "0123456789abcdef";
    std::string out;
    out.reserve(len * 2);
    for (size_t i = 0; i < len; ++i) {
        out.push_back(digits[data[i] >> 4]);
        out.push_back(digits[data[i] & 0x0f]);
    }
    return out;
}

std::vector<uint8_t> Auth::fromHex(const std::string& hex) {
    std::vector<uint8_t> out;
    std::string raw;
    if (!decodeHexStrict(hex, raw)) {
        return out;
    }
    out.assign(raw.begin(), raw.end());
    return out;
}

std::string Auth::hashPassword(const std::string& salt, const std::string& password) {
    return sha256(salt + password);
}

std::string Auth::pbkdf2Password(const std::string& salt, const std::string& password,
                                 uint32_t iterations) {
    return pbkdf2Sha256(password, salt, iterations);
}

bool Auth::scramIngredients(const std::string& username, bool sha512, std::string* salt,
                            uint32_t* iterations, std::string* saltedPassword) const {
    // No user database: nobody has a credential, and SCRAM (unlike PLAIN) cannot
    // succeed without one, so an open broker simply does not offer it.
    if (!authRequired_) return false;
    auto it = users_.find(username);
    if (it == users_.end()) {
        // Pay the same derivation cost as a real account so that an unknown user
        // is not distinguishable by timing; the caller still reports the generic
        // "invalid credentials" answer.
        const std::string scratch = pbkdf2Raw("", "flowmq-unknown-user", dummyIterations_, sha512);
        (void)scratch;
        return false;
    }
    const User& user = it->second;
    if (user.kind == User::Kind::SHA256) {
        // A single salted SHA-256 is a digest of salt+password, not a PBKDF2
        // SaltedPassword, so no SCRAM transcript can be derived from it.
        return false;
    }
    if (user.kind == User::Kind::PBKDF2) {
        // The stored digest *is* PBKDF2-HMAC-SHA256(password, salt, iterations),
        // i.e. exactly SaltedPassword for the SHA-256 variant. The file keeps it
        // as hex text; SCRAM needs the raw bytes, and the salt stays the hex
        // text so it matches the bytes pbkdf2Password() was given.
        if (sha512) return false;
        const std::vector<uint8_t> digest = Auth::fromHex(user.hash);
        if (digest.size() != 32) return false;
        *salt = user.salt;
        *iterations = user.iterations;
        *saltedPassword = std::string(digest.begin(), digest.end());
        return true;
    }
    // Plaintext: derive the credential with a salt that depends only on the
    // user name, so it is stable across restarts and identical on every broker
    // that shares the file. 4096 is Kafka's minimum SCRAM iteration count.
    const std::string digest = Auth::sha256("flowmq-scram:" + username);
    const std::vector<uint8_t> raw = Auth::fromHex(digest);
    *salt = std::string(raw.begin(), raw.end());
    *iterations = 4096;
    *saltedPassword = pbkdf2Raw(user.hash, *salt, *iterations, sha512);
    return true;
}

bool Auth::loadUsers(const std::string& path, std::string* error) {
    std::ifstream in(path);
    if (!in) {
        if (error) *error = "cannot open password file: " + path;
        return false;
    }
    std::map<std::string, User> loadedUsers;
    uint32_t dummyIterations = 100000;
    std::string line;
    int lineNo = 0;
    while (std::getline(in, line)) {
        ++lineNo;
        std::string trimmed = trim(line);
        if (trimmed.empty() || trimmed[0] == '#') continue;
        auto colon = trimmed.find(':');
        if (colon == std::string::npos) {
            if (error) *error = "password file line " + std::to_string(lineNo) + ": expected user:password";
            return false;
        }
        std::string user = trim(trimmed.substr(0, colon));
        std::string rest = trim(trimmed.substr(colon + 1));
        if (user.empty()) {
            if (error) *error = "password file line " + std::to_string(lineNo) + ": empty username";
            return false;
        }
        User u;
        static const std::string pbkdf2Prefix = "$pbkdf2-sha256$";
        if (rest.rfind(pbkdf2Prefix, 0) == 0) {
            // $pbkdf2-sha256$<iterations>$<salt-hex>$<hash-hex>
            std::string body = rest.substr(pbkdf2Prefix.size());
            const auto first = body.find('$');
            const auto second = first == std::string::npos ? std::string::npos
                                                          : body.find('$', first + 1);
            if (first == std::string::npos || second == std::string::npos) {
                if (error) *error = "password file line " + std::to_string(lineNo) +
                                    ": expected $pbkdf2-sha256$<iterations>$<salt-hex>$<hash-hex>";
                return false;
            }
            const std::string iterationText = body.substr(0, first);
            const std::string saltHex = body.substr(first + 1, second - first - 1);
            const std::string hashHex = trim(body.substr(second + 1));
            // Reject an unparseable or zero iteration count rather than falling
            // back to an un-stretched hash: the count is the whole point of using
            // this format.
            if (iterationText.empty() ||
                iterationText.find_first_not_of("0123456789") != std::string::npos) {
                if (error) *error = "password file line " + std::to_string(lineNo) +
                                    ": invalid PBKDF2 iteration count";
                return false;
            }
            char* end = nullptr;
            errno = 0;
            const unsigned long long iterations = std::strtoull(iterationText.c_str(), &end, 10);
            if (*end != '\0' || iterations == 0 || iterations > 100000000ull || errno == ERANGE) {
                if (error) *error = "password file line " + std::to_string(lineNo) +
                                    ": invalid PBKDF2 iteration count";
                return false;
            }
            // The salt is kept as the hex text the file carries, and
            // authenticate() derives with those exact bytes, so tooling that
            // computes pbkdf2Password("<salt-hex>", ...) from the file matches.
            // Validate it is well-formed hex all the same, so a typo cannot turn
            // into a silently different salt.
            std::string ignoredSaltBytes;
            if (saltHex.empty() || !decodeHexStrict(saltHex, ignoredSaltBytes)) {
                if (error) *error = "password file line " + std::to_string(lineNo) +
                                    ": malformed hex in $pbkdf2-sha256$ salt";
                return false;
            }
            u.salt = saltHex;
            // Keep the digest as canonical lowercase hex so it compares directly
            // against the hex candidate that authenticate() derives.
            std::string rawHash;
            if (!decodeHexStrict(hashHex, rawHash) || rawHash.size() != 32) {
                if (error) *error = "password file line " + std::to_string(lineNo) +
                                    ": malformed hex in $pbkdf2-sha256$ hash";
                return false;
            }
            u.hash = toHex(reinterpret_cast<const uint8_t *>(rawHash.data()), rawHash.size());
            u.iterations = static_cast<uint32_t>(iterations);
            dummyIterations = std::max(dummyIterations, u.iterations);
            u.kind = User::Kind::PBKDF2;
        } else if (rest.rfind("$sha256$", 0) == 0) {
            std::string body = rest.substr(std::string("$sha256$").size());
            auto sep = body.find(':');
            if (sep == std::string::npos) {
                if (error) *error = "password file line " + std::to_string(lineNo) + ": bad $sha256$ entry";
                return false;
            }
            // The salt is used as raw text by the legacy scheme, so keep it
            // verbatim; only the digest is hex, and a malformed digest is a load
            // error rather than an account whose password never matches.
            u.salt = body.substr(0, sep);
            const std::string hashHex = trim(body.substr(sep + 1));
            std::string rawHash;
            if (!decodeHexStrict(hashHex, rawHash) || rawHash.size() != 32) {
                if (error) *error = "password file line " + std::to_string(lineNo) +
                                    ": malformed hex in $sha256$ entry";
                return false;
            }
            // Canonical lowercase hex, so authenticate()'s hex candidate compares
            // directly (and an upper-case file still matches).
            u.hash = toHex(reinterpret_cast<const uint8_t *>(rawHash.data()), rawHash.size());
            u.kind = User::Kind::SHA256;
        } else {
            u.salt.clear();
            u.hash = rest;
            u.kind = User::Kind::PLAINTEXT;
        }
        loadedUsers[user] = std::move(u);
    }
    if (in.bad()) {
        if (error) *error = "cannot read password file: " + path;
        return false;
    }
    users_ = std::move(loadedUsers);
    dummyIterations_ = dummyIterations;
    authRequired_ = true;
    return true;
}

bool Auth::loadAcl(const std::string& path, std::string* error) {
    std::ifstream in(path);
    if (!in) {
        if (error) *error = "cannot open acl file: " + path;
        return false;
    }
    std::map<std::string, std::vector<std::pair<std::string, bool>>> loadedAcl;
    std::map<std::string, std::vector<std::pair<std::string, KafkaOperation>>> loadedKafkaAcl;
    bool loadedKafkaAclEnabled = false;
    std::string line;
    int lineNo = 0;
    while (std::getline(in, line)) {
        ++lineNo;
        std::string trimmed = trim(line);
        if (trimmed.empty() || trimmed[0] == '#') continue;
        std::stringstream ss(trimmed);
        std::string user, action, resource;
        if (!std::getline(ss, user, ',') || !std::getline(ss, action, ',') || !std::getline(ss, resource)) {
            if (error) *error = "acl file line " + std::to_string(lineNo) + ": expected user,action,resource";
            return false;
        }
        user = trim(user);
        action = trim(action);
        resource = trim(resource);
        if (user.empty() || resource.empty()) {
            if (error) *error = "acl file line " + std::to_string(lineNo) + ": empty user or resource";
            return false;
        }
        if (action == "read" || action == "write") {
            loadedAcl[user].emplace_back(resource, action == "write");
            continue;
        }
        std::optional<KafkaOperation> operation;
        if (action == "group-read") operation = KafkaOperation::GROUP_READ;
        else if (action == "group-write") operation = KafkaOperation::GROUP_WRITE;
        else if (action == "group-describe") operation = KafkaOperation::GROUP_DESCRIBE;
        else if (action == "group-delete") operation = KafkaOperation::GROUP_DELETE;
        else if (action == "txn-id-write") operation = KafkaOperation::TRANSACTIONAL_ID_WRITE;
        else if (action == "txn-id-describe") operation = KafkaOperation::TRANSACTIONAL_ID_DESCRIBE;
        else if (action == "cluster-admin" || action == "cluster-describe") {
            if (resource != "cluster") {
                if (error) *error = "acl file line " + std::to_string(lineNo) + ": cluster resource must be cluster";
                return false;
            }
            operation = action == "cluster-admin" ? KafkaOperation::CLUSTER_ADMIN
                                                 : KafkaOperation::CLUSTER_DESCRIBE;
        } else {
            if (error) *error = "acl file line " + std::to_string(lineNo) + ": unsupported action " + action;
            return false;
        }
        loadedKafkaAcl[user].emplace_back(resource, *operation);
        loadedKafkaAclEnabled = true;
    }
    if (in.bad()) {
        if (error) *error = "cannot read acl file: " + path;
        return false;
    }
    acl_ = std::move(loadedAcl);
    kafkaAcl_ = std::move(loadedKafkaAcl);
    // Keep explicit-empty MQTT ACLs deny-all without enabling them for Kafka-only files.
    aclEnabled_ = !acl_.empty() || kafkaAcl_.empty();
    kafkaAclEnabled_ = loadedKafkaAclEnabled;
    return true;
}

bool Auth::authenticate(const std::string& username, const std::string& password) const {
    if (!authRequired_) {
        // No user database configured: open broker, everyone is allowed
        return true;
    }
    auto it = users_.find(username);
    if (it == users_.end()) {
        // Match the cost of the strongest configured PBKDF2 account instead of
        // returning immediately, so an unknown username is distinguishable by
        // more than the absence of a map lookup (CWE-208).
        pbkdf2Sha256(password, "flowmq-unknown-user", dummyIterations_);
        return false;
    }
    const User& u = it->second;
    std::string candidate;
    switch (u.kind) {
    case User::Kind::PLAINTEXT:
        candidate = password;
        break;
    case User::Kind::SHA256:
        // Legacy scheme: a single salted SHA-256. Kept so existing password
        // files keep working; new credentials should use $pbkdf2-sha256$.
        candidate = hashPassword(u.salt, password);
        break;
    case User::Kind::PBKDF2:
        // Stretch the candidate with the same salt and iteration count the file
        // records, so an attacker with the file pays the same per-guess cost.
        candidate = pbkdf2Sha256(password, u.salt, u.iterations);
        break;
    }
    // Constant-time comparison: run the XOR over the common prefix and fold the
    // length mismatch into the accumulator instead of returning early, so the
    // response time does not reveal which stored hash (and therefore which
    // account) the caller hit (CWE-208).
    const size_t common = std::min(candidate.size(), u.hash.size());
    unsigned diff = (candidate.size() == u.hash.size()) ? 0u : 1u;
    for (size_t i = 0; i < common; ++i) {
        diff |= static_cast<unsigned>(candidate[i]) ^ static_cast<unsigned>(u.hash[i]);
    }
    return diff == 0;
}

bool Auth::checkAcl(const std::string& username, const std::string& topic, bool write) const {
    // Check the specific user first, then the wildcard "*" entry, if any
    for (const std::string& key : {username, std::string("*")}) {
        auto it = acl_.find(key);
        if (it == acl_.end()) continue;
        for (const auto& [filter, canWrite] : it->second) {
            if (canWrite != write) continue;
            if (Topic::match(topic, filter)) {
                return true;
            }
        }
    }
    return false;
}

bool Auth::isForbidden(const std::string& username, const std::string& topic, bool write) const {
    if (!aclEnabled_) {
        return false;
    }
    return !checkAcl(username, topic, write);
}

namespace {
//! Deterministic order for ACL listings, so DescribeAcls pages/serializations
//! are stable across calls (Kafka itself returns a HashSet in arbitrary order).
bool aclBindingLess(const Auth::AclBinding& a, const Auth::AclBinding& b) {
    return std::tie(a.resourceType, a.resourceName, a.patternType, a.principal, a.host,
                    a.operation, a.permissionType) <
           std::tie(b.resourceType, b.resourceName, b.patternType, b.principal, b.host,
                    b.operation, b.permissionType);
}
} // namespace

bool Auth::legacyKafkaGrant(const std::string& username, const std::string& resource,
                            KafkaOperation operation) const {
    if (!kafkaAclEnabled_) return false;
    for (const std::string& key : {username, std::string("*")}) {
        auto found = kafkaAcl_.find(key);
        if (found == kafkaAcl_.end()) continue;
        for (const auto& rule : found->second) {
            if (rule.second != operation) continue;
            const std::string& pattern = rule.first;
            if (pattern == "*" || pattern == resource ||
                (pattern.back() == '*' &&
                 resource.compare(0, pattern.size() - 1, pattern, 0, pattern.size() - 1) == 0)) {
                return true;
            }
        }
    }
    return false;
}

bool Auth::isKafkaForbidden(const std::string& username, const std::string& resource,
                            KafkaOperation operation) const {
    // Legacy file rules are evaluated first: an explicit grant is honoured even
    // after the ACL binding store has been populated.
    if (legacyKafkaGrant(username, resource, operation)) return false;

    // Kafka ACL bindings use their own resource types and operation codes.
    int8_t resourceType = RESOURCE_UNKNOWN;
    std::string resourceName = resource;
    int8_t operationCode = ACL_OPERATION_UNKNOWN;
    switch (operation) {
    case KafkaOperation::GROUP_READ:
    case KafkaOperation::GROUP_WRITE:
        // Kafka gates group membership and offset commits on the group READ
        // permission; there is no distinct group WRITE operation.
        resourceType = RESOURCE_GROUP;
        operationCode = ACL_READ;
        break;
    case KafkaOperation::GROUP_DESCRIBE:
        resourceType = RESOURCE_GROUP;
        operationCode = ACL_DESCRIBE;
        break;
    case KafkaOperation::GROUP_DELETE:
        resourceType = RESOURCE_GROUP;
        operationCode = ACL_DELETE;
        break;
    case KafkaOperation::TRANSACTIONAL_ID_WRITE:
        resourceType = RESOURCE_TRANSACTIONAL_ID;
        operationCode = ACL_WRITE;
        break;
    case KafkaOperation::TRANSACTIONAL_ID_DESCRIBE:
        resourceType = RESOURCE_TRANSACTIONAL_ID;
        operationCode = ACL_DESCRIBE;
        break;
    case KafkaOperation::CLUSTER_ADMIN:
    case KafkaOperation::CLUSTER_DESCRIBE:
    case KafkaOperation::CLUSTER_ACTION:
        // Kafka names the cluster resource "kafka-cluster"; the legacy file
        // rules above keep using the shorter "cluster".
        resourceType = RESOURCE_CLUSTER;
        resourceName = "kafka-cluster";
        operationCode = operation == KafkaOperation::CLUSTER_ADMIN ? ACL_ALTER
                        : operation == KafkaOperation::CLUSTER_ACTION ? ACL_CLUSTER_ACTION
                                                                      : ACL_DESCRIBE;
        break;
    }
    switch (evaluateAclBindings(username, resourceType, resourceName, operationCode)) {
    case AclDecision::Allowed:
        return false;
    case AclDecision::Forbidden:
        return true;
    case AclDecision::NoOpinion:
        break;
    }
    // No binding mentions this resource, so fall back to the legacy file gate.
    return kafkaAclEnabled_;
}

bool Auth::kafkaResourceAllowed(const std::string& username, int8_t resourceType,
                                const std::string& resourceName, int8_t operation,
                                const std::string& legacyName) const {
    // Legacy grants are honoured first, exactly as isKafkaForbidden() does.
    if (resourceType == RESOURCE_TOPIC) {
        // A legacy read or write grant also implies DESCRIBE, matching Kafka's
        // AclAuthorizer inheritance. CREATE has no legacy equivalent.
        if (operation == ACL_READ && checkAcl(username, legacyName, false)) return true;
        if (operation == ACL_WRITE && checkAcl(username, legacyName, true)) return true;
        if (operation == ACL_DESCRIBE &&
            (checkAcl(username, legacyName, false) || checkAcl(username, legacyName, true))) {
            return true;
        }
    } else {
        switch (resourceType) {
        case RESOURCE_GROUP:
            // The file distinguishes group-read from group-write, but a Kafka
            // binding only has READ, so either grant satisfies it.
            if (operation == ACL_READ &&
                (legacyKafkaGrant(username, legacyName, KafkaOperation::GROUP_READ) ||
                 legacyKafkaGrant(username, legacyName, KafkaOperation::GROUP_WRITE))) {
                return true;
            }
            if (operation == ACL_DESCRIBE &&
                legacyKafkaGrant(username, legacyName, KafkaOperation::GROUP_DESCRIBE)) {
                return true;
            }
            if (operation == ACL_DELETE &&
                legacyKafkaGrant(username, legacyName, KafkaOperation::GROUP_DELETE)) {
                return true;
            }
            break;
        case RESOURCE_TRANSACTIONAL_ID:
            if (operation == ACL_WRITE &&
                legacyKafkaGrant(username, legacyName, KafkaOperation::TRANSACTIONAL_ID_WRITE)) {
                return true;
            }
            if (operation == ACL_DESCRIBE &&
                legacyKafkaGrant(username, legacyName, KafkaOperation::TRANSACTIONAL_ID_DESCRIBE)) {
                return true;
            }
            break;
        case RESOURCE_CLUSTER:
            if (operation == ACL_ALTER &&
                legacyKafkaGrant(username, legacyName, KafkaOperation::CLUSTER_ADMIN)) {
                return true;
            }
            if (operation == ACL_DESCRIBE &&
                legacyKafkaGrant(username, legacyName, KafkaOperation::CLUSTER_DESCRIBE)) {
                return true;
            }
            break;
        default:
            break;
        }
    }

    switch (evaluateAclBindings(username, resourceType, resourceName, operation)) {
    case AclDecision::Allowed:
        return true;
    case AclDecision::Forbidden:
        return false;
    case AclDecision::NoOpinion:
        break;
    }
    // No binding mentions the resource: same fallback isKafkaForbidden uses.
    return !(resourceType == RESOURCE_TOPIC ? aclEnabled_ : kafkaAclEnabled_);
}

bool Auth::isKafkaTopicForbidden(const std::string& username, const std::string& topic,
                                 KafkaTopicOperation operation) const {
    int8_t operationCode = ACL_OPERATION_UNKNOWN;
    switch (operation) {
    case KafkaTopicOperation::READ: operationCode = ACL_READ; break;
    case KafkaTopicOperation::WRITE: operationCode = ACL_WRITE; break;
    case KafkaTopicOperation::DESCRIBE: operationCode = ACL_DESCRIBE; break;
    case KafkaTopicOperation::CREATE: operationCode = ACL_CREATE; break;
    case KafkaTopicOperation::DELETE: operationCode = ACL_DELETE; break;
    }
    return !kafkaResourceAllowed(username, RESOURCE_TOPIC, topic, operationCode, topic);
}

//! AclEntry.supportedOperations(resourceType). Apache returns a Set; the bit
//! order does not matter, so this stays a sorted vector for determinism.
namespace {
const std::vector<int8_t>& supportedAclOperations(int8_t resourceType) {
    static const std::vector<int8_t> topic = {
        Auth::ACL_READ, Auth::ACL_WRITE, Auth::ACL_CREATE, Auth::ACL_DESCRIBE,
        Auth::ACL_DELETE, Auth::ACL_ALTER, Auth::ACL_DESCRIBE_CONFIGS,
        Auth::ACL_ALTER_CONFIGS};
    static const std::vector<int8_t> group = {
        Auth::ACL_READ, Auth::ACL_DESCRIBE, Auth::ACL_DELETE};
    static const std::vector<int8_t> cluster = {
        Auth::ACL_CREATE, Auth::ACL_CLUSTER_ACTION, Auth::ACL_DESCRIBE_CONFIGS,
        Auth::ACL_ALTER_CONFIGS, Auth::ACL_IDEMPOTENT_WRITE, Auth::ACL_ALTER,
        Auth::ACL_DESCRIBE};
    static const std::vector<int8_t> transactionalId = {Auth::ACL_DESCRIBE, Auth::ACL_WRITE};
    static const std::vector<int8_t> delegationToken = {Auth::ACL_DESCRIBE};
    static const std::vector<int8_t> user = {Auth::ACL_CREATE_TOKENS, Auth::ACL_DESCRIBE_TOKENS};
    switch (resourceType) {
    case Auth::RESOURCE_TOPIC: return topic;
    case Auth::RESOURCE_GROUP: return group;
    case Auth::RESOURCE_CLUSTER: return cluster;
    case Auth::RESOURCE_TRANSACTIONAL_ID: return transactionalId;
    case Auth::RESOURCE_DELEGATION_TOKEN: return delegationToken;
    case Auth::RESOURCE_USER: return user;
    default: break;
    }
    static const std::vector<int8_t> none;
    return none;
}
} // namespace

int32_t Auth::kafkaAuthorizedOperations(const std::string& username, int8_t resourceType,
                                        const std::string& resourceName) const {
    int32_t operations = 0;
    // The legacy file spells the cluster resource "cluster", while a binding
    // (and the Metadata response) calls it "kafka-cluster".
    const std::string legacyName = resourceType == RESOURCE_CLUSTER ? "cluster" : resourceName;
    for (int8_t operation : supportedAclOperations(resourceType)) {
        if (kafkaResourceAllowed(username, resourceType, resourceName, operation, legacyName)) {
            operations |= (1 << operation);
        }
    }
    return operations;
}

int32_t Auth::allAclOperations(int8_t resourceType) {
    int32_t operations = 0;
    for (int8_t operation : supportedAclOperations(resourceType)) operations |= (1 << operation);
    return operations;
}

namespace {
//! AclAuthorizer#allowAclExists: an ALLOW on READ/WRITE/DELETE/ALTER also
//! permits DESCRIBE, and ALTER_CONFIGS permits DESCRIBE_CONFIGS. Kafka applies
//! this only to ALLOW entries; a DENY matches its operation exactly.
bool aclAllowImplies(int8_t granted, int8_t requested) {
    if (requested == Auth::ACL_DESCRIBE) {
        return granted == Auth::ACL_READ || granted == Auth::ACL_WRITE ||
               granted == Auth::ACL_DELETE || granted == Auth::ACL_ALTER;
    }
    if (requested == Auth::ACL_DESCRIBE_CONFIGS) return granted == Auth::ACL_ALTER_CONFIGS;
    return false;
}
} // namespace

bool Auth::AclBinding::operator==(const AclBinding& other) const {
    return resourceType == other.resourceType && resourceName == other.resourceName &&
           patternType == other.patternType && principal == other.principal &&
           host == other.host && operation == other.operation &&
           permissionType == other.permissionType;
}

bool Auth::bindingNameMatches(int8_t patternType, const std::string& pattern,
                              const std::string& name) {
    if (patternType == PATTERN_PREFIXED) {
        return name.size() >= pattern.size() && name.compare(0, pattern.size(), pattern) == 0;
    }
    return name == pattern;
}

bool Auth::bindingPrincipalMatches(const std::string& principal, const std::string& username) {
    if (principal == "*" || principal == "User:*") return true;
    return principal == "User:" + username;
}

//! Kafka's ResourcePatternFilter.matches (clients: ResourcePatternFilter.java).
//! A null (empty) filter field is a wildcard; MATCH resolves the filter name
//! against the binding's own pattern type, so it finds both a literal binding
//! and a prefixed binding that covers the name.
bool Auth::filterMatchesBinding(const AclFilter& filter, const AclBinding& binding) {
    if (filter.resourceType != RESOURCE_ANY && filter.resourceType != binding.resourceType) {
        return false;
    }
    if (filter.patternType != PATTERN_ANY && filter.patternType != PATTERN_MATCH &&
        filter.patternType != binding.patternType) {
        return false;
    }
    if (!filter.resourceName.empty()) {
        if (filter.patternType == PATTERN_ANY || filter.patternType == binding.patternType) {
            if (filter.resourceName != binding.resourceName) return false;
        } else {
            switch (binding.patternType) {
            case PATTERN_LITERAL:
                if (filter.resourceName != binding.resourceName && binding.resourceName != "*") {
                    return false;
                }
                break;
            case PATTERN_PREFIXED:
                if (!bindingNameMatches(PATTERN_PREFIXED, binding.resourceName,
                                        filter.resourceName)) {
                    return false;
                }
                break;
            default:
                return false;
            }
        }
    }
    if (!filter.principal.empty() && filter.principal != binding.principal) return false;
    if (!filter.host.empty() && filter.host != binding.host) return false;
    if (filter.operation != ACL_ANY && filter.operation != binding.operation) return false;
    if (filter.permissionType != PERMISSION_ANY && filter.permissionType != binding.permissionType) {
        return false;
    }
    return true;
}

Auth::AclDecision Auth::evaluateAclBindings(const std::string& username, int8_t resourceType,
                                            const std::string& resourceName,
                                            int8_t operation) const {
    std::lock_guard<std::mutex> lock(aclMutex_);
    if (aclBindings_.empty()) return AclDecision::NoOpinion;
    bool resourceSeen = false;
    bool allowed = false;
    bool denied = false;
    for (const AclBinding& binding : aclBindings_) {
        if (binding.resourceType != resourceType) continue;
        if (!bindingNameMatches(binding.patternType, binding.resourceName, resourceName)) continue;
        resourceSeen = true;
        if (!bindingPrincipalMatches(binding.principal, username)) continue;
        // Host-specific rules never match: the broker does not thread the peer
        // address into authorization, so only the "*" wildcard is effective.
        if (binding.host != "*") continue;
        // AclAuthorizer#allowAclExists: an ALLOW on READ/WRITE/DELETE/ALTER also
        // permits DESCRIBE, and ALTER_CONFIGS permits DESCRIBE_CONFIGS. DENY is
        // always exact, so a DENY on DESCRIBE does not withhold READ.
        const bool matches =
            binding.operation == ACL_ALL || binding.operation == operation ||
            (binding.permissionType == PERMISSION_ALLOW &&
             aclAllowImplies(binding.operation, operation));
        if (!matches) continue;
        if (binding.permissionType == PERMISSION_DENY) {
            denied = true;
        } else if (binding.permissionType == PERMISSION_ALLOW) {
            allowed = true;
        }
    }
    if (!resourceSeen) return AclDecision::NoOpinion;
    // Kafka's rule: an explicit DENY always wins over an ALLOW.
    if (denied) return AclDecision::Forbidden;
    if (allowed) return AclDecision::Allowed;
    return AclDecision::Forbidden;
}

std::string Auth::validateAclBinding(const AclBinding& binding) {
    switch (binding.resourceType) {
    case RESOURCE_TOPIC:
    case RESOURCE_GROUP:
    case RESOURCE_CLUSTER:
    case RESOURCE_TRANSACTIONAL_ID:
    case RESOURCE_DELEGATION_TOKEN:
    case RESOURCE_USER:
        break;
    default:
        return "Invalid resource type " + std::to_string(binding.resourceType);
    }
    if (binding.resourceName.empty()) return "Invalid empty resource name";
    if (binding.resourceType == RESOURCE_CLUSTER && binding.resourceName != "kafka-cluster") {
        return "The only valid name for the CLUSTER resource is kafka-cluster";
    }
    if (binding.patternType != PATTERN_LITERAL && binding.patternType != PATTERN_PREFIXED) {
        return "Invalid pattern type " + std::to_string(binding.patternType);
    }
    if (binding.principal.empty()) return "Invalid empty principal";
    if (binding.host.empty()) return "Invalid empty host";
    if (binding.operation == ACL_OPERATION_UNKNOWN || binding.operation == ACL_ANY ||
        binding.operation > ACL_DESCRIBE_TOKENS) {
        return "Invalid operation " + std::to_string(binding.operation);
    }
    if (binding.permissionType != PERMISSION_DENY && binding.permissionType != PERMISSION_ALLOW) {
        return "Invalid permission type " + std::to_string(binding.permissionType);
    }
    return {};
}

std::vector<Auth::AclBinding> Auth::describeAcls(const AclFilter& filter) const {
    std::lock_guard<std::mutex> lock(aclMutex_);
    std::vector<AclBinding> result;
    for (const AclBinding& binding : aclBindings_) {
        if (filterMatchesBinding(filter, binding)) result.push_back(binding);
    }
    std::sort(result.begin(), result.end(), aclBindingLess);
    return result;
}

bool Auth::createAcls(const std::vector<AclBinding>& bindings) {
    std::lock_guard<std::mutex> lock(aclMutex_);
    bool changed = false;
    for (const AclBinding& binding : bindings) {
        const bool exists = std::find(aclBindings_.begin(), aclBindings_.end(), binding) !=
                            aclBindings_.end();
        if (!exists) {
            aclBindings_.push_back(binding);
            changed = true;
        }
    }
    return changed;
}

std::vector<Auth::AclDeleteResult> Auth::deleteAcls(const std::vector<AclFilter>& filters) {
    std::lock_guard<std::mutex> lock(aclMutex_);
    std::vector<AclDeleteResult> results;
    results.reserve(filters.size());
    for (const AclFilter& filter : filters) {
        AclDeleteResult result;
        aclBindings_.erase(
            std::remove_if(aclBindings_.begin(), aclBindings_.end(),
                           [&](const AclBinding& binding) {
                               if (!filterMatchesBinding(filter, binding)) return false;
                               result.matched.push_back(binding);
                               return true;
                           }),
            aclBindings_.end());
        std::sort(result.matched.begin(), result.matched.end(), aclBindingLess);
        results.push_back(std::move(result));
    }
    return results;
}

std::vector<Auth::AclBinding> Auth::aclBindings() const {
    std::lock_guard<std::mutex> lock(aclMutex_);
    return aclBindings_;
}

void Auth::setAclBindings(std::vector<AclBinding> bindings) {
    std::lock_guard<std::mutex> lock(aclMutex_);
    aclBindings_ = std::move(bindings);
}

bool Auth::isForbiddenSubscribe(const std::string& username, const std::string& filter) const {
    if (!aclEnabled_) {
        return false;
    }
    // Authorise a shared subscription by its real filter: "$share/group/" is
    // routing metadata, and an ACL rule names a topic, never that prefix.
    const std::string realFilter =
        Topic::isShared(filter) ? Topic::splitShared(filter).second : filter;
    for (const std::string& key : {username, std::string("*")}) {
        auto it = acl_.find(key);
        if (it == acl_.end()) continue;
        for (const auto& [rule, canWrite] : it->second) {
            if (canWrite) continue;
            // The subscription is useful when it can match at least one topic
            // the rule grants. Delivering anything else stays denied per
            // message in isForbidden(), so a broad filter cannot leak.
            if (Topic::filtersOverlap(realFilter, rule)) {
                return false;
            }
        }
    }
    return true;
}

} // namespace MQTT
