#ifndef AUTH_H
#define AUTH_H
#pragma once

#include <map>
#include <string>
#include <cstdint>
#include <mutex>
#include <vector>
#include <utility>
#include <optional>
#include "MQTT.h"

namespace MQTT {

/*!
 * Authentication and access control for the broker.
 *
 * Loaded once at startup from optional files (users and ACL rules), then
 * treated as immutable: authenticate()/canPublish()/canRead() are pure
 * const functions over the loaded data, so they are safe to call concurrently
 * without any locking. Parsing/loading is the only phase that touches the
 * internal maps, and it happens before the broker starts serving clients.
 *
 * File formats (both optional; both UTF-8, "#" starts a comment):
 *
 *   Users file (FLOWMQ_PASSWORD_FILE):
 *       user:password
 *       user2:$sha256$<salt-text>:<hash-hex>          -- legacy: single SHA-256
 *       user3:$pbkdf2-sha256$<iterations>$<salt-hex>$<hash-hex>  -- preferred
 *   A pre-hashed password is never compared in plaintext; instead the given
 *   password is derived with the same salt (and iteration count) and the
 *   digests compared. For $pbkdf2-sha256$, the <salt-hex> column is passed to
 *   pbkdf2Password() as the salt string exactly as written (its hex text), so
 *   tooling that hashes from the file reproduces the stored digest. PBKDF2
 *   stretches the derivation, so a leaked password file resists offline
 *   cracking far better than the single SHA-256 scheme, which is retained only
 *   so existing files keep working.
 *
 *   ACL file (FLOWMQ_ACL_FILE):
 *       user,read,<topic-filter>                 -- may appear multiple times
 *       user,write,<topic-filter>
 *   An explicitly configured empty ACL file enables enforcement and grants
 *   nothing. With no ACL file configured, every authenticated user may access
 *   every topic. A rule with the special user "*" applies to everyone.
 *
 * If no user file is configured, authentication is disabled and every client
 * is treated as an anonymous super-user (matches the historical open-broker
 * behaviour, so this stays backward compatible unless explicitly configured).
 * An explicitly configured empty users file enables authentication and accepts
 * no credentials.
 */
class Auth {
public:
    enum class Result {
        Allowed,
        BadCredentials,
        NotAuthorized
    };

    //! Parse the users file. A successfully loaded file enables authentication,
    //! even when it contains no users (in which case every login is rejected).
    bool loadUsers(const std::string& path, std::string* error = nullptr);
    //! Parse the ACL file. A successfully loaded file enables enforcement, even
    //! when it contains no rules (in which case every topic access is denied).
    bool loadAcl(const std::string& path, std::string* error = nullptr);

    bool authRequired() const { return authRequired_; }
    bool aclEnabled() const { return aclEnabled_; }

    //! Verify a username/password pair. Always returns true when no users were
    //! configured (auth disabled).
    bool authenticate(const std::string& username, const std::string& password) const;

    //! True when ACL enforcement is on and the user has no rule granting the
    //! requested access. When ACL enforcement is off, this is always false.
    bool isForbidden(const std::string& username, const std::string& topic, bool write) const;

    //! True when a SUBSCRIBE for \p filter must be refused. A filter is granted
    //! when it can match at least one topic a read rule grants; anything it
    //! matches beyond that is still withheld per message by isForbidden(). A
    //! shared subscription is judged by its real filter, since the
    //! "$share/group/" prefix is routing metadata and not part of the topic.
    bool isForbiddenSubscribe(const std::string& username, const std::string& filter) const;

    enum class KafkaOperation {
        GROUP_READ, GROUP_WRITE, GROUP_DESCRIBE, GROUP_DELETE,
        TRANSACTIONAL_ID_WRITE, TRANSACTIONAL_ID_DESCRIBE, CLUSTER_ADMIN,
        CLUSTER_DESCRIBE,
        //! CLUSTER_ACTION gates the broker-to-broker transaction requests
        //! (KIP-890 AddPartitionsToTxn v4+), exactly like KafkaApis'
        //! authorizeClusterOperation(CLUSTER_ACTION).
        CLUSTER_ACTION
    };
    bool isKafkaForbidden(const std::string& username, const std::string& resource,
                          KafkaOperation operation) const;

    //! The topic operations the broker gates on. Metadata is gated on DESCRIBE,
    //! fetch on READ, produce on WRITE, auto-creation on CREATE and DeleteRecords
    //! on DELETE, exactly as KafkaApis maps them onto AclOperation.
    enum class KafkaTopicOperation { READ, WRITE, DESCRIBE, CREATE, DELETE };

    //! True when a Kafka *topic* operation is forbidden. This is the Kafka
    //! counterpart of isForbidden(): the legacy MQTT-style topic rules and the
    //! Kafka ACL bindings both apply, and a DENY binding vetoes a legacy grant.
    bool isKafkaTopicForbidden(const std::string& username, const std::string& topic,
                               KafkaTopicOperation operation) const;

    //! The KIP-430 authorized-operations bitfield for one resource: every
    //! operation in AclEntry.supportedOperations(resourceType) that the caller
    //! may perform, encoded as `1 << AclOperation.code`. Kafka's AuthHelper
    //! returns the same field for Metadata/DescribeCluster.
    int32_t kafkaAuthorizedOperations(const std::string& username, int8_t resourceType,
                                      const std::string& resourceName) const;

    // ---- Kafka ACL bindings (APIs 29/30/31) --------------------------------
    //
    // Apache's authorizer stores (resource, principal, host, operation,
    // permission) tuples. The numeric values below are Kafka's wire enums, so
    // they can be used directly when encoding DescribeAcls/CreateAcls responses.
    enum ResourceType : int8_t {
        RESOURCE_UNKNOWN = 0, RESOURCE_ANY = 1, RESOURCE_TOPIC = 2, RESOURCE_GROUP = 3,
        RESOURCE_CLUSTER = 4, RESOURCE_TRANSACTIONAL_ID = 5, RESOURCE_DELEGATION_TOKEN = 6,
        RESOURCE_USER = 7
    };
    enum AclOperation : int8_t {
        ACL_OPERATION_UNKNOWN = 0, ACL_ANY = 1, ACL_ALL = 2, ACL_READ = 3, ACL_WRITE = 4,
        ACL_CREATE = 5, ACL_DELETE = 6, ACL_ALTER = 7, ACL_DESCRIBE = 8,
        ACL_CLUSTER_ACTION = 9, ACL_DESCRIBE_CONFIGS = 10, ACL_ALTER_CONFIGS = 11,
        ACL_IDEMPOTENT_WRITE = 12, ACL_CREATE_TOKENS = 13, ACL_DESCRIBE_TOKENS = 14
    };
    enum PatternType : int8_t {
        PATTERN_UNKNOWN = 0, PATTERN_ANY = 1, PATTERN_MATCH = 2, PATTERN_LITERAL = 3,
        PATTERN_PREFIXED = 4
    };
    enum PermissionType : int8_t {
        PERMISSION_UNKNOWN = 0, PERMISSION_ANY = 1, PERMISSION_DENY = 2, PERMISSION_ALLOW = 3
    };

    struct AclBinding {
        int8_t resourceType = RESOURCE_UNKNOWN;
        std::string resourceName;
        int8_t patternType = PATTERN_LITERAL;
        std::string principal;      // "User:alice", "User:*" is a wildcard at auth time
        std::string host = "*";
        int8_t operation = ACL_OPERATION_UNKNOWN;
        int8_t permissionType = PERMISSION_ALLOW;
        bool operator==(const AclBinding& other) const;
    };

    //! DescribeAcls / DeleteAcls filter. An empty string (or ANY enum) is a
    //! wildcard; \c patternType may be MATCH to match the binding's own pattern.
    struct AclFilter {
        int8_t resourceType = RESOURCE_ANY;
        std::string resourceName;
        int8_t patternType = PATTERN_ANY;
        std::string principal;
        std::string host;
        int8_t operation = ACL_ANY;
        int8_t permissionType = PERMISSION_ANY;
    };

    struct AclDeleteResult {
        int16_t error = 0;
        std::vector<AclBinding> matched;
    };

    //! Validate a create request the way Kafka's AclBinding constructor does.
    //! Returns an empty string when valid, otherwise the INVALID_REQUEST text.
    static std::string validateAclBinding(const AclBinding& binding);

    //! AclEntry.supportedOperations(resourceType), as a bitfield. Used when no
    //! auth store is attached at all (Kafka returns every supported operation
    //! when no authorizer is configured).
    static int32_t allAclOperations(int8_t resourceType);

    std::vector<AclBinding> describeAcls(const AclFilter& filter) const;
    //! Append bindings that are not already present (create is idempotent, so a
    //! duplicate is a silent no-op). Returns true when the store changed.
    bool createAcls(const std::vector<AclBinding>& bindings);
    std::vector<AclDeleteResult> deleteAcls(const std::vector<AclFilter>& filters);

    //! Whole store, in insertion order. Used by the broker snapshot.
    std::vector<AclBinding> aclBindings() const;
    void setAclBindings(std::vector<AclBinding> bindings);

    //! Resolve the reason code to send back for a failed authenticate() call
    static ReasonCode badCredentialsReason() { return ReasonCode::BAD_USERNAME_OR_PASSWORD; }
    //! Resolve the reason code to send back for a denied ACL check
    static ReasonCode notAuthorizedReason() { return ReasonCode::NOT_AUTHORIZED; }

    //! Hash a password with the given salt (hex) using SHA-256. Exposed so
    //! tests and tooling can pre-compute the values expected by loadUsers().
    //! This is the legacy scheme: it is a single unsalted-costly digest, so
    //! prefer pbkdf2Password() for new credentials.
    static std::string hashPassword(const std::string& salt, const std::string& password);

    //! Derive a password with PBKDF2-HMAC-SHA256, returning the digest as hex.
    //! This is the recommended scheme for a pre-hashed password file: the
    //! iteration count makes an offline dictionary attack cost real work per
    //! guess, which a single salted SHA-256 does not. Exposed so tests and
    //! tooling can pre-compute the values expected by loadUsers().
    static std::string pbkdf2Password(const std::string& salt, const std::string& password,
                                      uint32_t iterations);

    //! The ingredients SASL/SCRAM (RFC 5802) needs for \p username: the
    //! SaltedPassword together with the salt and iteration count it was derived
    //! with. False for an unknown user, for the legacy $sha256$ scheme (a single
    //! digest cannot yield a SaltedPassword), and for \p sha512 when the stored
    //! digest is PBKDF2-HMAC-SHA256 — one digest cannot serve both mechanisms.
    //! A plaintext entry gets a stable per-user salt, so repeated logins see the
    //! same parameters and a restart changes nothing.
    bool scramIngredients(const std::string& username, bool sha512, std::string* salt,
                          uint32_t* iterations, std::string* saltedPassword) const;

private:
    struct User {
        enum class Kind { PLAINTEXT, SHA256, PBKDF2 };
        Kind kind = Kind::PLAINTEXT;
        std::string salt;   // raw bytes; empty for a plaintext password
        std::string hash;   // digest bytes, or the raw password when PLAINTEXT
        uint32_t iterations = 0;  // PBKDF2 only
    };

    bool authRequired_ = false;
    bool aclEnabled_ = false;
    uint32_t dummyIterations_ = 100000;
    std::map<std::string, User> users_;
    // (user or "*") -> list of (topicFilter, write) grants
    std::map<std::string, std::vector<std::pair<std::string, bool>>> acl_;
    std::map<std::string, std::vector<std::pair<std::string, KafkaOperation>>> kafkaAcl_;
    bool kafkaAclEnabled_ = false;

    //! Kafka ACL bindings written through CreateAcls/DeleteAcls (API 30/31).
    //! Mutated by the admin handlers on worker threads while isKafkaForbidden()
    //! reads it concurrently, hence the dedicated mutex. Legacy file rules stay
    //! immutable after load and need no lock.
    mutable std::mutex aclMutex_;
    std::vector<AclBinding> aclBindings_;

    //! Tri-state outcome of evaluating the binding store for one resource. A
    //! resource no binding mentions is NoOpinion: the broker behaves as if
    //! allow.everyone.if.no.acl.found=true, so adding an ACL for one topic does
    //! not silently lock every other topic down.
    enum class AclDecision { Allowed, Forbidden, NoOpinion };
    AclDecision evaluateAclBindings(const std::string& username, int8_t resourceType,
                                    const std::string& resourceName, int8_t operation) const;
    //! One operation on one resource, bindings first and then the legacy ACL
    //! file, mirroring evaluateAclBindings() followed by the per-resource
    //! allow.everyone.if.no.acl.found fallback. \p legacyName is the name the
    //! file rules use (the CLUSTER resource is "cluster" there, but
    //! "kafka-cluster" in a binding).
    bool kafkaResourceAllowed(const std::string& username, int8_t resourceType,
                              const std::string& resourceName, int8_t operation,
                              const std::string& legacyName) const;
    //! True when a legacy ACL-file rule grants \p operation on \p resource.
    bool legacyKafkaGrant(const std::string& username, const std::string& resource,
                          KafkaOperation operation) const;
    static bool filterMatchesBinding(const AclFilter& filter, const AclBinding& binding);
    static bool bindingNameMatches(int8_t patternType, const std::string& pattern,
                                   const std::string& name);
    static bool bindingPrincipalMatches(const std::string& principal, const std::string& username);

    bool checkAcl(const std::string& username, const std::string& topic, bool write) const;
    static std::string sha256(const std::string& data);
    static std::string toHex(const uint8_t* data, size_t len);
    static std::vector<uint8_t> fromHex(const std::string& hex);
};

} // namespace MQTT

#endif
