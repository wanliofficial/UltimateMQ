#include "Scram.h"
#include <gtest/gtest.h>
#include <string>

using Kafka::scramBase64;
using Kafka::scramBase64Decode;
using Kafka::scramHash;
using Kafka::scramHmac;
using Kafka::scramPbkdf2;
using Kafka::ScramCredential;
using Kafka::ScramError;
using Kafka::ScramServer;

// ---------------------------------------------------------------------------
// RFC 7677 test vector (SCRAM-SHA-256, user "user", password "pencil"):
//
//   C: n,,n=user,r=rOprNGfwEbeRWgbNEkqO
//   S: r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,
//      s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096
//   C: c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,
//      p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=
//   S: v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=
// ---------------------------------------------------------------------------
namespace {

constexpr const char* kClientFirst = "n,,n=user,r=rOprNGfwEbeRWgbNEkqO";
constexpr const char* kServerNonce = "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
constexpr const char* kServerFirst =
    "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
constexpr const char* kClientFinalNoProof =
    "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
constexpr const char* kClientFinalWithProof =
    "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
    "p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";
constexpr const char* kServerFinal = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";

//! Derive the RFC credential from the vector's salt and password.
ScramCredential rfcCredential() {
    ScramCredential credential;
    EXPECT_TRUE(scramBase64Decode("W22ZaJ0SNY7soEsUEjb6gQ==", &credential.salt));
    credential.iterations = 4096;
    credential.saltedPassword = scramPbkdf2(false, "pencil", credential.salt, 4096);
    return credential;
}

//! A server that answers for "user" with the RFC credential and the vector's
//! pinned server nonce.
ScramServer rfcServer() {
    return ScramServer("SCRAM-SHA-256",
                       [](const std::string& username, bool sha512, ScramCredential* out) {
                           if (username != "user" || sha512) return false;
                           *out = rfcCredential();
                           return true;
                       },
                       kServerNonce);
}

} // namespace

TEST(ScramBase64Test, EncodesKnownVectors) {
    EXPECT_EQ(scramBase64(""), "");
    EXPECT_EQ(scramBase64("f"), "Zg==");
    EXPECT_EQ(scramBase64("fo"), "Zm8=");
    EXPECT_EQ(scramBase64("foo"), "Zm9v");
    EXPECT_EQ(scramBase64("foob"), "Zm9vYg==");
    EXPECT_EQ(scramBase64("fooba"), "Zm9vYmE=");
    EXPECT_EQ(scramBase64("foobar"), "Zm9vYmFy");
}

TEST(ScramBase64Test, DecodesKnownVectors) {
    std::string out;
    ASSERT_TRUE(scramBase64Decode("Zg==", &out));
    EXPECT_EQ(out, "f");
    ASSERT_TRUE(scramBase64Decode("Zm9vYmFy", &out));
    EXPECT_EQ(out, "foobar");
    ASSERT_TRUE(scramBase64Decode("", &out));
    EXPECT_EQ(out, "");
    ASSERT_TRUE(scramBase64Decode("W22ZaJ0SNY7soEsUEjb6gQ==", &out));
    EXPECT_EQ(out.size(), 16U);
}

TEST(ScramBase64Test, RejectsMalformedInput) {
    std::string out;
    EXPECT_FALSE(scramBase64Decode("Zg=", &out));    // length not a multiple of 4
    EXPECT_FALSE(scramBase64Decode("=Zg==", &out));  // padding first
    EXPECT_FALSE(scramBase64Decode("Zg===", &out));  // trailing padding
    EXPECT_FALSE(scramBase64Decode("****", &out));   // invalid characters
    EXPECT_FALSE(scramBase64Decode("Z=g=", &out));   // pad before content
}

TEST(ScramPrimitivesTest, MatchesKnownDigests) {
    // sha256("") and HMAC-SHA256("key", "The quick brown fox...") from their
    // standard published values.
    EXPECT_EQ(scramBase64(scramHash(false, "")), "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=");
    EXPECT_EQ(scramBase64(scramHmac(false, "key",
                                    "The quick brown fox jumps over the lazy dog")),
              "97yD9DBThCSxMpjmqm+xQ+9NWaFJRhdZl0edvC0aPNg=");
    // PBKDF2-HMAC-SHA256("pencil", RFC 7677 salt, 4096).
    const ScramCredential credential = rfcCredential();
    EXPECT_EQ(scramBase64(credential.saltedPassword), "xKSVEDI6tPlSysH6mUQZOeeOp01r6B3fcJbodRPcYV0=");
}

TEST(ScramServerTest, ServerFirstMatchesRfc7677) {
    ScramServer server = rfcServer();
    EXPECT_EQ(server.step(kClientFirst), kServerFirst);
    EXPECT_FALSE(server.complete());
}

TEST(ScramServerTest, ServerFinalMatchesRfc7677) {
    ScramServer server = rfcServer();
    ASSERT_EQ(server.step(kClientFirst), kServerFirst);
    EXPECT_EQ(server.step(kClientFinalWithProof), kServerFinal);
    EXPECT_TRUE(server.complete());
    EXPECT_EQ(server.username(), "user");
}

TEST(ScramServerTest, WrongProofRejected) {
    ScramServer server = rfcServer();
    server.step(kClientFirst);
    EXPECT_THROW(server.step("c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
                             "p=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="),
                 ScramError);
}

TEST(ScramServerTest, UnknownUserFails) {
    ScramServer server("SCRAM-SHA-256", [](const std::string&, bool, ScramCredential*) {
        return false;
    });
    EXPECT_THROW(server.step("n,,n=nobody,r=abc"), ScramError);
}

TEST(ScramServerTest, MissingFieldRejected) {
    ScramServer server = rfcServer();
    EXPECT_THROW(server.step("n,,n=user,r=ab\nc"), ScramError);  // non-printable nonce
    EXPECT_THROW(server.step("n,,r=abc"), ScramError);           // no username
    EXPECT_THROW(server.step("p=tls-unique,,n=user,r=abc"), ScramError);  // channel binding
}

TEST(ScramServerTest, UnsupportedMechanismRejected) {
    EXPECT_THROW(ScramServer("SCRAM-SHA-128",
                             [](const std::string&, bool, ScramCredential*) { return false; }),
                 ScramError);
}

TEST(ScramServerTest, NonceMismatchRejected) {
    ScramServer server = rfcServer();
    server.step(kClientFirst);
    EXPECT_THROW(server.step("c=biws,r=wrongnonce,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="),
                 ScramError);
}

TEST(ScramServerTest, ChannelBindingMismatchRejected) {
    ScramServer server = rfcServer();
    server.step(kClientFirst);
    // "eSw=" decodes to "y,," rather than the "n,," the client actually sent,
    // so the c= attribute does not echo the gs2 header.
    EXPECT_THROW(server.step("c=eSw,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
                             "p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="),
                 ScramError);
}

TEST(ScramServerTest, AuthzidMismatchRejected) {
    ScramServer server = rfcServer();
    EXPECT_THROW(server.step("n,a=other,n=user,r=rOprNGfwEbeRWgbNEkqO"), Kafka::ScramClientError);
}

TEST(ScramServerTest, Gs2YHeaderAndMatchingAuthzidAccepted) {
    ScramServer server = rfcServer();
    ASSERT_EQ(server.step("y,,n=user,r=rOprNGfwEbeRWgbNEkqO"), kServerFirst);
    // c= must echo "y,," ("eSw=").
    EXPECT_THROW(server.step("c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
                             "p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="),
                 ScramError);
}

TEST(ScramServerTest, IterationRangeEnforced) {
    ScramServer server("SCRAM-SHA-256", [](const std::string&, bool, ScramCredential* out) {
        out->salt = "x";
        out->iterations = 128;  // below Kafka's 4096 minimum
        out->saltedPassword = "y";
        return true;
    });
    EXPECT_THROW(server.step(kClientFirst), ScramError);
}

TEST(ScramServerTest, ExtraStepsRejected) {
    ScramServer server = rfcServer();
    server.step(kClientFirst);
    server.step(kClientFinalWithProof);
    ASSERT_TRUE(server.complete());
    EXPECT_THROW(server.step(kClientFinalWithProof), ScramError);
}

TEST(ScramServerTest, SaslNameEscapes) {
    // "=2C" decodes to a comma and the lookup sees the decoded name.
    std::string seen;
    ScramServer server("SCRAM-SHA-256",
                       [&seen](const std::string& username, bool, ScramCredential* out) {
                           seen = username;
                           *out = rfcCredential();
                           return true;
                       },
                       kServerNonce);
    server.step("n,,n=user=2Cname,r=rOprNGfwEbeRWgbNEkqO");
    EXPECT_EQ(seen, "user,name");
    // An unrecognised escape is rejected.
    ScramServer bad = rfcServer();
    EXPECT_THROW(bad.step("n,,n=user=ZZname,r=abc"), ScramError);
}

TEST(ScramServerTest, Sha512VariantSelectedByLookup) {
    bool sawSha512 = false;
    ScramServer server("SCRAM-SHA-512",
                       [&sawSha512](const std::string&, bool sha512, ScramCredential* out) {
                           sawSha512 = sha512;
                           out->salt = "0123456789abcdef";
                           out->iterations = 4096;
                           out->saltedPassword = scramPbkdf2(true, "secret", out->salt, 4096);
                           return true;
                       },
                       "servernonce");
    const std::string reply = server.step("n,,n=user,r=clientnonce");
    EXPECT_TRUE(sawSha512);
    EXPECT_EQ(reply, "r=clientnonceservernonce,s=MDEyMzQ1Njc4OWFiY2RlZg==,i=4096");
    EXPECT_TRUE(server.sha512());
}
