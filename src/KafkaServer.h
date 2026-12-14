#ifndef KAFKA_SERVER_H
#define KAFKA_SERVER_H

#include "Auth.h"
#include "KafkaBroker.h"
#include "KafkaConnection.h"
#include "KafkaConnect.h"
#include "KafkaReactor.h"
#include "Listener.h"
#include "TLS.h"
#include <atomic>
#include <csignal>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace Kafka {

class Server {
public:
    Server(int port, int32_t brokerID, std::string advertisedHost, uint16_t advertisedPort,
           std::string stateFile, size_t maxMessageBytes, size_t maxLogBytes,
           size_t maxRequestBytes, size_t maxConnections, int writeTimeoutMs,
           std::shared_ptr<MQTT::TLSContext> TLS, std::unique_ptr<MQTT::Auth> auth,
           int connectPort = 0, bool allowTopicAutoCreate = true, size_t workerThreads = 0);
    ~Server();

    void run();
    void stop();
    //! connections.max.reauth.ms (KIP-368). 0 (the default) disables
    //! re-authentication; a positive value makes authenticated sessions
    //! advertise that lifetime and require periodic re-authentication. Set
    //! before run().
    void setReauthMs(int64_t ms) { reauthMs = ms; }
    static void installSignalHandlers();
    static volatile std::sig_atomic_t stopRequested;

private:
    struct Client {
        std::shared_ptr<Connection> connection;
        std::thread thread;
        std::shared_ptr<std::atomic<bool>> finished;
    };

    //! Plaintext: one event-loop thread (epoll on Linux, kqueue on macOS)
    //! multiplexing every connection, handlers on a worker pool. Returns when
    //! stop() or a signal asks the server to stop.
    void runReactor();
    //! TLS: the historical blocking thread-per-connection model, which keeps
    //! OpenSSL's WANT_READ/WANT_WRITE handling out of the reactor.
    void runBlocking();
    void acceptClient();
    void reapClients();
    void joinClients();

    int port;
    int connectPort;
    std::unique_ptr<Broker> broker;
    std::unique_ptr<Connect> connect;
    std::unique_ptr<MQTT::Listener> listener;
    std::unique_ptr<Reactor> reactor;
    size_t workerThreads = 0;
    int64_t reauthMs = 0;
    std::shared_ptr<MQTT::TLSContext> TLS;
    std::unique_ptr<MQTT::Auth> auth;
    size_t maxRequestBytes;
    size_t maxConnections;
    int writeTimeoutMs;
    std::atomic<bool> running{false};
    std::mutex clientsMutex;
    std::map<int, std::shared_ptr<Connection>> connections;
    std::vector<Client> clients;
};

} // namespace Kafka

#endif
