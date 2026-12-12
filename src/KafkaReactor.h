#ifndef KAFKA_REACTOR_H
#define KAFKA_REACTOR_H

#include "KafkaBroker.h"
#include "KafkaConnection.h"
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

namespace Kafka {

/*!
 * A single epoll thread multiplexing every plaintext Kafka connection, with
 * request handlers on a worker pool.
 *
 * The previous model gave every accepted socket its own thread, so an idle
 * connection cost a thread (stack, scheduler entry, kernel task) and the
 * broker could not exceed a few thousand clients. Here the *I/O* state of a
 * connection is a buffer pair, and only requests that are actually executing
 * occupy a thread.
 *
 * Why the handlers still need threads: Kafka's own request handlers block by
 * design. Fetch long-polls for up to fetch.max.wait.ms and JoinGroup waits out
 * a rebalance window, so running them on the epoll thread would freeze every
 * other connection for the duration. The split mirrors Apache Kafka's
 * processors + request-handler pool: the loop parses framing and owns the
 * socket, the workers run handlers and hand back response bytes.
 *
 * Pipelining: Kafka allows several in-flight requests per connection
 * (max.in.flight.requests.per.connection) and responses must stay in request
 * order. Instead of a per-connection reorder queue, the loop stops reading once
 * a request is in flight, so the TCP window provides the backpressure and the
 * order is trivial. One request per connection also means the per-connection
 * Session needs no lock.
 *
 * TLS is not part of this path: OpenSSL over a non-blocking descriptor needs
 * SSL_ERROR_WANT_READ/WANT_WRITE plumbed through every call, so a TLS listener
 * keeps the historical blocking thread-per-connection model (see
 * Server::runBlocking). Plaintext - the default - goes through the reactor.
 */
class Reactor {
public:
    Reactor(Broker& broker, MQTT::Auth* auth, size_t maxRequestBytes, size_t maxConnections,
            size_t workerCount = 0);
    ~Reactor();
    Reactor(const Reactor&) = delete;
    Reactor& operator=(const Reactor&) = delete;

    //! Default worker count: the handler pool is sized like Kafka's io threads,
    //! never so small that one long-polling fetch starves the others.
    static size_t defaultWorkers();

    //! Bind and listen on \p port, then start the loop and worker threads.
    //! Throws std::runtime_error when the socket cannot be set up.
    void start(int port);
    //! Stop accepting, let queued requests finish and close every connection.
    void stop();
    //! Number of request workers actually running (useful for logging).
    size_t workers() const { return workerCount; }
    //! Live connections, sampled from outside the loop thread.
    size_t connectionCount() const;

private:
    //! One accepted socket: the framing buffers plus the small session state the
    //! handlers touch. Owned by the loop, handed to workers through a shared_ptr
    //! so a request that is already executing cannot outlive its connection.
    struct Peer : public std::enable_shared_from_this<Peer> {
        int descriptor = -1;
        uint64_t id = 0;
        Session session;
        std::vector<uint8_t> input;
        size_t inputOffset = 0;
        std::vector<uint8_t> output;
        size_t outputOffset = 0;
        //! A request from this peer is executing on a worker.
        bool busy = false;
        //! The peer closed its write side (no further requests will arrive).
        bool readClosed = false;
        //! The handler failed: flush the pending response, then close.
        bool closeAfterFlush = false;
        //! The epoll interest mask currently registered.
        uint32_t mask = 0;
    };

    //! A framed request waiting for a worker.
    struct Job {
        std::shared_ptr<Peer> peer;
        std::vector<uint8_t> body;
    };

    //! What a worker hands back: a complete response frame, or a close request.
    struct Completion {
        std::shared_ptr<Peer> peer;
        std::vector<uint8_t> frame;
        bool closeAfter = false;
    };

    void loop();
    void acceptPeers();
    void readPeer(Peer& peer);
    void submitNextRequest(Peer& peer);
    void writePeer(Peer& peer);
    void updateInterest(Peer& peer);
    void closePeer(Peer& peer);
    void drainCompletions();
    void worker();
    void postCompletion(Completion completion);
    void wakeLoop();

    Broker& broker;
    MQTT::Auth* auth = nullptr;
    size_t maxRequestBytes = 0;
    size_t maxConnections = 0;
    size_t workerCount = 0;

    int listenDescriptor = -1;
    int epollDescriptor = -1;
    int wakeDescriptor = -1;

    std::atomic<bool> active{false};
    std::atomic<bool> stopping{false};
    uint64_t nextPeerID = 1;

    //! Loop thread only.
    std::unordered_map<int, std::shared_ptr<Peer>> peers;
    //! Guards \p connectionTotal, which is read from other threads.
    mutable std::mutex countMutex;
    size_t connectionTotal = 0;

    std::mutex jobMutex;
    std::condition_variable jobReady;
    std::deque<Job> jobs;

    std::mutex completionMutex;
    std::vector<Completion> completions;

    std::thread loopThread;
    std::vector<std::thread> workerThreads;
};

} // namespace Kafka

#endif
