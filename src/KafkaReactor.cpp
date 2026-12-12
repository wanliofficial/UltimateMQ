#include "KafkaReactor.h"
#include "KafkaErrors.h"
#include "Log.h"
#include <algorithm>
#include <cerrno>
#include <cstring>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

namespace Kafka {
namespace {

//! Handlers run on workers, so their exceptions are logged per request instead
//! of tearing down the loop. Anything the handler table throws means the
//! connection's framing is no longer trustworthy: answer nothing and close,
//! exactly like the blocking path did when the exception escaped run().
constexpr size_t READ_CHUNK = 64 * 1024;
constexpr int LISTEN_BACKLOG = 512;

void sendWake(int descriptor) {
    const uint64_t one = 1;
    // eventfd in non-blocking mode: a full counter means a wake-up is already
    // pending, which is exactly what the waiter will see.
    (void)!::write(descriptor, &one, sizeof(one));
}

} // namespace

size_t Reactor::defaultWorkers() {
    const unsigned hardware = std::thread::hardware_concurrency();
    // Never fewer than four: one long-polling Fetch (up to fetch.max.wait.ms)
    // or a rebalance wait must not be able to starve every other connection.
    return static_cast<size_t>(std::min(32u, std::max(4u, hardware)));
}

Reactor::Reactor(Broker& broker, MQTT::Auth* auth, size_t maxRequestBytes,
                 size_t maxConnections, size_t workerCount)
    : broker(broker), auth(auth), maxRequestBytes(maxRequestBytes),
      maxConnections(maxConnections == 0 ? 1024 : maxConnections),
      workerCount(workerCount == 0 ? defaultWorkers() : workerCount) {}

Reactor::~Reactor() {
    stop();
}

void Reactor::start(int port) {
    listenDescriptor = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (listenDescriptor < 0) {
        throw std::runtime_error(std::string("cannot create Kafka listening socket: ") +
                                 std::strerror(errno));
    }
    int reuse = 1;
    if (::setsockopt(listenDescriptor, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) != 0) {
        const std::string message = std::string("cannot set SO_REUSEADDR: ") + std::strerror(errno);
        ::close(listenDescriptor);
        listenDescriptor = -1;
        throw std::runtime_error(message);
    }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    address.sin_port = htons(static_cast<uint16_t>(port));
    if (::bind(listenDescriptor, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0) {
        const std::string message = std::string("cannot bind Kafka port: ") + std::strerror(errno);
        ::close(listenDescriptor);
        listenDescriptor = -1;
        throw std::runtime_error(message);
    }
    if (::listen(listenDescriptor, LISTEN_BACKLOG) != 0) {
        const std::string message = std::string("cannot listen on Kafka port: ") + std::strerror(errno);
        ::close(listenDescriptor);
        listenDescriptor = -1;
        throw std::runtime_error(message);
    }

    epollDescriptor = ::epoll_create1(EPOLL_CLOEXEC);
    wakeDescriptor = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (epollDescriptor < 0 || wakeDescriptor < 0) {
        const std::string message = std::string("cannot create Kafka reactor: ") + std::strerror(errno);
        if (epollDescriptor >= 0) ::close(epollDescriptor);
        if (wakeDescriptor >= 0) ::close(wakeDescriptor);
        ::close(listenDescriptor);
        epollDescriptor = wakeDescriptor = listenDescriptor = -1;
        throw std::runtime_error(message);
    }
    for (int descriptor : {listenDescriptor, wakeDescriptor}) {
        epoll_event event{};
        event.events = EPOLLIN;
        event.data.fd = descriptor;
        if (::epoll_ctl(epollDescriptor, EPOLL_CTL_ADD, descriptor, &event) != 0) {
            throw std::runtime_error(std::string("cannot register Kafka descriptor: ") +
                                     std::strerror(errno));
        }
    }

    stopping.store(false, std::memory_order_release);
    active.store(true, std::memory_order_release);
    workerThreads.reserve(workerCount);
    for (size_t index = 0; index < workerCount; ++index) {
        workerThreads.emplace_back([this] { worker(); });
    }
    loopThread = std::thread([this] { loop(); });
}

void Reactor::stop() {
    if (!active.exchange(false, std::memory_order_acq_rel)) return;
    stopping.store(true, std::memory_order_release);
    // Bounded shutdown: a Fetch handler waiting out fetch.max.wait.ms checks
    // this flag, so a pending long poll cannot pin a worker for 30 s.
    broker.beginShutdown();
    {
        std::lock_guard<std::mutex> lock(jobMutex);
        jobReady.notify_all();
    }
    wakeLoop();
    if (loopThread.joinable()) loopThread.join();
    for (std::thread& thread : workerThreads) {
        if (thread.joinable()) thread.join();
    }
    workerThreads.clear();
    for (auto& entry : peers) {
        if (entry.second->descriptor >= 0) ::close(entry.second->descriptor);
        entry.second->descriptor = -1;
    }
    peers.clear();
    {
        std::lock_guard<std::mutex> lock(countMutex);
        connectionTotal = 0;
    }
    if (listenDescriptor >= 0) ::close(listenDescriptor);
    if (epollDescriptor >= 0) ::close(epollDescriptor);
    if (wakeDescriptor >= 0) ::close(wakeDescriptor);
    listenDescriptor = epollDescriptor = wakeDescriptor = -1;
}

size_t Reactor::connectionCount() const {
    std::lock_guard<std::mutex> lock(countMutex);
    return connectionTotal;
}

void Reactor::wakeLoop() {
    if (wakeDescriptor >= 0) sendWake(wakeDescriptor);
}

void Reactor::loop() {
    std::vector<epoll_event> events(256);
    while (!stopping.load(std::memory_order_acquire)) {
        const int ready = ::epoll_wait(epollDescriptor, events.data(),
                                       static_cast<int>(events.size()), 200);
        if (ready < 0) {
            if (errno == EINTR) continue;
            MQTT::logError("Kafka epoll_wait failed: %s", std::strerror(errno));
            return;
        }
        for (int index = 0; index < ready; ++index) {
            const int descriptor = events[index].data.fd;
            const uint32_t flags = events[index].events;
            if (descriptor == listenDescriptor) {
                acceptPeers();
                continue;
            }
            if (descriptor == wakeDescriptor) {
                uint64_t counter = 0;
                while (::read(wakeDescriptor, &counter, sizeof(counter)) > 0) {}
                drainCompletions();
                continue;
            }
            auto found = peers.find(descriptor);
            if (found == peers.end()) continue;
            // Keep the peer alive across the calls below: closePeer() drops the
            // map entry, and a completion may still hold a reference.
            std::shared_ptr<Peer> peer = found->second;
            if ((flags & (EPOLLHUP | EPOLLERR)) != 0) {
                closePeer(*peer);
                continue;
            }
            if ((flags & EPOLLOUT) != 0) {
                writePeer(*peer);
                if (peer->descriptor < 0) continue;
            }
            if ((flags & EPOLLIN) != 0) {
                readPeer(*peer);
                if (peer->descriptor < 0) continue;
            }
        }
    }
}

void Reactor::acceptPeers() {
    while (true) {
        const int descriptor = ::accept4(listenDescriptor, nullptr, nullptr,
                                         SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (descriptor < 0) {
            if (errno == EINTR) continue;
            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                MQTT::logError("Kafka accept failed: %s", std::strerror(errno));
            }
            return;
        }
        if (stopping.load(std::memory_order_acquire) || peers.size() >= maxConnections) {
            ::close(descriptor);
            continue;
        }
        // Kafka clients send many small request/response pairs. Without
        // TCP_NODELAY Nagle plus the peer's delayed ACK adds ~40 ms to every
        // response.
        const int noDelay = 1;
        if (::setsockopt(descriptor, IPPROTO_TCP, TCP_NODELAY, &noDelay, sizeof(noDelay)) != 0) {
            MQTT::logError("cannot set TCP_NODELAY on Kafka connection: %s", std::strerror(errno));
        }
        auto peer = std::make_shared<Peer>();
        peer->descriptor = descriptor;
        peer->id = nextPeerID++;
        peer->session.authenticationRequired = auth != nullptr && auth->authRequired();
        epoll_event event{};
        event.events = EPOLLIN;
        event.data.fd = descriptor;
        if (::epoll_ctl(epollDescriptor, EPOLL_CTL_ADD, descriptor, &event) != 0) {
            ::close(descriptor);
            continue;
        }
        peer->mask = EPOLLIN;
        peers.emplace(descriptor, std::move(peer));
        {
            std::lock_guard<std::mutex> lock(countMutex);
            ++connectionTotal;
        }
    }
}

void Reactor::readPeer(Peer& peer) {
    // A request already in flight: leave the remaining bytes in the kernel
    // buffer so TCP flow control paces a pipelining client.
    if (peer.busy) return;
    uint8_t buffer[READ_CHUNK];
    while (!peer.busy) {
        const ssize_t count = ::recv(peer.descriptor, buffer, sizeof(buffer), 0);
        if (count > 0) {
            peer.input.insert(peer.input.end(), buffer, buffer + count);
            // The length prefix is validated in submitNextRequest; this bound
            // only stops a peer from making us buffer without limit.
            if (peer.input.size() - peer.inputOffset > maxRequestBytes + 4) {
                closePeer(peer);
                return;
            }
            submitNextRequest(peer);
            continue;
        }
        if (count == 0) {
            peer.readClosed = true;
            break;
        }
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
        closePeer(peer);
        return;
    }
    if (peer.descriptor < 0) return;
    if (peer.readClosed && peer.output.empty() && !peer.busy) closePeer(peer);
}

void Reactor::submitNextRequest(Peer& peer) {
    while (!peer.busy) {
        const size_t available = peer.input.size() - peer.inputOffset;
        if (available < 4) return;
        uint32_t length = 0;
        std::memcpy(&length, peer.input.data() + peer.inputOffset, sizeof(length));
        length = ntohl(length);
        if (length < 8 || length > maxRequestBytes) {
            // A frame that cannot be a Kafka request makes the stream
            // unparseable: there is no way to resynchronise.
            MQTT::logError("Kafka connection closed: invalid request size %u", length);
            closePeer(peer);
            return;
        }
        if (available - 4 < length) return;
        Job job;
        job.peer = peer.shared_from_this();
        job.body.assign(peer.input.begin() + static_cast<std::ptrdiff_t>(peer.inputOffset) + 4,
                        peer.input.begin() + static_cast<std::ptrdiff_t>(peer.inputOffset) + 4 +
                            static_cast<std::ptrdiff_t>(length));
        peer.inputOffset += 4 + length;
        // Drop the consumed prefix once it dominates the buffer, so a long-lived
        // connection does not grow without bound.
        if (peer.inputOffset == peer.input.size()) {
            peer.input.clear();
            peer.inputOffset = 0;
        } else if (peer.inputOffset > READ_CHUNK) {
            peer.input.erase(peer.input.begin(),
                             peer.input.begin() + static_cast<std::ptrdiff_t>(peer.inputOffset));
            peer.inputOffset = 0;
        }
        peer.busy = true;
        {
            std::lock_guard<std::mutex> lock(jobMutex);
            jobs.push_back(std::move(job));
        }
        jobReady.notify_one();
    }
}

void Reactor::writePeer(Peer& peer) {
    while (peer.outputOffset < peer.output.size()) {
        const ssize_t count = ::send(peer.descriptor,
                                     peer.output.data() + peer.outputOffset,
                                     peer.output.size() - peer.outputOffset, MSG_NOSIGNAL);
        if (count > 0) {
            peer.outputOffset += static_cast<size_t>(count);
            continue;
        }
        if (count < 0 && errno == EINTR) continue;
        if (count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
        closePeer(peer);
        return;
    }
    if (peer.outputOffset >= peer.output.size()) {
        peer.output.clear();
        peer.outputOffset = 0;
    }
    if (peer.descriptor < 0) return;
    if (peer.output.empty()) {
        if (peer.closeAfterFlush || (peer.readClosed && !peer.busy)) {
            closePeer(peer);
            return;
        }
        // The previous request finished: a pipelined one may already sit in the
        // buffer, and level-triggered epoll will not report it again.
        submitNextRequest(peer);
        if (peer.descriptor < 0) return;
    }
    updateInterest(peer);
}

void Reactor::updateInterest(Peer& peer) {
    if (peer.descriptor < 0) return;
    uint32_t mask = EPOLLIN;
    if (!peer.output.empty()) mask |= EPOLLOUT;
    if (mask == peer.mask) return;
    epoll_event event{};
    event.events = mask;
    event.data.fd = peer.descriptor;
    if (::epoll_ctl(epollDescriptor, EPOLL_CTL_MOD, peer.descriptor, &event) != 0) {
        closePeer(peer);
        return;
    }
    peer.mask = mask;
}

void Reactor::closePeer(Peer& peer) {
    if (peer.descriptor < 0) return;
    ::epoll_ctl(epollDescriptor, EPOLL_CTL_DEL, peer.descriptor, nullptr);
    peers.erase(peer.descriptor);
    ::close(peer.descriptor);
    peer.descriptor = -1;
    peer.busy = false;
    peer.input.clear();
    peer.inputOffset = 0;
    peer.output.clear();
    peer.outputOffset = 0;
    peer.mask = 0;
    {
        std::lock_guard<std::mutex> lock(countMutex);
        if (connectionTotal > 0) --connectionTotal;
    }
}

void Reactor::postCompletion(Completion completion) {
    {
        std::lock_guard<std::mutex> lock(completionMutex);
        completions.push_back(std::move(completion));
    }
    wakeLoop();
}

void Reactor::drainCompletions() {
    std::vector<Completion> pending;
    {
        std::lock_guard<std::mutex> lock(completionMutex);
        pending.swap(completions);
    }
    for (Completion& completion : pending) {
        std::shared_ptr<Peer>& peer = completion.peer;
        peer->busy = false;
        if (peer->descriptor < 0) continue; // connection already gone
        if (completion.closeAfter) peer->closeAfterFlush = true;
        if (!completion.frame.empty()) {
            peer->output.insert(peer->output.end(), completion.frame.begin(),
                                completion.frame.end());
        }
        if (completion.closeAfter && peer->output.empty()) {
            closePeer(*peer);
            continue;
        }
        writePeer(*peer);
    }
}

void Reactor::worker() {
    while (true) {
        Job job;
        {
            std::unique_lock<std::mutex> lock(jobMutex);
            jobReady.wait(lock, [this] {
                return !jobs.empty() || stopping.load(std::memory_order_acquire);
            });
            if (jobs.empty()) return; // stopping and fully drained
            job = std::move(jobs.front());
            jobs.pop_front();
        }
        Completion completion;
        completion.peer = std::move(job.peer);
        try {
            Reader reader(std::move(job.body));
            const RequestHeader header = parseRequestHeader(reader);
            std::vector<uint8_t> response =
                handleRequest(broker, auth, completion.peer->session,
                              completion.peer->descriptor, header, reader);
            if (reader.remaining() != 0) throw ProtocolError("trailing request data");
            if (!completion.peer->session.suppressResponse) {
                if (response.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
                    throw ProtocolError("Kafka response is too large");
                }
                Writer prefix;
                prefix.writeInt32(static_cast<int32_t>(response.size()));
                completion.frame = prefix.finish();
                completion.frame.insert(completion.frame.end(), response.begin(), response.end());
            }
        } catch (const std::exception& error) {
            MQTT::logError("Kafka client error: %s", error.what());
            completion.frame.clear();
            completion.closeAfter = true;
        }
        postCompletion(std::move(completion));
    }
}

} // namespace Kafka
