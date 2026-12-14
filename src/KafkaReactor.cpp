#include "KafkaReactor.h"
#include "KafkaErrors.h"
#include "Log.h"
#include <algorithm>
#include <cerrno>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

// Readiness backend. epoll is Linux-only and kqueue covers macOS and the BSDs;
// everything above this line (framing, interest bookkeeping, worker pool) is
// shared, so the two builds differ only in how readiness is awaited.
#if defined(__linux__)
#  include <sys/epoll.h>
#  include <sys/eventfd.h>
#elif defined(__APPLE__) || defined(__FreeBSD__)
#  include <sys/event.h>
#  define UMQ_KQUEUE_REACTOR 1
#else
#  error "KafkaReactor needs epoll (Linux) or kqueue (macOS/BSD)"
#endif

namespace Kafka {
namespace {

//! Handlers run on workers, so their exceptions are logged per request instead
//! of tearing down the loop. Anything the handler table throws means the
//! connection's framing is no longer trustworthy: answer nothing and close,
//! exactly like the blocking path did when the exception escaped run().
constexpr size_t READ_CHUNK = 64 * 1024;
constexpr int LISTEN_BACKLOG = 512;
//! Bounded wait, so a lost wake-up still re-checks \c stopping.
constexpr int LOOP_TIMEOUT_MS = 200;
constexpr size_t MAX_EVENTS = 256;

bool isWouldBlock(int error) {
    return error == EAGAIN || error == EWOULDBLOCK;
}

//! A peer that dies mid-write must not raise SIGPIPE. Linux and macOS both
//! accept MSG_NOSIGNAL; SO_NOSIGPIPE is belt and braces on Darwin.
int sendFlags() {
#if defined(MSG_NOSIGNAL)
    return MSG_NOSIGNAL;
#else
    return 0;
#endif
}

} // namespace

size_t Reactor::defaultWorkers() {
    const unsigned hardware = std::thread::hardware_concurrency();
    // Never fewer than four: one long-polling Fetch (up to fetch.max.wait.ms)
    // or a rebalance wait must not be able to starve every other connection.
    return static_cast<size_t>(std::min(32u, std::max(4u, hardware)));
}

const char* Reactor::backendName() {
#if defined(UMQ_KQUEUE_REACTOR)
    return "kqueue";
#else
    return "epoll";
#endif
}

bool Reactor::makeNonBlocking(int descriptor) {
    const int statusFlags = ::fcntl(descriptor, F_GETFL, 0);
    if (statusFlags < 0 || ::fcntl(descriptor, F_SETFL, statusFlags | O_NONBLOCK) != 0) {
        return false;
    }
    const int descriptorFlags = ::fcntl(descriptor, F_GETFD, 0);
    if (descriptorFlags < 0 || ::fcntl(descriptor, F_SETFD, descriptorFlags | FD_CLOEXEC) != 0) {
        return false;
    }
    return true;
}

Reactor::Reactor(Broker& broker, MQTT::Auth* auth, size_t maxRequestBytes,
                 size_t maxConnections, size_t workerCount, int64_t reauthMs)
    : broker(broker), auth(auth), maxRequestBytes(maxRequestBytes),
      maxConnections(maxConnections == 0 ? 1024 : maxConnections),
      workerCount(workerCount == 0 ? defaultWorkers() : workerCount), reauthMs(reauthMs) {}

Reactor::~Reactor() {
    stop();
}

void Reactor::start(int port) {
    listenDescriptor = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listenDescriptor < 0) {
        throw std::runtime_error(std::string("cannot create Kafka listening socket: ") +
                                 std::strerror(errno));
    }
    // O_NONBLOCK/FD_CLOEXEC are set through fcntl rather than the SOCK_* flags
    // because accept() has no accept4() on macOS, and one code path for both
    // platforms is easier to keep correct.
    if (!makeNonBlocking(listenDescriptor)) {
        const std::string message = std::string("cannot configure Kafka listening socket: ") +
                                    std::strerror(errno);
        ::close(listenDescriptor);
        listenDescriptor = -1;
        throw std::runtime_error(message);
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

    bool ready = false;
#if defined(UMQ_KQUEUE_REACTOR)
    // kqueue has no eventfd, so cross-thread wake-ups use a self-pipe. Both
    // ends are non-blocking: a full pipe already means "wake-up pending".
    loopDescriptor = ::kqueue();
    if (loopDescriptor >= 0) {
        int pipeDescriptors[2] = {-1, -1};
        if (::pipe(pipeDescriptors) == 0 && makeNonBlocking(pipeDescriptors[0]) &&
            makeNonBlocking(pipeDescriptors[1])) {
            wakeDescriptor = pipeDescriptors[0];
            wakeWriteDescriptor = pipeDescriptors[1];
            ready = true;
        } else {
            if (pipeDescriptors[0] >= 0) ::close(pipeDescriptors[0]);
            if (pipeDescriptors[1] >= 0) ::close(pipeDescriptors[1]);
        }
    }
#else
    loopDescriptor = ::epoll_create1(EPOLL_CLOEXEC);
    wakeDescriptor = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    ready = loopDescriptor >= 0 && wakeDescriptor >= 0;
#endif
    if (!ready) {
        const std::string message = std::string("cannot create Kafka reactor: ") + std::strerror(errno);
        if (loopDescriptor >= 0) ::close(loopDescriptor);
        if (wakeDescriptor >= 0) ::close(wakeDescriptor);
        if (wakeWriteDescriptor >= 0) ::close(wakeWriteDescriptor);
        ::close(listenDescriptor);
        loopDescriptor = wakeDescriptor = wakeWriteDescriptor = listenDescriptor = -1;
        throw std::runtime_error(message);
    }

#if defined(UMQ_KQUEUE_REACTOR)
    struct kevent changes[2];
    EV_SET(&changes[0], listenDescriptor, EVFILT_READ, EV_ADD, 0, 0, nullptr);
    EV_SET(&changes[1], wakeDescriptor, EVFILT_READ, EV_ADD, 0, 0, nullptr);
    if (::kevent(loopDescriptor, changes, 2, nullptr, 0, nullptr) != 0) {
        throw std::runtime_error(std::string("cannot register Kafka descriptor: ") +
                                 std::strerror(errno));
    }
#else
    for (int descriptor : {listenDescriptor, wakeDescriptor}) {
        epoll_event event{};
        event.events = EPOLLIN;
        event.data.fd = descriptor;
        if (::epoll_ctl(loopDescriptor, EPOLL_CTL_ADD, descriptor, &event) != 0) {
            throw std::runtime_error(std::string("cannot register Kafka descriptor: ") +
                                     std::strerror(errno));
        }
    }
#endif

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
    if (loopDescriptor >= 0) ::close(loopDescriptor);
    if (wakeDescriptor >= 0) ::close(wakeDescriptor);
    if (wakeWriteDescriptor >= 0) ::close(wakeWriteDescriptor);
    listenDescriptor = loopDescriptor = wakeDescriptor = wakeWriteDescriptor = -1;
}

size_t Reactor::connectionCount() const {
    std::lock_guard<std::mutex> lock(countMutex);
    return connectionTotal;
}

void Reactor::wakeLoop() {
#if defined(UMQ_KQUEUE_REACTOR)
    if (wakeWriteDescriptor < 0) return;
    const uint8_t token = 1;
    // A full pipe means a wake-up is already queued, which is what the loop is
    // about to observe anyway.
    (void)!::write(wakeWriteDescriptor, &token, sizeof(token));
#else
    if (wakeDescriptor < 0) return;
    const uint64_t token = 1;
    // eventfd in non-blocking mode: a full counter means a wake-up is already
    // pending, which is exactly what the waiter will see.
    (void)!::write(wakeDescriptor, &token, sizeof(token));
#endif
}

void Reactor::drainWake() {
    if (wakeDescriptor < 0) return;
#if defined(UMQ_KQUEUE_REACTOR)
    // Every wake writes a byte, so drain until the pipe is empty.
    uint8_t buffer[256];
    while (::read(wakeDescriptor, buffer, sizeof(buffer)) > 0) {}
#else
    uint64_t counter = 0;
    while (::read(wakeDescriptor, &counter, sizeof(counter)) > 0) {}
#endif
}

void Reactor::loop() {
#if defined(UMQ_KQUEUE_REACTOR)
    std::vector<struct kevent> events(MAX_EVENTS);
    while (!stopping.load(std::memory_order_acquire)) {
        timespec timeout{};
        timeout.tv_sec = LOOP_TIMEOUT_MS / 1000;
        timeout.tv_nsec = static_cast<long>(LOOP_TIMEOUT_MS % 1000) * 1000000L;
        const int ready = ::kevent(loopDescriptor, nullptr, 0, events.data(),
                                   static_cast<int>(events.size()), &timeout);
        if (ready < 0) {
            if (errno == EINTR) continue;
            MQTT::logError("Kafka kevent failed: %s", std::strerror(errno));
            return;
        }
        for (int index = 0; index < ready; ++index) {
            const struct kevent& event = events[index];
            const int descriptor = static_cast<int>(event.ident);
            if (descriptor == listenDescriptor) {
                acceptPeers();
                continue;
            }
            if (descriptor == wakeDescriptor) {
                drainWake();
                drainCompletions();
                continue;
            }
            auto found = peers.find(descriptor);
            if (found == peers.end()) continue;
            // Keep the peer alive across the calls below: closePeer() drops the
            // map entry, and a completion may still hold a reference.
            std::shared_ptr<Peer> peer = found->second;
            // A queued event can outlive its socket, and the descriptor may have
            // been recycled by accept() before the event is consumed. The id
            // stamped at accept tells the old socket and the new one apart.
            if (static_cast<uint64_t>(reinterpret_cast<uintptr_t>(event.udata)) != peer->id) continue;
            if ((event.flags & EV_ERROR) != 0) {
                closePeer(*peer);
                continue;
            }
            if (event.filter == EVFILT_WRITE) {
                writePeer(*peer);
            } else {
                readPeer(*peer);
            }
        }
    }
#else
    std::vector<epoll_event> events(MAX_EVENTS);
    while (!stopping.load(std::memory_order_acquire)) {
        const int ready = ::epoll_wait(loopDescriptor, events.data(),
                                       static_cast<int>(events.size()), LOOP_TIMEOUT_MS);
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
                drainWake();
                drainCompletions();
                continue;
            }
            auto found = peers.find(descriptor);
            if (found == peers.end()) continue;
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
#endif
}

void Reactor::acceptPeers() {
    while (true) {
        const int descriptor = ::accept(listenDescriptor, nullptr, nullptr);
        if (descriptor < 0) {
            if (errno == EINTR) continue;
            if (!isWouldBlock(errno)) {
                MQTT::logError("Kafka accept failed: %s", std::strerror(errno));
            }
            return;
        }
        if (!makeNonBlocking(descriptor)) {
            MQTT::logError("cannot configure Kafka connection: %s", std::strerror(errno));
            ::close(descriptor);
            continue;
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
            // A peer that resets between connect() and accept() leaves a socket
            // with no usable connection, and Darwin answers EINVAL for it. There
            // is nothing to serve, and logging per reset would let a client
            // flood the log by reconnecting in a loop.
            if (errno == EINVAL || errno == ENOTCONN || errno == ECONNRESET) {
                ::close(descriptor);
                continue;
            }
            MQTT::logError("cannot set TCP_NODELAY on Kafka connection: %s", std::strerror(errno));
        }
#if defined(SO_NOSIGPIPE)
        const int noSignalPipe = 1;
        (void)::setsockopt(descriptor, SOL_SOCKET, SO_NOSIGPIPE, &noSignalPipe,
                           sizeof(noSignalPipe));
#endif
        auto peer = std::make_shared<Peer>();
        peer->descriptor = descriptor;
        peer->id = nextPeerID++;
        peer->session.authenticationRequired = auth != nullptr && auth->authRequired();
        peer->session.reauthMs = reauthMs;
#if defined(UMQ_KQUEUE_REACTOR)
        struct kevent change;
        EV_SET(&change, descriptor, EVFILT_READ, EV_ADD, 0, 0,
               reinterpret_cast<void*>(static_cast<uintptr_t>(peer->id)));
        if (::kevent(loopDescriptor, &change, 1, nullptr, 0, nullptr) != 0) {
            ::close(descriptor);
            continue;
        }
#else
        epoll_event event{};
        event.events = EPOLLIN;
        event.data.fd = descriptor;
        if (::epoll_ctl(loopDescriptor, EPOLL_CTL_ADD, descriptor, &event) != 0) {
            ::close(descriptor);
            continue;
        }
#endif
        peer->wantRead = true;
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
        if (isWouldBlock(errno)) break;
        closePeer(peer);
        return;
    }
    if (peer.descriptor < 0) return;
    // Busy/readClosed changed, so the interest mask must follow: a half-closed
    // peer stays registered for reading otherwise, and a permanent EOF keeps
    // the readiness backend reporting the socket.
    updateInterest(peer);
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
                                     peer.output.size() - peer.outputOffset, sendFlags());
        if (count > 0) {
            peer.outputOffset += static_cast<size_t>(count);
            continue;
        }
        if (count < 0 && errno == EINTR) continue;
        if (count < 0 && isWouldBlock(errno)) break;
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
        // buffer, and level-triggered readiness will not report it again.
        submitNextRequest(peer);
        if (peer.descriptor < 0) return;
    }
    updateInterest(peer);
}

void Reactor::updateInterest(Peer& peer) {
    if (peer.descriptor < 0) return;
    // Reading stops while a request is in flight (that is the pipelining
    // backpressure described in the header) and once the peer has sent FIN.
    const bool read = !peer.busy && !peer.readClosed;
    const bool write = !peer.output.empty();
    if (read == peer.wantRead && write == peer.wantWrite) return;
#if defined(UMQ_KQUEUE_REACTOR)
    struct kevent changes[2];
    EV_SET(&changes[0], peer.descriptor, EVFILT_READ, read ? EV_ADD : EV_DELETE, 0, 0,
           reinterpret_cast<void*>(static_cast<uintptr_t>(peer.id)));
    EV_SET(&changes[1], peer.descriptor, EVFILT_WRITE, write ? EV_ADD : EV_DELETE, 0, 0,
           reinterpret_cast<void*>(static_cast<uintptr_t>(peer.id)));
    if (::kevent(loopDescriptor, changes, 2, nullptr, 0, nullptr) != 0 && errno != ENOENT) {
        closePeer(peer);
        return;
    }
    // ENOENT only means the filter being deleted was not registered, which is
    // the state we are asking for anyway.
#else
    epoll_event event{};
    event.events = (read ? EPOLLIN : 0u) | (write ? EPOLLOUT : 0u);
    event.data.fd = peer.descriptor;
    if (::epoll_ctl(loopDescriptor, EPOLL_CTL_MOD, peer.descriptor, &event) != 0) {
        closePeer(peer);
        return;
    }
#endif
    peer.wantRead = read;
    peer.wantWrite = write;
}

void Reactor::closePeer(Peer& peer) {
    if (peer.descriptor < 0) return;
#if defined(UMQ_KQUEUE_REACTOR)
    // Closing the descriptor already drops its kevents; deleting first just
    // keeps the queue free of events we would have to skip.
    struct kevent changes[2];
    EV_SET(&changes[0], peer.descriptor, EVFILT_READ, EV_DELETE, 0, 0, nullptr);
    EV_SET(&changes[1], peer.descriptor, EVFILT_WRITE, EV_DELETE, 0, 0, nullptr);
    (void)::kevent(loopDescriptor, changes, 2, nullptr, 0, nullptr);
#else
    (void)::epoll_ctl(loopDescriptor, EPOLL_CTL_DEL, peer.descriptor, nullptr);
#endif
    peers.erase(peer.descriptor);
    ::close(peer.descriptor);
    peer.descriptor = -1;
    peer.busy = false;
    peer.input.clear();
    peer.inputOffset = 0;
    peer.output.clear();
    peer.outputOffset = 0;
    peer.wantRead = false;
    peer.wantWrite = false;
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
            // A failed or expired SASL session is closed after the (possibly
            // empty) response is flushed, exactly like the blocking path.
            if (completion.peer->session.authenticationFailed) completion.closeAfter = true;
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
