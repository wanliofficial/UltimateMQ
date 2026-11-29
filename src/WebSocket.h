#ifndef WEBSOCKET_H
#define WEBSOCKET_H
#pragma once

#include "Transport.h"
#include "TLS.h"
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace MQTT {

//! The WebSocket subprotocol name every MQTT-over-WebSocket client offers
//! (OASIS MQTT 3.1.1 §6 / MQTT 5 §7.1.2).
constexpr const char *WEBSOCKET_SUBPROTOCOL = "mqtt";

/*!
 * MQTT carried in WebSocket binary frames (RFC 6455). The transport wraps the
 * (already accepted, optionally TLS-wrapped) socket transport and adds two
 * layers:
 *
 *  1. the HTTP Upgrade handshake, including the Sec-WebSocket-Accept digest
 *     and the "mqtt" subprotocol negotiation;
 *  2. frame (de)composition, so the connection code above keeps reading a
 *     plain MQTT byte stream: readSome() hands out the payload of assembled
 *     binary messages and writeAll() frames whatever it is given.
 *
 * Text frames are not part of the MQTT binding; a client sending one gets a
 * CLOSE 1003 and the connection ends as an orderly close for the code above.
 */
class WebSocketTransport : public ClientTransport {
public:
    //! Takes ownership of the socket transport (plain or TLS). The HTTP
    //! handshake runs in handshake(), after any TLS handshake it delegates.
    //! \p maxMessageBytes caps how much of one (possibly dribbled) WebSocket
    //! message may be buffered before the peer is closed with 1009. The
    //! server passes the broker's Maximum Packet Size plus framing slack, so
    //! a peer cannot buffer 16x the advertised packet cap by announcing a
    //! huge frame; the historical default keeps the 16 MiB ceiling.
    explicit WebSocketTransport(std::unique_ptr<SecureTransport> inner,
                                size_t maxMessageBytes = 16 * 1024 * 1024);
    ~WebSocketTransport() override = default;
    WebSocketTransport(const WebSocketTransport &) = delete;
    WebSocketTransport &operator=(const WebSocketTransport &) = delete;

    int fd() const override { return inner_->fd(); }
    //! The HTTP Upgrade is itself a handshake, so this is always true.
    bool TLSEnabled() const override { return true; }
    bool handshake(std::string *error = nullptr) override;
    std::string peerIdentity() const override { return inner_->peerIdentity(); }
    bool peerVerified() const override { return inner_->peerVerified(); }

    int readable(int timeoutMs) override;
    ssize_t readSome(uint8_t *buf, size_t max) override;
    bool writeAll(const uint8_t *buf, size_t len) override;

    //! Non-blocking write of one whole unit (a complete masked BINARY frame);
    //! see ClientTransport::writeSome.
    ssize_t writeSome(const uint8_t *buf, size_t len) override;
    //! Unsent raw frame bytes, including framing, retained after a would-block.
    size_t pendingWriteBytes() const override {
        return pendingWriteBytes_.load(std::memory_order_relaxed);
    }
    void teardown() override;
    //! Wake the owning reader without touching WebSocket assembly state.
    void interrupt() override { inner_->interrupt(); }

    //! The subprotocol negotiated in the handshake (empty when the client
    //! offered none; then no Sec-WebSocket-Protocol header is answered).
    const std::string &subprotocol() const { return subprotocol_; }

private:
    //! Read more raw bytes from the socket into raw_. Returns false on close
    //! or error.
    bool fillRawBuffer();
    //! Parse one complete frame out of raw_, updating the message assembly
    //! state. Returns false when the peer is gone or the framing is invalid.
    bool nextFrame();
    //! Send one frame with \p opcode and the given payload (unmasked: only
    //! clients mask). Blocks until the whole frame is out (writeAll path).
    bool sendFrame(uint8_t opcode, const uint8_t *payload, size_t len);
    //! Build one complete frame (header + payload) into a byte vector.
    static std::vector<uint8_t> buildFrame(uint8_t opcode, const uint8_t *payload,
                                           size_t len);
    //! Non-blocking counterpart: queues \p payload as a frame after any pending
    //! tail, then flushes what the socket takes, retaining the rest. Returns
    //! true when the frame was accepted (flushed or safely retained), false on a
    //! dead peer. Used by writeSome() so FLOWMQ_WRITE_BUFFER works over WS/WSS.
    bool sendFrameNonBlocking(uint8_t opcode, const uint8_t *payload, size_t len);
    //! Try to push pendingFrame_ out. Returns 1 = fully flushed, 0 = would-block
    //! with a tail retained, -1 = peer gone.
    int flushPending();
    void updatePendingWriteBytes() {
        pendingWriteBytes_.store(pendingFrame_.size(), std::memory_order_relaxed);
    }
    //! Best-effort CLOSE frame (unless one was already sent).
    void sendClose(uint16_t status);
    //! Best-effort CLOSE frame carrying an explicit body (possibly empty), used
    //! to echo a peer's status code/reason. Honours pendingFrame_ ordering and
    //! the one-CLOSE-per-connection rule shared with sendClose().
    void sendCloseFrame(const uint8_t *payload, size_t len);

    std::unique_ptr<SecureTransport> inner_;
    //! Per-message inbound buffering cap (see the constructor comment).
    size_t maxMessageBytes_;
    std::string subprotocol_;
    //! Raw bytes read from the socket but not yet parsed into frames
    std::vector<uint8_t> raw_;
    //! Payload of the binary message currently being assembled
    std::vector<uint8_t> message_;
    size_t messagePos_ = 0;
    //! True while a fragmented binary message is in progress (a BINARY data
    //! frame with FIN clear has been seen, awaiting CONTINUATION frames). RFC
    //! 6455 §5.4: a CONTINUATION frame must follow an open fragment, and a new
    //! data frame must not start one; without this a stray CONTINUATION (or a
    //! BINARY that interrupts a fragment) would be silently accepted.
    bool fragmenting_ = false;
    bool closedByPeer_ = false;
    bool closeSent_ = false;
    //! True only once the HTTP upgrade completed and the 101 was sent. A CLOSE
    //! frame is meaningful solely inside an established WebSocket session; on a
    //! rejected upgrade the peer is still speaking HTTP, so teardown must not
    //! append WebSocket framing to the plain HTTP error response.
    bool established_ = false;
    //! Raw frame bytes a would-block left unsent (header + payload already
    //! framed). writeSome() flushes these before framing a new unit; because the
    //! frame header must not be re-prepended on a retry, a partial send is held
    //! here rather than reported as a short payload count.
    std::vector<uint8_t> pendingFrame_;
    std::atomic<size_t> pendingWriteBytes_{0};
};

} // namespace MQTT

#endif
