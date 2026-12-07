#include <string>
#include <cstdint>
#include <functional>
#include <iostream>
#include "MQTT.h"
#include "Topic.h"
#include "Session.h"
#include "Broker.h"
#include "Message.h"
#include "Log.h"

namespace MQTT {

Session::Session(Broker *broker, const std::string &clientId, bool cleanStart)
    : clientId(clientId), cleanStart(cleanStart), broker(broker) {
    if (broker) {
        auth = broker->getAuth();
    }
}

Session::~Session() = default;

void Session::connect(const std::shared_ptr<Session> &self, bool persistent) {
    if (broker) {
        broker->connectSession(self, nullptr, persistent);
    } else {
        connectLocked(self, persistent);
    }
}

void Session::connectLocked(const std::shared_ptr<Session> &self, bool persistent) {
    this->persistent = persistent;
    connected = true;
    // A live session never expires: cancel any disconnect-time expiry
    clearExpiry();
    if (broker) {
        auth = broker->getAuth();
    }
    // The broker keeps a strong reference so the session (and its in-flight
    // state) can outlive the TCP connection for a later reconnect
    broker->insertSession(clientId, self);
    // A persistent session is durable state from now on
    if (persistent) {
        broker->notifyStateChanged();
    }
    logDebug("session connected: %s (persistent=%d)", clientId.c_str(), (int)persistent);
}

Session::Snapshot Session::snapshot() const {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    Snapshot snapshot;
    snapshot.clientId = clientId;
    snapshot.username = username;
    snapshot.nextPacketId = packetId;
    snapshot.subscriptions = subscriptions;
    snapshot.inflight.reserve(inflightMessages.size());
    for (const auto &entry : inflightMessages) {
        if (entry.second) {
            snapshot.inflight.emplace_back(entry.first, *entry.second);
        }
    }
    snapshot.inflightIdentifiers = inflightIdentifiers;
    snapshot.awaitingPubrel = awaitingPubrel;
    snapshot.pendingPubrel = pendingPubrel;
    for (const auto &blocked : blockedDeliveries) {
        snapshot.blocked.push_back(blocked.message);
    }
    if (hasExpiry) {
        const auto left = std::chrono::duration_cast<std::chrono::seconds>(
                              expiryDeadline - std::chrono::steady_clock::now()).count();
        snapshot.expiryRemainingSeconds = left < 0 ? 0 : left;
    }
    return snapshot;
}

void Session::restore(const Snapshot &snapshot) {
    {
        std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
        username = snapshot.username;
        // A restored session was persistent by definition
        persistent = true;
        packetId = snapshot.nextPacketId == 0 ? 1 : snapshot.nextPacketId;
        subscriptions = snapshot.subscriptions;
        inflightMessages.clear();
        inflightIdentifiers = snapshot.inflightIdentifiers;
        for (const auto &entry : snapshot.inflight) {
            inflightMessages[entry.first] = std::make_shared<Message>(entry.second);
        }
        awaitingPubrel = snapshot.awaitingPubrel;
        pendingPubrel = snapshot.pendingPubrel;
        blockedDeliveries.clear();
        for (const auto &m : snapshot.blocked) {
            Message copy = m;
            blockedDeliveries.emplace_back(std::move(copy), /*packetId=*/0, copy.qos);
        }
        // Re-arm the disconnect-time expiry from the remaining interval that
        // was written at snapshot time; a restart must not extend the session's
        // lifetime (MQTT-3.1.2-11).
        if (snapshot.expiryRemainingSeconds >= 0) {
            expiryDeadline = std::chrono::steady_clock::now() +
                             std::chrono::seconds(snapshot.expiryRemainingSeconds);
            hasExpiry = true;
        } else {
            hasExpiry = false;
        }
        // The restored queues carry bytes that must be reflected in the live
        // queued-bytes gauge.
        syncQueuedBytesLocked();
    }
    connected = false;
}

void Session::setMutateCallback(std::function<void()> callback) {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    mutateCallback = std::move(callback);
}

void Session::notifyMutation() {
    // Called with deliveryMutex held. The callback only flips an atomic flag, so
    // it can never re-enter the session or block on another lock.
    if (mutateCallback) {
        mutateCallback();
    }
}

bool Session::close(const std::shared_ptr<Client> &client, bool endSession) {
    return broker->closeSession(shared_from_this(), client, endSession);
}

bool Session::closeLocked(const std::shared_ptr<Client> &client, bool endSession) {
    std::function<void()> notify;
    std::map<std::string, SubscriptionOptions> filters;
    const bool drop = !persistent || endSession;
    {
        std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
        if (this->client != client) {
            return false;
        }
        this->client.reset();
        connected = false;
        if (drop) {
            countHeldDeliveriesLocked();
            pendingDeliveries.clear();
            blockedDeliveries.clear();
            inflightMessages.clear();
            inflightIdentifiers.clear();
            awaitingPubrel.clear();
            pendingPubrel.clear();
            syncQueuedBytesLocked();
            filters.swap(subscriptions);
        }
        notify = std::move(onDisconnect);
        onDisconnect = nullptr;
    }
    if (drop) {
        removeSubscriptions(filters);
        broker->forgetSession(this);
    }
    broker->notifyStateChanged();
    logDebug("session closed: %s (persistent=%d)", clientId.c_str(), (int)persistent);
    if (notify) {
        notify();
    }
    return true;
}

void Session::removeSubscriptions(const std::map<std::string, SubscriptionOptions> &filters) {
    // Drop this client from the broker routing tables. Called without any
    // session lock so that the Broker -> Session lock order is preserved.
    for (const auto &entry : filters) {
        const std::string &filter = entry.first;
        if (Topic::isShared(filter)) {
            auto [group, realTopicFilter] = Topic::splitShared(filter);
            broker->sharedUnsubscribe(clientId, realTopicFilter, group);
        } else {
            broker->unsubscribe(clientId, filter);
        }
    }
}

uint64_t Session::countHeldDeliveriesLocked() {
    const uint64_t lost = static_cast<uint64_t>(pendingDeliveries.size()) +
                          static_cast<uint64_t>(blockedDeliveries.size()) +
                          static_cast<uint64_t>(inflightMessages.size());
    if (lost > 0 && broker) {
        broker->incrementMessagesDropped(lost);
    }
    return lost;
}

size_t Session::queuedBytesApprox() const {
    // Directional, allocator-independent estimate: the payload plus the topic
    // name of every undelivered message. Both grow with the traffic a consumer
    // is falling behind on, which is what the gauge is meant to show. Property
    // storage and container overhead are intentionally excluded.
    size_t total = 0;
    for (const auto &d : pendingDeliveries) {
        total += d.message.payload.size() + d.message.topic.size();
    }
    for (const auto &d : blockedDeliveries) {
        total += d.message.payload.size() + d.message.topic.size();
    }
    for (const auto &[id, message] : inflightMessages) {
        total += message->payload.size() + message->topic.size();
    }
    return total;
}

void Session::syncQueuedBytesLocked() {
    if (!broker) {
        return;
    }
    // Reconcile the gauge with reality by recounting the whole queue set and
    // applying only the difference from what this session last reported. This
    // stays exact no matter how the containers changed (enqueue, flush, drop,
    // clear, restore, reconnect), because it never assumes a particular delta:
    // it derives it from the current contents. Called with deliveryMutex held;
    // adjustQueuedBytes touches only the broker's atomic gauge, so it takes no
    // broker lock and cannot deadlock against the broker-lock fan-out path.
    const size_t now = queuedBytesApprox();
    const int64_t delta = static_cast<int64_t>(now) - static_cast<int64_t>(reportedQueuedBytes);
    if (delta != 0) {
        reportedQueuedBytes = static_cast<uint64_t>(now);
        broker->adjustQueuedBytes(delta);
    }
}

void Session::discard(bool publishWill) {
    auto finish = broker->discardSession(shared_from_this(), publishWill);
    finish();
}

std::function<void()> Session::discardLocked(bool publishWill) {
    logDebug("session discarded: %s", clientId.c_str());
    std::shared_ptr<Client> previous;
    std::function<void()> notify;
    std::map<std::string, SubscriptionOptions> filters;
    {
        std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
        // A discard throws away everything the session was holding for the
        // client: the offline/ready buffer (pendingDeliveries), messages parked
        // under Receive Maximum (blockedDeliveries), and QoS 1/2 messages sent
        // but not yet acknowledged (inflightMessages). Every one of those is a
        // genuine loss, so it is counted in the backpressure drop metric rather
        // than vanishing silently -- this is what makes a connection torn down
        // for a full/stalled outbound write buffer observable as lost deliveries.
        countHeldDeliveriesLocked();
        // Throw away everything: subscriptions, offline buffer and inflight
        filters.swap(subscriptions);
        pendingDeliveries.clear();
        blockedDeliveries.clear();
        inflightMessages.clear();
        inflightIdentifiers.clear();
        awaitingPubrel.clear();
        pendingPubrel.clear();
        // Everything the session was holding is gone; reconcile the gauge down to
        // this session's (now zero) contribution.
        syncQueuedBytesLocked();
        previous = std::move(client);
        notify = std::move(onDisconnect);
        onDisconnect = nullptr;
    }
    connected = false;
    removeSubscriptions(filters);
    broker->forgetSession(this);
    // The session is gone: drop it from the durable state as well
    broker->notifyStateChanged();
    return [previous = std::move(previous), notify = std::move(notify),
            publishWill]() mutable {
        if (previous) {
            previous->onSuperseded(publishWill);
        }
        if (notify) {
            notify();
        }
    };
}

void Session::armExpiry(std::chrono::seconds seconds) {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    if (seconds.count() <= 0) {
        hasExpiry = false;
        return;
    }
    expiryDeadline = std::chrono::steady_clock::now() + seconds;
    hasExpiry = true;
}

void Session::clearExpiry() {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    hasExpiry = false;
}

bool Session::isExpired(std::chrono::steady_clock::time_point now) const {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    return hasExpiry && now >= expiryDeadline;
}

ReasonCode Session::publish(uint16_t packetId, const Message &message, bool duplicate) {
    // Tag the message with this session's ClientID so the fan-out can honour the
    // MQTT 5 No Local option: a subscriber that opted in must not receive its
    // own publications, retained ones included (MQTT-3.8.3-3). Set for every
    // inbound publish; a restored (durable) message never goes through here, so
    // its originator stays empty.
    Message outgoing = message;
    outgoing.originClientId = clientId;
    if (outgoing.qos == QoS::QOS_2) {
        {
            std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
            // A QoS 2 flow is complete only once the client's PUBREL has been
            // answered. A second PUBLISH reusing that identifier would start a
            // flow whose PUBREL could never be paired, so MQTT-3.3.4-1 forbids
            // it; report PACKET_IDENTIFIER_IN_USE (0x91) without re-routing.
            if (awaitingPubrel.count(packetId) > 0) {
                // A DUP retransmit (the client did not get our PUBREC) is NOT a
                // new identifier clash: the flow is already in progress. Do not
                // re-route the message, but tell the caller to resend PUBREC
                // with SUCCESS (MQTT-4.3.3-1). Returning anything else would
                // look like a hard error to a client that is simply retrying.
                if (duplicate) {
                    return ReasonCode::SUCCESS;
                }
                return ReasonCode::PACKET_IDENTIFIER_IN_USE;
            }
            // Reserve the identifier BEFORE routing. Routing releases the
            // deliveryMutex, and during a takeover the old connection's thread
            // can be mid-publish while the new one publishes the same id: with
            // a check-then-act gap both would pass the count above and the
            // message would fan out twice, defeating exactly once (MQTT-4.3.3).
            awaitingPubrel.insert(packetId);
        }
        try {
            broker->publish(outgoing);
        } catch (...) {
            // The flow never started; do not strand the reservation, or the
            // client's PUBLISH retries would be answered 0x91 forever.
            std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
            awaitingPubrel.erase(packetId);
            throw;
        }
        {
            std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
            notifyMutation();
        }
        return ReasonCode::SUCCESS;
    }
    broker->publish(outgoing);
    return ReasonCode::SUCCESS;
}

ReasonCode Session::admitInbound(const Message& message, uint16_t packetId) {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    // MQTT-4.9.0-2: a sender must not have more than Receive Maximum QoS 1/2
    // PUBLISH packets in flight at once. The broker advertises its own limit
    // in CONNACK; exceeding it is a Protocol Error. The window covers both
    // legs: an inbound QoS 2 flow occupies a slot until its PUBREL arrives
    // (awaitingPubrel), an inbound QoS 1 flow until its PUBACK arrives.
    const size_t outstanding = awaitingPubrel.size() + inboundQoS1.size();
    if (outstanding >= inboundReceiveMaximum) {
        logDebug("client %s: inbound Receive Maximum %u exceeded; refusing packet id %u",
                 clientId.c_str(), inboundReceiveMaximum, packetId);
        return ReasonCode::RECEIVE_MAXIMUM_EXCEEDED;
    }
    if (message.qos == QoS::QOS_2) {
        // The reservation itself happens in publish() (before routing, to
        // close the takeover race); here it only has to fit the window.
        return ReasonCode::SUCCESS;
    }
    inboundQoS1.insert(packetId);
    return ReasonCode::SUCCESS;
}

void Session::releaseInbound(uint16_t packetId) {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    inboundQoS1.erase(packetId);
}

void Session::puback(uint16_t packetId) {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    inboundQoS1.erase(packetId);
    const auto it = inflightMessages.find(packetId);
    // PUBACK completes only the QoS 1 exchange (MQTT-3.4.2 / MQTT-4.3.2-3).
    if (it == inflightMessages.end() || it->second->qos != QoS::QOS_1) {
        return;
    }
    inflightMessages.erase(it);
    inflightIdentifiers.erase(packetId);
    // The acknowledged message's bytes left the inflight set; reconcile the
    // gauge (its queued copy was already handed to the client by flush()).
    syncQueuedBytesLocked();
    notifyMutation();
    releaseBlocked();
}

std::optional<ReasonCode> Session::pubrec(uint16_t packetId, ReasonCode clientReason) {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    // A PUBREC with a Reason Code of 0x80 or greater means the client refused the
    // message. The flow ends there: the PUBLISH counts as acknowledged and must
    // never be retransmitted, so the identifier is released at once, no PUBREL is
    // sent, and nothing is remembered for a resume (MQTT-4.3.3 / MQTT-4.4.0-2).
    const bool rejected = static_cast<uint8_t>(clientReason) >= 0x80;
    const auto it = inflightMessages.find(packetId);
    // PUBREC acknowledges receipt only in the QoS 2 exchange (MQTT-3.5.2 /
    // MQTT-4.3.3-8); it must not consume a QoS 1 delivery with the same id.
    if (it == inflightMessages.end() || it->second->qos != QoS::QOS_2) {
        if (rejected) {
            return std::nullopt;
        }
        return ReasonCode::PACKET_IDENTIFIER_NOT_FOUND;
    }
    inflightMessages.erase(it);
    inflightIdentifiers.erase(packetId);
    // The PUBLISH is acknowledged; from now on only the PUBREL/PUBCOMP leg
    // of the QoS 2 flow is outstanding. Remember it so a resume can re-send
    // the PUBREL if the connection drops before the PUBCOMP (MQTT-4.4.0-1).
    // A rejected message has no such leg, so its id is not remembered.
    // Either way the inflight copy's bytes left the held set; reconcile.
    syncQueuedBytesLocked();
    if (!rejected) {
        pendingPubrel.insert(packetId);
    }
    notifyMutation();
    releaseBlocked();
    if (rejected) {
        return std::nullopt;
    }
    return ReasonCode::SUCCESS;
}

ReasonCode Session::pubrel(uint16_t packetId) {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    if (awaitingPubrel.erase(packetId) > 0) {
        notifyMutation();
        return ReasonCode::SUCCESS;
    }
    // A PUBREL for an identifier that started no QoS 2 flow (MQTT-4.3.3-5).
    return ReasonCode::PACKET_IDENTIFIER_NOT_FOUND;
}

void Session::pubcomp(uint16_t packetId) {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    // PUBCOMP responds to PUBREL, so only the QoS 2 PUBREL-wait state may be
    // completed (MQTT-3.7.2 / MQTT-4.3.3-5). An early PUBCOMP must not consume
    // either a QoS 1 delivery or the original QoS 2 PUBLISH state.
    if (pendingPubrel.erase(packetId) == 0) {
        return;
    }
    syncQueuedBytesLocked();
    notifyMutation();
    releaseBlocked();
}

void Session::retransmitInflight(uint16_t packetId) {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    auto it = inflightMessages.find(packetId);
    if (it == inflightMessages.end()) {
        return;
    }
    // Keep the message and its identifier outstanding; only queue it again
    // (as a DUP retransmission) so the client can complete the flow.
    Message outgoing = *it->second;
    outgoing.dup = true;
    SubscriptionIdentifiers identifiers;
    auto idIt = inflightIdentifiers.find(packetId);
    if (idIt != inflightIdentifiers.end()) {
        identifiers = idIt->second;
    }
    pendingDeliveries.emplace_back(std::move(outgoing), packetId, it->second->qos, identifiers,
                                   ++deliverySequence);
    // The retransmission occupies the in-memory queue again; reconcile the gauge.
    syncQueuedBytesLocked();
}

void Session::subscribe(const std::string &topicFilter, const SubscriptionOptions &options) {
    {
        std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
        subscriptions[topicFilter] = options;
        notifyMutation();
    }
    if (Topic::isShared(topicFilter)) {
        auto [group, realTopicFilter] = Topic::splitShared(topicFilter);
        broker->sharedSubscribe(clientId, realTopicFilter, group);
    } else {
        broker->subscribe(clientId, topicFilter);
    }
}

bool Session::hasSubscription(const std::string &topicFilter) {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    return subscriptions.find(topicFilter) != subscriptions.end();
}

size_t Session::getSubscriptionCount() {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    return subscriptions.size();
}

size_t Session::getInflightCount() {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    // Both legs occupy a Receive Maximum slot (MQTT-4.9 / MQTT-3.1.2-26): a QoS 1
    // message stays in inflightMessages until its PUBACK; a QoS 2 message moves to
    // pendingPubrel once the PUBREL is sent and stays there until the PUBCOMP.
    return inflightMessages.size() + pendingPubrel.size();
}

size_t Session::getSharedSubscriptionCount() {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    size_t count = 0;
    for (const auto &[filter, options] : subscriptions) {
        if (Topic::isShared(filter)) {
            ++count;
        }
    }
    return count;
}

bool Session::unsubscribe(const std::string &topicFilter) {
    bool removed = false;
    {
        std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
        if (subscriptions.erase(topicFilter) > 0) {
            notifyMutation();
            removed = true;
        }
    }
    if (Topic::isShared(topicFilter)) {
        auto [group, realTopicFilter] = Topic::splitShared(topicFilter);
        broker->sharedUnsubscribe(clientId, realTopicFilter, group);
    } else {
        broker->unsubscribe(clientId, topicFilter);
    }
    // The caller reports Success or No Subscription Existed in the MQTT 5
    // UNSUBACK (MQTT-3.11.3), so it needs to know whether one was removed.
    return removed;
}

void Session::bindClient(const std::shared_ptr<Client>& client) {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    this->client = client;
    // A reconnecting client abandons whatever it was still owed: those undelivered
    // messages leave this session's queue and the gauge must reflect that.
    if (!pendingDeliveries.empty()) {
        pendingDeliveries.clear();
        syncQueuedBytesLocked();
    }
}

bool Session::shouldPublishWillOnTakeover(bool newCleanStart) const {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    return newCleanStart || !persistent || !client || client->willDelayInterval() == 0;
}

void Session::resume(const std::shared_ptr<Client>& client, bool persistent) {
    auto finish = broker->resumeSession(shared_from_this(), client, persistent);
    finish();
}

std::function<void()> Session::resumeLocked(const std::shared_ptr<Client>& client,
                                             bool persistent) {
    std::shared_ptr<Client> previous;
    bool publishWill = false;
    std::vector<uint16_t> awaitingRel;
    std::vector<uint16_t> outgoingRel;
    {
        std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
        previous = std::move(this->client);
        publishWill = !this->persistent || !previous || previous->willDelayInterval() == 0;
        // The Will decision belongs to the old connection's Session Expiry.
        // Apply the new connection's value only after making that decision.
        this->persistent = persistent;
        this->client = client;
        // The session is live again: it no longer has a pending expiry and it is
        // connected again (a resumed session must count as an active client).
        hasExpiry = false;
        connected = true;
        // A QoS>0 message buffered while the session was offline is already in
        // BOTH inflightMessages and pendingDeliveries. Re-queueing it below
        // would hand the new client two copies (the original plus a DUP).
        // Remember the ids that still have an undelivered copy and leave those
        // alone: only a message that left the queue (was sent) but was never
        // acknowledged needs a DUP retransmission.
        std::set<uint16_t> queuedIds;
        for (const auto& delivery : pendingDeliveries) {
            if (delivery.qos != QoS::QOS_0) {
                queuedIds.insert(delivery.packetId);
            }
        }
        // §4.6: every QoS>0 PUBLISH leaves the client in the order the original
        // packets were sent. Messages that were delivered but never acknowledged
        // were sent before anything queued while the session was offline, so the
        // retransmissions go in front of the offline buffer instead of being
        // appended behind it (they also keep their original packet identifiers).
        std::vector<Delivery> retransmissions;
        retransmissions.reserve(inflightMessages.size());
        for (const auto& [id, stored] : inflightMessages) {
            if (queuedIds.count(id) > 0) {
                continue;
            }
            Message outgoing = *stored;
            outgoing.dup = true;
            // Echo the original subscription identifiers on the retransmitted
            // PUBLISH (MQTT-3.3.4-3 applies to retransmissions too).
            SubscriptionIdentifiers identifiers;
            auto idIt = inflightIdentifiers.find(id);
            if (idIt != inflightIdentifiers.end()) {
                identifiers = idIt->second;
            }
            retransmissions.emplace_back(std::move(outgoing), id, stored->qos, identifiers);
        }
        pendingDeliveries.insert(pendingDeliveries.begin(),
                                 std::make_move_iterator(retransmissions.begin()),
                                 std::make_move_iterator(retransmissions.end()));
        // MQTT-4.9.0-2: now that the client's real Receive Maximum is known, trim
        // the queue back to the window before flushing. Retransmissions still
        // occupy their original slots and stay ahead of the offline buffer (§4.6);
        // any excess QoS>0 deliveries, including retransmissions, are demoted.
        reflowToReceiveMaximum();
        // The container stays in send order: retransmissions precede the offline
        // buffer because their originals were sent first. Promote blocked messages
        // only after the outstanding window has been brought back within its cap.
        releaseBlocked();
        // Inbound QoS 2: the broker sent PUBREC but never got the matching PUBREL
        // before the connection dropped. Remembering only the packet id is
        // enough (the payload already reached the subscribers), so re-send the
        // PUBREC now and let the client complete the flow with its PUBREL
        // (MQTT-4.3.2-2 / MQTT-4.4.0-1).
        awaitingRel.assign(awaitingPubrel.begin(), awaitingPubrel.end());
        // Outbound QoS 2: the broker sent PUBREL but never got the PUBCOMP
        // before the connection dropped. Re-send the PUBREL now so the client
        // can finish the flow (MQTT-4.4.0-1); the PUBLISH itself was already
        // delivered, so only the PUBREL/PUBCOMP leg is outstanding.
        outgoingRel.assign(pendingPubrel.begin(), pendingPubrel.end());
    }
    return [previous = std::move(previous), client, awaitingRel = std::move(awaitingRel),
            outgoingRel = std::move(outgoingRel), publishWill]() mutable {
        if (previous) {
            // Tell the connection that lost the session to release it.
            previous->onSuperseded(publishWill);
        }
        for (uint16_t id : awaitingRel) {
            client->sendPubrec(id);
        }
        for (uint16_t id : outgoingRel) {
            client->sendPubrel(id);
        }
    };
}

void Session::setDisconnectCallback(std::function<void()> callback) {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    onDisconnect = std::move(callback);
}

void Session::deliver(const std::vector<std::string> &filters, const Message &message) {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);

    // Enforce read access on the concrete topic, never on the filter: a filter
    // can be broader than the ACL rule that grants it ("#" under
    // "sensors/#"), and checking the filter would deny every such delivery.
    if (auth && auth->isForbidden(username, message.topic, /*write=*/false)) {
        logDebug("session %s: denied read on %s (acl)", clientId.c_str(), message.topic.c_str());
        return;
    }

    // MQTT-3.3.2-9: a message past its expiry must not be delivered to a new
    // subscriber (the fan-out queue is full of live subscribers, so this drops
    // only this one stale copy).
    if (message.isExpired(std::chrono::steady_clock::now())) {
        logDebug("session %s: dropping expired message on %s", clientId.c_str(),
                 message.topic.c_str());
        return;
    }

    // Several of this session's subscriptions can match the same message. The
    // broker delivers one copy for all of them, so the options of every
    // matching subscription have to be combined (MQTT-3.3.4-2/-3/-4/-5):
    //  * the copy goes out at the highest Maximum QoS of the matching
    //    subscriptions, not at the QoS of whichever one was found first;
    //  * it carries the identifier of every subscription that has one, with
    //    repeats kept because two subscriptions may share an identifier;
    //  * No Local suppresses the copy only when every matching subscription
    //    asked for it, since the others still want their own message;
    //  * Retain As Published is honoured if any matching subscription asked
    //    for it.
    QoS maximumQos = QoS::QOS_0;
    bool retainAsPublished = false;
    bool anyRequestedNoLocal = false;
    bool allRequestedNoLocal = true;
    bool matched = false;
    SubscriptionIdentifiers identifiers;
    for (const auto &filter : filters) {
        auto it = subscriptions.find(filter);
        if (it == subscriptions.end()) {
            // Unsubscribed between the match and the delivery: not a
            // subscription of this session any more.
            continue;
        }
        const SubscriptionOptions &options = it->second;
        matched = true;
        if (options.maximumQos > maximumQos) {
            maximumQos = options.maximumQos;
        }
        retainAsPublished = retainAsPublished || options.retainAsPublished;
        if (options.noLocal) {
            anyRequestedNoLocal = true;
        } else {
            allRequestedNoLocal = false;
        }
        if (options.subscriptionIdentifier != 0) {
            identifiers.push_back(options.subscriptionIdentifier);
        }
    }
    if (!matched) {
        return;
    }
    // MQTT-3.8.3-3: a subscription with the No Local option set must not
    // receive messages this same client published. Compare the stored origin
    // ClientID, which is stable across reconnects (and safe for retained copies
    // whose publishing session may already be gone).
    if (allRequestedNoLocal && anyRequestedNoLocal &&
        message.originClientId == clientId) {
        logDebug("session %s: skipping own message on %s (no local)",
                 clientId.c_str(), message.topic.c_str());
        return;
    }

    QoS qos = message.qos < maximumQos ? message.qos : maximumQos;

    Message outgoing = message;
    outgoing.dup = false;
    if (!retainAsPublished) {
        // MQTT-3.3.1-8: when forwarding a live message the retain flag is cleared
        // unless the subscription asked for retain-as-published
        outgoing.retain = false;
    }
    pushDelivery(outgoing, qos, identifiers);
}

void Session::deliverRetained(const std::string &topicFilter, const SubscriptionOptions &options,
                              bool isNewSubscription) {
    if (options.retainHandling == RetainHandling::DO_NOT_SEND_RETAINED_MESSAGES) {
        return;
    }

    // Enforce read access per retained topic below: an unauthorized client must
    // not learn that a retained message exists on a topic it may not read. A
    // filter can be broader than the rule that actually grants it, so the check
    // uses each concrete topic, not the subscription filter.

    // Snapshot the retained messages under the broker lock (never while holding
    // the session lock, to keep Broker -> Session lock ordering)
    auto retained = broker->snapshotRetained();

    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    if (options.retainHandling == RetainHandling::SEND_RETAINED_MESSAGES_AT_SUBSCRIBE_IF_NEW &&
        !isNewSubscription) {
        return;
    }
    for (const auto &[topic, message] : retained) {
        if (!Topic::match(topic, topicFilter)) {
            continue;
        }
        if (auth && auth->isForbidden(username, topic, /*write=*/false)) {
            logDebug("session %s: denied read on %s (acl, retained)", clientId.c_str(), topic.c_str());
            continue;
        }
        // MQTT-3.3.2-9: a retained message past its expiry is stale; do not
        // deliver it (and the broker purges it from the retained set on sweep).
        if (message.isExpired(std::chrono::steady_clock::now())) {
            logDebug("session %s: skipping expired retained message on %s", clientId.c_str(), topic.c_str());
            continue;
        }
        // MQTT-3.8.3-3: No Local also applies to retained messages a new
        // subscription unlocks - a No Local subscriber must not be handed its own
        // retained publication back on the subscribe. Match on the stored origin
        // ClientID (empty for a restored retained copy, which has no originator).
        if (options.noLocal && !message.originClientId.empty() &&
            message.originClientId == clientId) {
            logDebug("session %s: skipping own retained message on %s (no local)",
                     clientId.c_str(), topic.c_str());
            continue;
        }
        Message outgoing = message;
        // MQTT-3.3.1-8: RETAIN=1 when sent because of a new subscription.
        // MQTT-3.3.1-9: RETAIN=0 when sent because of an established subscription
        // (re-subscribe with retainHandling=0), regardless of the stored flag.
        outgoing.retain = isNewSubscription;
        QoS qos = message.qos < options.maximumQos ? message.qos : options.maximumQos;
        // A retained delivery caused by this subscription also carries its
        // identifier (MQTT-3.3.4-3 covers every publish the subscription causes).
        SubscriptionIdentifiers identifiers;
        if (options.subscriptionIdentifier != 0) {
            identifiers.push_back(options.subscriptionIdentifier);
        }
        pushDelivery(outgoing, qos, identifiers);
    }
}

void Session::pushDelivery(const Message &message, QoS qos,
                           const SubscriptionIdentifiers &subscriptionIdentifiers) {
    // Bound the per-session queue: a persistent session that stays offline
    // would otherwise grow without limit. Blocked messages count toward the cap
    // too, so flow control cannot bypass it. What happens at the cap depends on
    // the backpressure policy: drop the incoming message (DropNewest, the
    // default and historical behaviour) or evict the oldest buffered message to
    // keep the newest (DropOldest, opt-in FLOWMQ_QUEUE_DROP=oldest).
    if (pendingDeliveries.size() + blockedDeliveries.size() >= MAX_QUEUED_MESSAGES) {
        if (broker) {
            broker->incrementMessagesDropped();
        }
        if (queueDropPolicy == QueueDropPolicy::DropNewest) {
            logDebug("session %s: queue full (%zu), dropping message on %s", clientId.c_str(),
                     pendingDeliveries.size() + blockedDeliveries.size(), message.topic.c_str());
            return;
        }
        // DropOldest: evict the globally oldest buffered delivery until there is
        // room, so the incoming (newest) message is always kept. A dropped QoS>0
        // delivery that had claimed an inflight slot releases it, so the Receive
        // Maximum window does not leak.
        while (pendingDeliveries.size() + blockedDeliveries.size() >= MAX_QUEUED_MESSAGES) {
            dropOldestQueued();
        }
    }
    const unsigned long long sequence = ++deliverySequence;
    Message outgoing = message;
    outgoing.qos = qos;
    // MQTT 5 flow control: a QoS 1/2 message may only enter the inflight set
    // while the outstanding count is below the client's Receive Maximum. Beyond
    // that it is parked in blockedDeliveries (no packet id yet) and released as
    // the client acknowledges earlier messages. QoS 0 has no acknowledgement and
    // is therefore never flow-controlled.
    // A QoS 2 PUBLISH stays outstanding until the client's PUBCOMP, not its
    // PUBREC: pubrec() moves the id from inflightMessages to pendingPubrel.
    // Both sets must be counted, or the window silently admits extra messages
    // during the PUBREL/PUBCOMP leg (MQTT-4.9).
    if (qos != QoS::QOS_0 &&
        inflightMessages.size() + pendingPubrel.size() >= receiveMaximum) {
        logDebug("session %s: receive maximum reached (%u), blocking message on %s",
                 clientId.c_str(), receiveMaximum, message.topic.c_str());
        blockedDeliveries.emplace_back(std::move(outgoing), /*packetId=*/0, qos,
                                       subscriptionIdentifiers, sequence);
        // This message now occupies the in-memory queue; reconcile the gauge.
        syncQueuedBytesLocked();
        return;
    }
    uint16_t id = 0;
    if (qos != QoS::QOS_0) {
        id = nextPacketId();
        inflightMessages[id] = std::make_shared<Message>(outgoing);
        // Remember the subscription identifiers so a later retransmission of this
        // inflight message still echoes them (MQTT-3.3.4-3).
        if (!subscriptionIdentifiers.empty()) {
            inflightIdentifiers[id] = subscriptionIdentifiers;
        }
        notifyMutation();
    }
    // Only queue while the broker lock is held (Broker::publish) or while this
    // session lock is held: flush() is then called outside of both.
    pendingDeliveries.emplace_back(std::move(outgoing), id, qos, subscriptionIdentifiers, sequence);
    // The message (and, for QoS>0, its inflight copy) now occupies the in-memory
    // queue; reconcile the gauge.
    syncQueuedBytesLocked();
}

void Session::releaseInflightIfPresent(uint16_t packetId) {
    // Forget an inflight QoS>0 message and release its window slot without
    // retransmitting it. Used when a queued copy is dropped before it was ever
    // sent (the drop-oldest policy), so the Receive Maximum window does not leak.
    // Called with deliveryMutex held.
    bool freed = false;
    if (inflightMessages.erase(packetId) > 0) {
        freed = true;
    }
    if (inflightIdentifiers.erase(packetId) > 0) {
        freed = true;
    }
    if (freed) {
        notifyMutation();
        // The inflight copy's bytes left the held set; reconcile the gauge.
        syncQueuedBytesLocked();
    }
}

void Session::dropOldestQueued() {
    // Evict the globally oldest buffered delivery: the front of pendingDeliveries
    // or the front of blockedDeliveries, whichever was inserted earlier (smaller
    // sequence). Both are FIFO in publish order; the two fronts are the only
    // candidates because any older entry would itself be a front. Called with
    // deliveryMutex held and only when the queue is non-empty.
    const bool takePending = !pendingDeliveries.empty() &&
                             (blockedDeliveries.empty() ||
                              pendingDeliveries.front().sequence <=
                                  blockedDeliveries.front().sequence);
    if (takePending) {
        const Delivery dropped = std::move(pendingDeliveries.front());
        pendingDeliveries.erase(pendingDeliveries.begin());
        // A QoS>0 message sitting in pendingDeliveries has already claimed an
        // inflight slot (it was assigned a packet id when queued). Release it or
        // the Receive Maximum window leaks. A blocked message (packetId 0) never
        // claimed a slot, so only a real id needs releasing.
        if (dropped.qos != QoS::QOS_0 && dropped.packetId != 0) {
            releaseInflightIfPresent(dropped.packetId);
        }
        logDebug("session %s: queue full, dropping oldest queued message on %s "
                 "(drop-oldest backpressure)", clientId.c_str(), dropped.message.topic.c_str());
        // A held message left the queue (and its inflight copy, if any, was just
        // released); reconcile the gauge down.
        syncQueuedBytesLocked();
        return;
    }
    const Delivery dropped = std::move(blockedDeliveries.front());
    blockedDeliveries.erase(blockedDeliveries.begin());
    logDebug("session %s: queue full, dropping oldest blocked message on %s "
             "(drop-oldest backpressure)", clientId.c_str(), dropped.message.topic.c_str());
    syncQueuedBytesLocked();
}

void Session::reflowToReceiveMaximum() {
    // Called with deliveryMutex held from resume(), after setReceiveMaximum has
    // applied the client's freshly negotiated window. A durable session buffers
    // an offline subscriber's QoS>0 messages under the protocol-default Receive
    // Maximum (65535), because the real window is only declared on reconnect
    // (setReceiveMaximum is called just before resume()). If the client then
    // reconnects with a SMALLER window, the offline buffer holds more never-sent
    // messages than the connection may have outstanding at once. flush() would
    // otherwise send them all, violating MQTT-4.9.0-2 ("The Server MUST NOT send
    // more than Receive Maximum QoS 1 and QoS 2 PUBLISH packets for which it has
    // not received PUBACK/PUBCOMP >= 0x80").
    //
    // Demote excess QoS>0 entries from pendingDeliveries back to
    // blockedDeliveries (clearing their packet id so releaseBlocked() reassigns
    // one when a slot frees). MQTT-4.9.0-2 applies to retransmissions too. Walking
    // from the back demotes the newest first, preserving send order once the
    // demoted messages are released as the client acknowledges.
    if (receiveMaximum == 0) {
        return;
    }
    size_t outstanding = inflightMessages.size() + pendingPubrel.size();
    if (outstanding <= receiveMaximum) {
        return;
    }
    for (auto it = pendingDeliveries.end(); it != pendingDeliveries.begin();) {
        if (outstanding <= receiveMaximum) {
            break;
        }
        --it;
        // MQTT-4.9.0-2 counts unacknowledged retransmissions too; QoS 0 is
        // the only delivery class that is never flow-controlled.
        if (it->qos == QoS::QOS_0) {
            continue;
        }
        // Free the inflight slot this entry held and re-queue it as blocked (no
        // id yet); releaseBlocked() will promote it once a slot frees. Inserting
        // at the front keeps the globally-oldest demoted message at the front, so
        // releaseBlocked() releases them in send order as slots free up.
        releaseInflightIfPresent(it->packetId);
        blockedDeliveries.insert(blockedDeliveries.begin(),
                                 Delivery(std::move(it->message), /*packetId=*/0,
                                          it->qos, it->subscriptionIdentifiers,
                                          it->sequence));
        it = pendingDeliveries.erase(it);
        --outstanding;
        syncQueuedBytesLocked();
    }
}

void Session::releaseBlocked() {
    // Called with deliveryMutex held after an inflight slot freed up. Promote
    // as many blocked QoS>0 messages as the window now allows: assign a packet
    // id, record it as inflight and enqueue it for sending. Any remaining stay
    // blocked until a later acknowledgement frees another slot. As in
    // pushDelivery(), pendingPubrel counts toward the window because a QoS 2
    // message awaiting PUBCOMP is still outstanding.
    while (!blockedDeliveries.empty() &&
           inflightMessages.size() + pendingPubrel.size() < receiveMaximum &&
           pendingDeliveries.size() < MAX_QUEUED_MESSAGES) {
        Delivery blocked = std::move(blockedDeliveries.front());
        blockedDeliveries.erase(blockedDeliveries.begin());
        blocked.message.qos = blocked.qos;
        uint16_t id = nextPacketId();
        blocked.packetId = id;
        inflightMessages[id] = std::make_shared<Message>(blocked.message);
        if (!blocked.subscriptionIdentifiers.empty()) {
            inflightIdentifiers[id] = blocked.subscriptionIdentifiers;
        }
        notifyMutation();
        pendingDeliveries.emplace_back(std::move(blocked.message), id, blocked.qos,
                                        blocked.subscriptionIdentifiers);
    }
    // The promotions are byte-neutral moves (blocked -> pending + inflight), so
    // this normally adjusts nothing; the recount keeps the gauge exact if the
    // window bounds admitted fewer than all blocked messages.
    syncQueuedBytesLocked();
}

void Session::flush() {
    std::vector<Delivery> deliveries;
    while (true) {
        std::shared_ptr<Client> target;
        {
            std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
            target = client;
            if (!target || pendingDeliveries.empty()) {
                // No client bound (offline persistent session): keep the queue so
                // it can be delivered when the client reconnects
                return;
            }
            deliveries.swap(pendingDeliveries);
            // The queued messages are now handed to the client: their bytes leave the
            // in-memory held set regardless of whether the socket takes them now. Sync
            // here (still under deliveryMutex) so the gauge drops at hand-off, not when
            // flush() returns and the local vector is destroyed.
            syncQueuedBytesLocked();
        }
        for (size_t index = 0; index < deliveries.size(); ++index) {
            const auto &delivery = deliveries[index];
            // Skip messages that expired while queued offline: delivering a stale
            // message to a reconnecting client would violate MQTT-3.3.2-9.
            if (delivery.message.isExpired(std::chrono::steady_clock::now())) {
                logDebug("session %s: dropping expired queued message", clientId.c_str());
                // A stale QoS>0 message must not keep its inflight slot; release it
                // so the flow-control window (Receive Maximum) does not leak.
                if (delivery.qos != QoS::QOS_0) {
                    releaseInflight(delivery.packetId);
                }
                continue;
            }
            const bool sent = target->deliver(delivery.message, delivery.packetId, delivery.qos,
                                              delivery.subscriptionIdentifiers);
            if (sent) {
                continue;
            }
            if (!target->readyForDeliveries()) {
                // Transient: the connection is not in a deliverable state - e.g. a
                // resumed session between prepareSession and CONNACK, or a
                // connection racing its own teardown. A concurrent publish reaching
                // this window used to permanently discard the whole queue,
                // including a persistent session's restored offline buffer.
                // Re-queue everything not yet attempted, in order, ahead of any
                // message that arrived while the loop ran; they flush once the
                // connection reaches CONNECTED (or on the next resume).
                std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
                pendingDeliveries.insert(pendingDeliveries.begin(),
                                         std::make_move_iterator(deliveries.begin() +
                                                                 static_cast<std::ptrdiff_t>(index)),
                                         std::make_move_iterator(deliveries.end()));
                syncQueuedBytesLocked();
                return;
            }
            if (delivery.qos != QoS::QOS_0) {
                // A connected client refused the packet: it exceeds its Maximum
                // Packet Size (MQTT-3.1.2-24) and will never fit. Free the packet
                // id and inflight slot now, or the un-acknowledgeable message would
                // occupy the flow-control window forever and block every later
                // QoS>0 delivery for this client.
                logDebug("session %s: delivery rejected, releasing packetId=%u", clientId.c_str(),
                         delivery.packetId);
                releaseInflight(delivery.packetId);
            }
        }
        // Expiry and rejected deliveries can promote blocked messages while this
        // batch is being sent. Drain those promotions in the same flush cycle
        // instead of waiting for an unrelated publish or acknowledgement.
        deliveries.clear();
    }
}

void Session::releaseInflight(uint16_t packetId) {
    std::lock_guard<std::recursive_mutex> lock(deliveryMutex);
    bool freed = false;
    if (inflightMessages.erase(packetId) > 0) {
        freed = true;
    }
    if (inflightIdentifiers.erase(packetId) > 0) {
        freed = true;
    }
    if (freed) {
        notifyMutation();
        // The inflight copy's bytes left the held set; reconcile the gauge.
        syncQueuedBytesLocked();
        releaseBlocked();
    }
}

uint16_t Session::nextPacketId() {
    // MQTT-2.2.1-4: every new QoS>0 PUBLISH must carry a Packet Identifier that
    // is currently unused. The 1..65535 space wraps, so walking the counter
    // blindly would hand out an identifier that is still awaiting its PUBACK /
    // PUBREC / PUBCOMP. Skip those; the inflight set is at most Receive Maximum
    // (65535) entries, so a free identifier always exists for a new message and
    // the scan terminates well inside one turn of the loop.
    for (uint32_t tries = 0; tries < 65535; ++tries) {
        if (packetId == 0) {
            packetId = 1;
        }
        const uint16_t candidate = packetId++;
        if (inflightMessages.count(candidate) == 0 &&
            pendingPubrel.count(candidate) == 0) {
            return candidate;
        }
    }
    // Unreachable in practice: it would need all 65535 identifiers to be
    // outstanding, which the flow-control window already forbids.
    return packetId == 0 ? (packetId = 1) : packetId++;
}

} // namespace MQTT
