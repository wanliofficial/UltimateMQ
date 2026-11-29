#include <gtest/gtest.h>
#include "Broker.h"
#include "Session.h"
#include <atomic>
#include <mutex>

namespace MQTT {

//! Records everything the session hands to its client
class RecordingClient : public Client {
public:
    //! When set, deliver() reports failure for an oversized packet, letting the
    //! tests exercise the flow-control release path (MQTT-3.1.2-24).
    size_t refuseLargerThan = 0;
    //! When false, deliver() reports failure and the client reports itself not
    //! ready, letting the tests exercise the transient re-queue path.
    std::atomic<bool> ready{true};

    bool deliver(const Message &message, uint16_t packetId, QoS qos,
                 const SubscriptionIdentifiers &subscriptionIdentifiers) override {
        // Deliveries can come from any publishing thread
        std::lock_guard<std::mutex> lock(mutex);
        if (!ready.load(std::memory_order_acquire) ||
            (refuseLargerThan != 0 && message.payload.size() > refuseLargerThan)) {
            return false;
        }
        delivered.push_back(message);
        packetIds.push_back(packetId);
        qosValues.push_back(qos);
        identifiersPerDelivery.push_back(subscriptionIdentifiers);
        return true;
    }

    bool readyForDeliveries() const override {
        return ready.load(std::memory_order_acquire);
    }

    void sendPubrec(uint16_t packetId) override {
        std::lock_guard<std::mutex> lock(mutex);
        resentPubrecs.push_back(packetId);
    }

    void sendPubrel(uint16_t packetId) override {
        std::lock_guard<std::mutex> lock(mutex);
        resentPubrels.push_back(packetId);
    }

    void onSuperseded(bool publishWill) override {
        std::lock_guard<std::mutex> lock(mutex);
        superseded++;
        willPublishedOnSuperseded.push_back(publishWill);
    }

    size_t size() {
        std::lock_guard<std::mutex> lock(mutex);
        return delivered.size();
    }

    std::vector<Message> snapshot() {
        std::lock_guard<std::mutex> lock(mutex);
        return delivered;
    }

    std::vector<Message> delivered;
    std::vector<uint16_t> packetIds;
    std::vector<QoS> qosValues;
    //! Subscription Identifiers of each delivery, one list per delivery (empty
    //! when no matching subscription had one).
    std::vector<SubscriptionIdentifiers> identifiersPerDelivery;
    std::vector<uint16_t> resentPubrecs;
    std::vector<uint16_t> resentPubrels;
    std::vector<bool> willPublishedOnSuperseded;
    std::atomic<int> superseded{0};

private:
    std::mutex mutex;
};

namespace test {
inline std::shared_ptr<RecordingClient> attach(Session &session) {
    auto client = std::make_shared<RecordingClient>();
    session.bindClient(client);
    return client;
}
} // namespace test

} // namespace MQTT
