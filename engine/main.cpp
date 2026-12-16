// Redis-facing engine process: SUBSCRIBE "orders" -> Engine -> PUBLISH
// "trades" / "order_events". All matching logic lives in Engine.h.
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include "Engine.h"
#include "MemoryPool.h"
#include "Protocol.h"
#include "RedisClient.h"
#include "SPSCQueue.h"

namespace {

uint64_t wallMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

struct RedisSink {
    RedisClient& pub;
    void ack(const InMsg& m, uint64_t ts) { pub.publish("order_events", protocol::ackJson(m, ts)); }
    void trade(const char* sym, const Fill& f, uint64_t ts) { pub.publish("trades", protocol::tradeJson(sym, f, ts)); }
    void cancelled(const InMsg& m, const OrderResult& r, uint64_t ts) { pub.publish("order_events", protocol::cancelJson(m, r, ts)); }
    void modified(const InMsg& m, const OrderResult& r, uint64_t ts) { pub.publish("order_events", protocol::modifyJson(m, r, ts)); }
    void rejected(const InMsg& m, Reject why, uint64_t ts) { pub.publish("order_events", protocol::rejectJson(m, why, ts)); }
};

}  // namespace

int main() {
    std::string redisHost = std::getenv("REDIS_HOST") ? std::getenv("REDIS_HOST") : "127.0.0.1";
    int redisPort = std::getenv("REDIS_PORT") ? std::stoi(std::getenv("REDIS_PORT")) : 6379;

    std::cerr << "[engine] connecting to redis at " << redisHost << ":" << redisPort << "\n";

    RedisClient subClient(redisHost, redisPort);
    RedisClient pubClient(redisHost, redisPort);
    subClient.subscribe("orders");

    SPSCQueue<std::string, 1 << 14> ingestQueue;

    // network thread: reads redis pubsub, hands raw payloads to the queue
    std::thread ingestThread([&]() {
        while (true) {
            std::string payload = subClient.readMessage();
            while (!ingestQueue.push(payload)) std::this_thread::yield();
        }
    });

    Engine engine;
    RedisSink sink{pubClient};
    uint64_t malformed = 0;
    auto lastReport = std::chrono::steady_clock::now();

    while (true) {
        auto item = ingestQueue.pop();
        if (!item) {
            std::this_thread::sleep_for(std::chrono::microseconds(50));
            continue;
        }
        auto msg = protocol::parse(*item);
        if (!msg) { ++malformed; continue; }
        engine.process(*msg, wallMs(), sink);

        auto now = std::chrono::steady_clock::now();
        if (now - lastReport > std::chrono::seconds(5)) {
            const auto& s = engine.stats();
            std::cerr << "[engine] messages=" << s.messages << " fills=" << s.fills
                      << " rejects=" << s.rejects << " malformed=" << malformed << "\n";
            lastReport = now;
        }
    }

    ingestThread.join();
    return 0;
}
