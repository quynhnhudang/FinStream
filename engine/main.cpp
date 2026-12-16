// Redis-facing engine process. Three threads, two SPSC queues:
//
//   ingest:    SUBSCRIBE "orders" -> parse JSON -> InMsg  --SPSC-->
//   matching:  Engine::process (no allocation, no I/O)    --SPSC--> OutEvent
//   publisher: OutEvent -> JSON -> pipelined PUBLISH "trades" / "order_events"
//
// All matching logic lives in Engine.h.
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include "Engine.h"
#include "OutEvent.h"
#include "Protocol.h"
#include "RedisClient.h"
#include "SPSCQueue.h"

namespace {

uint64_t wallMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

uint64_t envTicks(const char* name, uint64_t dflt) {
    const char* v = std::getenv(name);
    if (!v) return dflt;
    auto t = protocol::decimalToTicks(v);
    if (!t || *t == 0) { std::cerr << "[engine] bad " << name << "=" << v << "\n"; std::exit(2); }
    return *t;
}

using InQueue = SPSCQueue<InMsg, 1 << 14>;
using OutQueue = SPSCQueue<OutEvent, 1 << 15>;

}  // namespace

int main() {
    std::string redisHost = std::getenv("REDIS_HOST") ? std::getenv("REDIS_HOST") : "127.0.0.1";
    int redisPort = std::getenv("REDIS_PORT") ? std::stoi(std::getenv("REDIS_PORT")) : 6379;
    // Price band of the flat order book arrays; orders outside it are rejected.
    uint64_t minTick = envTicks("ENGINE_MIN_PRICE", OrderBook::kDefaultMinTick);
    uint64_t maxTick = envTicks("ENGINE_MAX_PRICE", OrderBook::kDefaultMaxTick);

    std::cerr << "[engine] connecting to redis at " << redisHost << ":" << redisPort
              << ", price band " << protocol::price(minTick) << "-" << protocol::price(maxTick) << "\n";

    RedisClient subClient(redisHost, redisPort);
    RedisClient pubClient(redisHost, redisPort);
    subClient.subscribe("orders");

    auto inQ = std::make_unique<InQueue>();     // heap: too big for the stack
    auto outQ = std::make_unique<OutQueue>();
    std::atomic<uint64_t> malformed{0};

    std::thread ingest([&]() {
        while (true) {
            std::string payload = subClient.readMessage();
            auto msg = protocol::parse(payload);
            if (!msg) { malformed.fetch_add(1, std::memory_order_relaxed); continue; }
            while (!inQ->push(*msg)) std::this_thread::yield();
        }
    });

    std::thread publisher([&]() {
        while (true) {
            auto ev = outQ->pop();
            if (!ev) {
                pubClient.flush();   // nothing queued: push out what we have
                std::this_thread::sleep_for(std::chrono::microseconds(50));
                continue;
            }
            pubClient.appendPublish(ev->isTrade() ? "trades" : "order_events", ev->toJson());
            if (pubClient.pending() >= 256 || pubClient.bufferedBytes() >= (1 << 16)) pubClient.flush();
        }
    });

    Engine engine(minTick, maxTick);
    auto push = [&](const OutEvent& e) { while (!outQ->push(e)) std::this_thread::yield(); };
    OutEventSink<decltype(push)> sink{push};
    auto lastReport = std::chrono::steady_clock::now();

    while (true) {
        auto msg = inQ->pop();
        if (!msg) {
            std::this_thread::sleep_for(std::chrono::microseconds(50));
            continue;
        }
        engine.process(*msg, wallMs(), sink);

        auto now = std::chrono::steady_clock::now();
        if (now - lastReport > std::chrono::seconds(5)) {
            const auto& s = engine.stats();
            std::cerr << "[engine] messages=" << s.messages << " fills=" << s.fills
                      << " rejects=" << s.rejects << " malformed=" << malformed.load()
                      << " seq=" << engine.lastSeq() << "\n";
            lastReport = now;
        }
    }
}
