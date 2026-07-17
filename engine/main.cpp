#include <iostream>
#include <thread>
#include <sstream>
#include <chrono>
#include <unordered_map>
#include "SPSCQueue.h"
#include "MemoryPool.h"
#include "OrderBook.h"
#include "RedisClient.h"

// Fixed schema over the wire, so a hand-rolled parser beats pulling in a
// full JSON lib.
struct IncomingOrder {
    uint64_t id;
    std::string symbol;
    Side side;
    uint64_t priceTicks;
    uint32_t quantity;
};

static std::string jsonField(const std::string& json, const std::string& key) {
    auto pos = json.find("\"" + key + "\"");
    if (pos == std::string::npos) return "";
    pos = json.find(':', pos) + 1;
    while (pos < json.size() && (json[pos] == ' ' || json[pos] == '"')) pos++;
    auto end = pos;
    while (end < json.size() && json[end] != ',' && json[end] != '}' && json[end] != '"') end++;
    return json.substr(pos, end - pos);
}

static IncomingOrder parseOrder(const std::string& json) {
    IncomingOrder o;
    o.id = std::stoull(jsonField(json, "id"));
    o.symbol = jsonField(json, "symbol");
    o.side = jsonField(json, "side") == "buy" ? Side::Buy : Side::Sell;
    double priceD = std::stod(jsonField(json, "price"));
    o.priceTicks = static_cast<uint64_t>(priceD * 100.0 + 0.5); // 1 tick = $0.01
    o.quantity = static_cast<uint32_t>(std::stoul(jsonField(json, "quantity")));
    return o;
}

static std::string fillToJson(const Fill& f, uint64_t ts) {
    std::ostringstream ss;
    ss << "{"
       << "\"symbol\":\"" << f.symbol << "\","
       << "\"price\":" << (f.priceTicks / 100.0) << ","
       << "\"quantity\":" << f.quantity << ","
       << "\"resting_order_id\":" << f.restingOrderId << ","
       << "\"incoming_order_id\":" << f.incomingOrderId << ","
       << "\"timestamp\":" << ts
       << "}";
    return ss.str();
}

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

    // matching thread: one book + pool per symbol
    std::unordered_map<std::string, std::unique_ptr<OrderBook::OrderPool>> pools;
    std::unordered_map<std::string, std::unique_ptr<OrderBook>> books;

    uint64_t processed = 0;
    auto lastReport = std::chrono::steady_clock::now();

    while (true) {
        auto item = ingestQueue.pop();
        if (!item) {
            std::this_thread::sleep_for(std::chrono::microseconds(50));
            continue;
        }
        IncomingOrder o;
        try {
            o = parseOrder(*item);
        } catch (...) {
            continue;
        }

        if (books.find(o.symbol) == books.end()) {
            pools[o.symbol] = std::make_unique<OrderBook::OrderPool>();
            books[o.symbol] = std::make_unique<OrderBook>(*pools[o.symbol]);
        }

        uint32_t ts = static_cast<uint32_t>(
            std::chrono::steady_clock::now().time_since_epoch().count() & 0xFFFFFFFF);

        auto fills = books[o.symbol]->submit(o.id, o.side, o.priceTicks, o.quantity, o.symbol, ts);
        for (auto& f : fills) {
            uint64_t wallTs = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch()).count();
            pubClient.publish("trades", fillToJson(f, wallTs));
            processed++;
        }

        auto now = std::chrono::steady_clock::now();
        if (now - lastReport > std::chrono::seconds(5)) {
            std::cerr << "[engine] fills published so far: " << processed << "\n";
            lastReport = now;
        }
    }

    ingestThread.join();
    return 0;
}
