#pragma once
#include <cstdint>
#include <cstring>
#include <list>
#include <map>
#include <string>
#include <vector>
#include <optional>

enum class Side : uint8_t { Buy = 0, Sell = 1 };

// Padded to one cache line (64 bytes).
struct alignas(64) Order {
    uint64_t id;
    uint64_t priceTicks;
    uint32_t quantity;
    uint32_t timestampNs;
    Side side;
    char symbol[7];
    char _pad[32];
};
static_assert(sizeof(Order) == 64, "Order must fit exactly one cache line");

struct Fill {
    uint64_t restingOrderId;
    uint64_t incomingOrderId;
    uint64_t priceTicks;
    uint32_t quantity;
    std::string symbol;
};

// Single-symbol order book, price-time priority.
// map<price, level> keeps price levels sorted; each level is a list so
// orders at the same price fill in the order they arrived.
class OrderBook {
public:
    using OrderPool = MemoryPool<Order, 1 << 16>;

    explicit OrderBook(OrderPool& pool) : pool_(pool) {}

    std::vector<Fill> submit(uint64_t id, Side side, uint64_t priceTicks,
                              uint32_t quantity, const std::string& symbol,
                              uint32_t timestampNs) {
        std::vector<Fill> fills;
        uint32_t remaining = quantity;

        if (side == Side::Buy) {
            while (remaining > 0 && !asks_.empty() && asks_.begin()->first <= priceTicks) {
                remaining = matchLevel(asks_.begin()->second, id, remaining, symbol, fills);
                if (asks_.begin()->second.empty()) asks_.erase(asks_.begin());
            }
            if (remaining > 0)
                restOrder(bids_, id, Side::Buy, priceTicks, remaining, symbol, timestampNs);
        } else {
            while (remaining > 0 && !bids_.empty() && bids_.begin()->first >= priceTicks) {
                remaining = matchLevel(bids_.begin()->second, id, remaining, symbol, fills);
                if (bids_.begin()->second.empty()) bids_.erase(bids_.begin());
            }
            if (remaining > 0)
                restOrder(asks_, id, Side::Sell, priceTicks, remaining, symbol, timestampNs);
        }
        return fills;
    }

    std::optional<uint64_t> bestBid() const {
        if (bids_.empty()) return std::nullopt;
        return bids_.begin()->first;
    }
    std::optional<uint64_t> bestAsk() const {
        if (asks_.empty()) return std::nullopt;
        return asks_.begin()->first;
    }

private:
    std::map<uint64_t, std::list<Order*>> asks_;                          // ascending: best ask first
    std::map<uint64_t, std::list<Order*>, std::greater<uint64_t>> bids_;  // descending: best bid first
    OrderPool& pool_;

    template <typename LevelMap>
    void restOrder(LevelMap& book, uint64_t id, Side side, uint64_t priceTicks,
                    uint32_t quantity, const std::string& symbol, uint32_t ts) {
        Order* o = pool_.acquire();
        o->id = id;
        o->priceTicks = priceTicks;
        o->quantity = quantity;
        o->timestampNs = ts;
        o->side = side;
        std::memset(o->symbol, 0, sizeof(o->symbol));
        std::strncpy(o->symbol, symbol.c_str(), sizeof(o->symbol) - 1);
        book[priceTicks].push_back(o);
    }

    // Fills print at the resting order's price -- it was on the book first.
    uint32_t matchLevel(std::list<Order*>& level, uint64_t incomingId, uint32_t remaining,
                         const std::string& symbol, std::vector<Fill>& fills) {
        while (remaining > 0 && !level.empty()) {
            Order* resting = level.front();
            uint32_t traded = std::min(remaining, resting->quantity);
            fills.push_back({resting->id, incomingId, resting->priceTicks, traded, symbol});
            resting->quantity -= traded;
            remaining -= traded;
            if (resting->quantity == 0) {
                level.pop_front();
                pool_.release(resting);
            }
        }
        return remaining;
    }
};
