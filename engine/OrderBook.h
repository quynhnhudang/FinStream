#pragma once
#include <cstdint>
#include <cstring>
#include <list>
#include <map>
#include <optional>
#include <unordered_map>
#include <vector>
#include "MemoryPool.h"

enum class Side : uint8_t { Buy = 0, Sell = 1 };

// Padded to one cache line (64 bytes).
struct alignas(64) Order {
    uint64_t id;
    uint64_t priceTicks;
    uint64_t timestamp;
    uint32_t quantity;     // open (unfilled) quantity
    uint32_t traderId;
    Side side;
    char _pad[31];
};
static_assert(sizeof(Order) == 64, "Order must fit exactly one cache line");

struct Fill {
    uint64_t restingOrderId;
    uint64_t incomingOrderId;
    uint64_t priceTicks;
    uint32_t quantity;
    uint32_t restingTraderId;
    uint32_t incomingTraderId;
    Side incomingSide;
};

struct NewOrder {
    uint64_t id;
    Side side;
    uint64_t priceTicks;
    uint32_t quantity;
    uint32_t traderId;
    uint64_t timestamp;
};

enum class Reject : uint8_t { None, DuplicateId, InvalidOrder, UnknownOrder, PoolExhausted };

inline const char* rejectName(Reject r) {
    switch (r) {
        case Reject::None: return "none";
        case Reject::DuplicateId: return "duplicate_id";
        case Reject::InvalidOrder: return "invalid_order";
        case Reject::UnknownOrder: return "unknown_order";
        case Reject::PoolExhausted: return "pool_exhausted";
    }
    return "unknown";
}

struct OrderResult {
    uint32_t filledQty = 0;
    uint32_t restingQty = 0;   // left on the book after this call
    Reject reject = Reject::None;
    bool priorityKept = false; // modify only
    uint32_t traderId = 0;     // cancel/modify: owner of the order
    Side side = Side::Buy;     // cancel/modify: side of the order
};

// Single-symbol order book, price-time priority.
// map<price, level> keeps price levels sorted; each level is a FIFO list so
// orders at the same price fill in the order they arrived. An id -> list
// iterator index makes cancel/modify O(1) after the hash lookup.
class OrderBook {
public:
    using OrderPool = MemoryPool<Order, 1 << 16>;

    explicit OrderBook(OrderPool& pool) : pool_(pool) {}

    // Matches against the opposite side, then rests any remainder. Fills are
    // appended to `fills` (caller clears/reuses the buffer).
    // If the pool is exhausted the unfilled remainder is dropped and the
    // result carries Reject::PoolExhausted (fills that happened still stand).
    OrderResult submit(const NewOrder& o, std::vector<Fill>& fills) {
        OrderResult r;
        if (o.quantity == 0 || o.priceTicks == 0) { r.reject = Reject::InvalidOrder; return r; }
        if (index_.count(o.id)) { r.reject = Reject::DuplicateId; return r; }

        uint32_t remaining = o.quantity;
        if (o.side == Side::Buy) {
            while (remaining > 0 && !asks_.empty() && asks_.begin()->first <= o.priceTicks) {
                remaining = matchLevel(asks_.begin()->second, o, remaining, fills);
                if (asks_.begin()->second.empty()) asks_.erase(asks_.begin());
            }
        } else {
            while (remaining > 0 && !bids_.empty() && bids_.begin()->first >= o.priceTicks) {
                remaining = matchLevel(bids_.begin()->second, o, remaining, fills);
                if (bids_.begin()->second.empty()) bids_.erase(bids_.begin());
            }
        }
        r.filledQty = o.quantity - remaining;
        if (remaining > 0) {
            if (rest(o, remaining)) r.restingQty = remaining;
            else r.reject = Reject::PoolExhausted;
        }
        return r;
    }

    // Removes a resting order. Unknown (or already fully filled) id: no-op,
    // returns Reject::UnknownOrder.
    OrderResult cancel(uint64_t id) {
        OrderResult r;
        auto it = index_.find(id);
        if (it == index_.end()) { r.reject = Reject::UnknownOrder; return r; }
        Order* o = *it->second;
        r.restingQty = o->quantity;
        r.traderId = o->traderId;
        r.side = o->side;
        unlink(it);
        return r;
    }

    // Changes price and/or open quantity of a resting order.
    //  * same price and quantity not increased -> reduced in place, keeps
    //    its time priority
    //  * price change or quantity increase -> loses priority: removed and
    //    re-entered as a fresh order (same id), which may match immediately
    //  * newQuantity == 0 -> same as cancel
    OrderResult modify(uint64_t id, uint64_t newPrice, uint32_t newQuantity, uint64_t ts,
                       std::vector<Fill>& fills) {
        auto it = index_.find(id);
        if (it == index_.end() || newPrice == 0) {
            OrderResult r;
            r.reject = it == index_.end() ? Reject::UnknownOrder : Reject::InvalidOrder;
            return r;
        }
        Order* o = *it->second;
        if (newQuantity == 0) return cancel(id);
        if (newPrice == o->priceTicks && newQuantity <= o->quantity) {
            o->quantity = newQuantity;
            OrderResult r;
            r.restingQty = newQuantity;
            r.priorityKept = true;
            r.traderId = o->traderId;
            r.side = o->side;
            return r;
        }
        NewOrder fresh{id, o->side, newPrice, newQuantity, o->traderId, ts};
        unlink(it);
        OrderResult r = submit(fresh, fills);
        r.traderId = fresh.traderId;
        r.side = fresh.side;
        return r;
    }

    std::optional<uint64_t> bestBid() const {
        if (bids_.empty()) return std::nullopt;
        return bids_.begin()->first;
    }
    std::optional<uint64_t> bestAsk() const {
        if (asks_.empty()) return std::nullopt;
        return asks_.begin()->first;
    }

    // --- introspection (tests, depth snapshots) ---
    size_t orderCount() const { return index_.size(); }
    bool contains(uint64_t id) const { return index_.count(id) != 0; }

    // Order ids at one price level, front (next to fill) first.
    std::vector<uint64_t> levelIds(Side side, uint64_t price) const {
        std::vector<uint64_t> out;
        const std::list<Order*>* lvl = nullptr;
        if (side == Side::Buy) { auto it = bids_.find(price); if (it != bids_.end()) lvl = &it->second; }
        else { auto it = asks_.find(price); if (it != asks_.end()) lvl = &it->second; }
        if (lvl) for (const Order* o : *lvl) out.push_back(o->id);
        return out;
    }

    uint64_t openQuantity(Side side) const {
        uint64_t total = 0;
        auto add = [&](const auto& book) {
            for (const auto& [px, lvl] : book) for (const Order* o : lvl) total += o->quantity;
        };
        if (side == Side::Buy) add(bids_); else add(asks_);
        return total;
    }

    // Top `n` levels per side as (price, total qty), best first.
    template <typename F>
    void forEachLevel(Side side, size_t n, F&& f) const {
        auto visit = [&](const auto& book) {
            size_t i = 0;
            for (const auto& [px, lvl] : book) {
                if (i++ == n) break;
                uint64_t q = 0;
                for (const Order* o : lvl) q += o->quantity;
                f(px, q);
            }
        };
        if (side == Side::Buy) visit(bids_); else visit(asks_);
    }

private:
    using Level = std::list<Order*>;
    std::map<uint64_t, Level> asks_;                          // ascending: best ask first
    std::map<uint64_t, Level, std::greater<uint64_t>> bids_;  // descending: best bid first
    std::unordered_map<uint64_t, Level::iterator> index_;     // resting order id -> position
    OrderPool& pool_;

    bool rest(const NewOrder& in, uint32_t quantity) {
        Order* o = pool_.acquire();
        if (!o) return false;
        o->id = in.id;
        o->priceTicks = in.priceTicks;
        o->timestamp = in.timestamp;
        o->quantity = quantity;
        o->traderId = in.traderId;
        o->side = in.side;
        Level& lvl = in.side == Side::Buy ? bids_[in.priceTicks] : asks_[in.priceTicks];
        lvl.push_back(o);
        index_[in.id] = std::prev(lvl.end());
        return true;
    }

    void unlink(std::unordered_map<uint64_t, Level::iterator>::iterator idx) {
        Order* o = *idx->second;
        if (o->side == Side::Buy) {
            auto lvl = bids_.find(o->priceTicks);
            lvl->second.erase(idx->second);
            if (lvl->second.empty()) bids_.erase(lvl);
        } else {
            auto lvl = asks_.find(o->priceTicks);
            lvl->second.erase(idx->second);
            if (lvl->second.empty()) asks_.erase(lvl);
        }
        index_.erase(idx);
        pool_.release(o);
    }

    // Fills print at the resting order's price -- it was on the book first.
    uint32_t matchLevel(Level& level, const NewOrder& in, uint32_t remaining, std::vector<Fill>& fills) {
        while (remaining > 0 && !level.empty()) {
            Order* resting = level.front();
            uint32_t traded = std::min(remaining, resting->quantity);
            fills.push_back({resting->id, in.id, resting->priceTicks, traded,
                             resting->traderId, in.traderId, in.side});
            resting->quantity -= traded;
            remaining -= traded;
            if (resting->quantity == 0) {
                index_.erase(resting->id);
                level.pop_front();
                pool_.release(resting);
            }
        }
        return remaining;
    }
};
