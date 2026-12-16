#pragma once
// Single-symbol limit order book, price-time priority.
//
// Layout (no heap allocation per order):
//  * price levels: one flat array per side indexed by (price - minTick),
//    bounded range set at construction; out-of-range prices are rejected
//    (Reject::PriceOutOfRange) rather than silently mis-filed
//  * a bitmap of non-empty levels per side; best bid/ask are tracked
//    explicitly, so best-price access is O(1) and finding the next level
//    after one empties is a word scan (clz/ctz), not a tree walk
//  * each level is an intrusive FIFO list threaded through the pooled
//    Order objects (prev/next pointers), so cancel is O(1)
//  * order id -> Order* is an open-addressing hash table sized at 2x the
//    pool, so it never rehashes or allocates after construction
#include <cstdint>
#include <cstring>
#include <optional>
#include <vector>
#include "MemoryPool.h"

enum class Side : uint8_t { Buy = 0, Sell = 1 };

// Padded to one cache line (64 bytes).
struct alignas(64) Order {
    uint64_t id;
    uint64_t priceTicks;
    uint64_t timestamp;
    Order* prev;           // FIFO neighbours within the price level
    Order* next;
    uint32_t quantity;     // open (unfilled) quantity
    uint32_t traderId;
    Side side;
    char _pad[15];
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

enum class Reject : uint8_t { None, DuplicateId, InvalidOrder, UnknownOrder, PoolExhausted, PriceOutOfRange };

inline const char* rejectName(Reject r) {
    switch (r) {
        case Reject::None: return "none";
        case Reject::DuplicateId: return "duplicate_id";
        case Reject::InvalidOrder: return "invalid_order";
        case Reject::UnknownOrder: return "unknown_order";
        case Reject::PoolExhausted: return "pool_exhausted";
        case Reject::PriceOutOfRange: return "price_out_of_range";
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

// Open-addressing (linear probing) map uint64 id -> Order*, fixed capacity
// (power of two). Key 0 marks an empty slot, so order id 0 is invalid.
// Deletion uses backward shifting, so there are no tombstones to degrade
// probe lengths over time.
class OrderIndex {
public:
    explicit OrderIndex(size_t capacityPow2) : mask_(capacityPow2 - 1), slots_(capacityPow2) {}

    Order* find(uint64_t id) const {
        for (size_t i = slot(id);; i = (i + 1) & mask_) {
            if (slots_[i].key == id) return slots_[i].value;
            if (slots_[i].key == 0) return nullptr;
        }
    }
    void insert(uint64_t id, Order* o) {   // caller guarantees id is absent
        size_t i = slot(id);
        while (slots_[i].key != 0) i = (i + 1) & mask_;
        slots_[i] = {id, o};
        ++size_;
    }
    void erase(uint64_t id) {
        size_t i = slot(id);
        while (slots_[i].key != id) {
            if (slots_[i].key == 0) return;
            i = (i + 1) & mask_;
        }
        // backward-shift: pull later entries of the probe run into the hole
        for (size_t j = (i + 1) & mask_; slots_[j].key != 0; j = (j + 1) & mask_) {
            size_t home = slot(slots_[j].key);
            bool between = i <= j ? (home <= i || home > j) : (home <= i && home > j);
            if (between) { slots_[i] = slots_[j]; i = j; }
        }
        slots_[i] = {0, nullptr};
        --size_;
    }
    size_t size() const { return size_; }

private:
    struct Slot { uint64_t key = 0; Order* value = nullptr; };
    size_t mask_;
    size_t size_ = 0;
    std::vector<Slot> slots_;
    size_t slot(uint64_t id) const { return size_t((id * 0x9E3779B97F4A7C15ull) >> 17) & mask_; }
};

class OrderBook {
public:
    static constexpr size_t kPoolSize = 1 << 16;
    using OrderPool = MemoryPool<Order, kPoolSize>;
    static constexpr uint64_t kDefaultMinTick = 1;          // $0.01
    static constexpr uint64_t kDefaultMaxTick = 200000;     // $2000.00

    explicit OrderBook(OrderPool& pool, uint64_t minTick = kDefaultMinTick,
                       uint64_t maxTick = kDefaultMaxTick)
        : pool_(pool), minTick_(minTick), nLevels_(size_t(maxTick - minTick + 1)),
          index_(2 * kPoolSize) {
        for (int s = 0; s < 2; ++s) {
            levels_[s].assign(nLevels_, Level{});
            bits_[s].assign((nLevels_ + 63) / 64, 0);
        }
    }

    // Matches against the opposite side, then rests any remainder. Fills are
    // appended to `fills` (caller clears/reuses the buffer).
    // If the pool is exhausted the unfilled remainder is dropped and the
    // result carries Reject::PoolExhausted (fills that happened still stand).
    OrderResult submit(const NewOrder& o, std::vector<Fill>& fills) {
        OrderResult r;
        if (o.quantity == 0 || o.id == 0) { r.reject = Reject::InvalidOrder; return r; }
        if (!inRange(o.priceTicks)) { r.reject = Reject::PriceOutOfRange; return r; }
        if (index_.find(o.id)) { r.reject = Reject::DuplicateId; return r; }

        const size_t px = idx(o.priceTicks);
        const int opp = o.side == Side::Buy ? 1 : 0;
        uint32_t remaining = o.quantity;
        while (remaining > 0 && best_[opp] != kNone) {
            size_t b = size_t(best_[opp]);
            if (o.side == Side::Buy ? b > px : b < px) break;
            remaining = matchLevel(opp, b, o, remaining, fills);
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
        Order* o = id ? index_.find(id) : nullptr;
        if (!o) { r.reject = Reject::UnknownOrder; return r; }
        r.restingQty = o->quantity;
        r.traderId = o->traderId;
        r.side = o->side;
        unlink(o);
        index_.erase(id);
        pool_.release(o);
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
        Order* o = id ? index_.find(id) : nullptr;
        if (!o || newPrice == 0) {
            OrderResult r;
            r.reject = o ? Reject::InvalidOrder : Reject::UnknownOrder;
            return r;
        }
        if (!inRange(newPrice)) { OrderResult r; r.reject = Reject::PriceOutOfRange; return r; }
        if (newQuantity == 0) return cancel(id);
        if (newPrice == o->priceTicks && newQuantity <= o->quantity) {
            levels_[sideIdx(o->side)][idx(o->priceTicks)].qty -= o->quantity - newQuantity;
            o->quantity = newQuantity;
            OrderResult r;
            r.restingQty = newQuantity;
            r.priorityKept = true;
            r.traderId = o->traderId;
            r.side = o->side;
            return r;
        }
        NewOrder fresh{id, o->side, newPrice, newQuantity, o->traderId, ts};
        cancel(id);
        OrderResult r = submit(fresh, fills);
        r.traderId = fresh.traderId;
        r.side = fresh.side;
        return r;
    }

    std::optional<uint64_t> bestBid() const { return bestPrice(0); }
    std::optional<uint64_t> bestAsk() const { return bestPrice(1); }

    // --- introspection (tests, depth snapshots) ---
    size_t orderCount() const { return index_.size(); }
    bool contains(uint64_t id) const { return id && index_.find(id) != nullptr; }
    uint64_t minTick() const { return minTick_; }
    uint64_t maxTick() const { return minTick_ + nLevels_ - 1; }

    // Order ids at one price level, front (next to fill) first.
    std::vector<uint64_t> levelIds(Side side, uint64_t price) const {
        std::vector<uint64_t> out;
        if (!inRange(price)) return out;
        for (const Order* o = levels_[sideIdx(side)][idx(price)].head; o; o = o->next) out.push_back(o->id);
        return out;
    }

    uint64_t openQuantity(Side side) const {
        uint64_t total = 0;
        forEachLevel(side, nLevels_, [&](uint64_t, uint64_t q) { total += q; });
        return total;
    }

    // Top `n` non-empty levels per side as (price, total qty), best first.
    template <typename F>
    void forEachLevel(Side side, size_t n, F&& f) const {
        const int s = sideIdx(side);
        int64_t i = best_[s];
        for (size_t k = 0; k < n && i != kNone; ++k) {
            f(minTick_ + uint64_t(i), levels_[s][size_t(i)].qty);
            i = s == 0 ? prevSet(0, i - 1) : nextSet(1, i + 1);
        }
    }

private:
    struct Level {
        Order* head = nullptr;
        Order* tail = nullptr;
        uint64_t qty = 0;      // total open quantity at this level
    };
    static constexpr int64_t kNone = -1;

    OrderPool& pool_;
    uint64_t minTick_;
    size_t nLevels_;
    std::vector<Level> levels_[2];        // [0] bids, [1] asks
    std::vector<uint64_t> bits_[2];       // non-empty level bitmap per side
    int64_t best_[2] = {kNone, kNone};    // level index of best bid / best ask
    OrderIndex index_;

    static int sideIdx(Side s) { return s == Side::Buy ? 0 : 1; }
    bool inRange(uint64_t px) const { return px >= minTick_ && px - minTick_ < nLevels_; }
    size_t idx(uint64_t px) const { return size_t(px - minTick_); }
    std::optional<uint64_t> bestPrice(int s) const {
        if (best_[s] == kNone) return std::nullopt;
        return minTick_ + uint64_t(best_[s]);
    }

    // highest set bit at or below i (bids: next best is the next lower price)
    int64_t prevSet(int s, int64_t i) const {
        if (i < 0) return kNone;
        int64_t w = i >> 6;
        uint64_t word = bits_[s][size_t(w)] & (~0ull >> (63 - (i & 63)));
        while (true) {
            if (word) return (w << 6) + 63 - __builtin_clzll(word);
            if (--w < 0) return kNone;
            word = bits_[s][size_t(w)];
        }
    }
    // lowest set bit at or above i (asks: next best is the next higher price)
    int64_t nextSet(int s, int64_t i) const {
        if (i >= int64_t(nLevels_)) return kNone;
        size_t w = size_t(i >> 6);
        uint64_t word = bits_[s][w] & (~0ull << (i & 63));
        while (true) {
            if (word) return int64_t(w << 6) + __builtin_ctzll(word);
            if (++w >= bits_[s].size()) return kNone;
            word = bits_[s][w];
        }
    }

    void pushBack(int s, size_t i, Order* o) {
        Level& L = levels_[s][i];
        o->prev = L.tail;
        o->next = nullptr;
        if (L.tail) L.tail->next = o; else L.head = o;
        L.tail = o;
        L.qty += o->quantity;
        if (!L.head->next) {                       // level just became non-empty
            bits_[s][i >> 6] |= 1ull << (i & 63);
            int64_t& b = best_[s];
            if (b == kNone || (s == 0 ? int64_t(i) > b : int64_t(i) < b)) b = int64_t(i);
        }
    }

    // Detach o from its level; fixes bitmap/best if the level empties.
    void unlink(Order* o) {
        const int s = sideIdx(o->side);
        const size_t i = idx(o->priceTicks);
        Level& L = levels_[s][i];
        if (o->prev) o->prev->next = o->next; else L.head = o->next;
        if (o->next) o->next->prev = o->prev; else L.tail = o->prev;
        L.qty -= o->quantity;
        if (!L.head) levelEmptied(s, i);
    }

    void levelEmptied(int s, size_t i) {
        bits_[s][i >> 6] &= ~(1ull << (i & 63));
        if (best_[s] == int64_t(i)) best_[s] = s == 0 ? prevSet(0, int64_t(i) - 1) : nextSet(1, int64_t(i) + 1);
    }

    bool rest(const NewOrder& in, uint32_t quantity) {
        Order* o = pool_.acquire();
        if (!o) return false;
        o->id = in.id;
        o->priceTicks = in.priceTicks;
        o->timestamp = in.timestamp;
        o->quantity = quantity;
        o->traderId = in.traderId;
        o->side = in.side;
        pushBack(sideIdx(in.side), idx(in.priceTicks), o);
        index_.insert(in.id, o);
        return true;
    }

    // Fills print at the resting order's price -- it was on the book first.
    uint32_t matchLevel(int s, size_t i, const NewOrder& in, uint32_t remaining, std::vector<Fill>& fills) {
        Level& L = levels_[s][i];
        while (remaining > 0 && L.head) {
            Order* resting = L.head;
            uint32_t traded = remaining < resting->quantity ? remaining : resting->quantity;
            fills.push_back({resting->id, in.id, resting->priceTicks, traded,
                             resting->traderId, in.traderId, in.side});
            resting->quantity -= traded;
            L.qty -= traded;
            remaining -= traded;
            if (resting->quantity == 0) {
                L.head = resting->next;
                if (L.head) L.head->prev = nullptr; else L.tail = nullptr;
                index_.erase(resting->id);
                pool_.release(resting);
            }
        }
        if (!L.head) levelEmptied(s, i);
        return remaining;
    }
};
