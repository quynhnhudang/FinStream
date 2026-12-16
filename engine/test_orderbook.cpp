// Order book unit + randomized tests.
//   c++ -std=c++17 -O2 -pthread test_orderbook.cpp -o test_orderbook && ./test_orderbook
#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <map>
#include <random>
#include <string>
#include <vector>
#include "SPSCQueue.h"
#include "MemoryPool.h"
#include "OrderBook.h"
#include "Protocol.h"

int failures = 0, checks = 0;
#define CHECK(cond) do { ++checks; \
    if (!(cond)) { std::cerr << "FAIL: " << #cond << " at line " << __LINE__ << "\n"; failures++; } \
} while (0)

static std::vector<Fill> fills;
static NewOrder N(uint64_t id, Side s, uint64_t px, uint32_t q, uint32_t trader = 0, uint64_t ts = 0) {
    return {id, s, px, q, trader, ts};
}

void test_basic_cross() {
    OrderBook::OrderPool pool;
    OrderBook book(pool);
    fills.clear();
    book.submit(N(1, Side::Sell, 10000, 10), fills);
    CHECK(fills.empty());
    auto r = book.submit(N(2, Side::Buy, 10000, 4, 9), fills);
    CHECK(fills.size() == 1);
    CHECK(fills[0].quantity == 4 && fills[0].restingOrderId == 1);
    CHECK(fills[0].incomingTraderId == 9 && fills[0].incomingSide == Side::Buy);
    CHECK(r.filledQty == 4 && r.restingQty == 0);
    CHECK(book.bestAsk() && *book.bestAsk() == 10000);
}

void test_price_time_priority() {
    OrderBook::OrderPool pool;
    OrderBook book(pool);
    fills.clear();
    book.submit(N(1, Side::Sell, 5000, 5), fills);
    book.submit(N(2, Side::Sell, 5000, 5), fills);
    book.submit(N(3, Side::Buy, 5000, 7), fills);
    CHECK(fills.size() == 2);
    CHECK(fills[0].restingOrderId == 1 && fills[0].quantity == 5);
    CHECK(fills[1].restingOrderId == 2 && fills[1].quantity == 2);
}

void test_better_price_priority() {
    OrderBook::OrderPool pool;
    OrderBook book(pool);
    fills.clear();
    book.submit(N(1, Side::Sell, 10100, 5), fills);
    book.submit(N(2, Side::Sell, 10000, 5), fills);
    book.submit(N(3, Side::Buy, 10100, 5), fills);
    CHECK(fills.size() == 1 && fills[0].restingOrderId == 2);
}

void test_no_cross_rests_order() {
    OrderBook::OrderPool pool;
    OrderBook book(pool);
    fills.clear();
    auto r = book.submit(N(1, Side::Buy, 9000, 3), fills);
    CHECK(fills.empty() && r.restingQty == 3);
    CHECK(book.bestBid() && *book.bestBid() == 9000);
}

void test_cancel() {
    OrderBook::OrderPool pool;
    OrderBook book(pool);
    fills.clear();
    book.submit(N(1, Side::Buy, 9000, 3, 5), fills);
    book.submit(N(2, Side::Buy, 9000, 4), fills);
    auto r = book.cancel(1);
    CHECK(r.reject == Reject::None && r.restingQty == 3 && r.traderId == 5);
    CHECK(book.levelIds(Side::Buy, 9000) == std::vector<uint64_t>{2});
    CHECK(book.cancel(1).reject == Reject::UnknownOrder);     // already gone
    CHECK(book.cancel(42).reject == Reject::UnknownOrder);    // never existed
    book.cancel(2);
    CHECK(!book.bestBid() && book.orderCount() == 0);
    CHECK(pool.available() == (1u << 16));                    // slots returned
}

void test_cancel_after_full_fill_is_noop() {
    OrderBook::OrderPool pool;
    OrderBook book(pool);
    fills.clear();
    book.submit(N(1, Side::Sell, 100, 5), fills);
    book.submit(N(2, Side::Buy, 100, 5), fills);
    CHECK(book.cancel(1).reject == Reject::UnknownOrder);
    CHECK(book.orderCount() == 0);
}

void test_modify_priority_rules() {
    OrderBook::OrderPool pool;
    OrderBook book(pool);
    fills.clear();
    book.submit(N(1, Side::Sell, 100, 10), fills);
    book.submit(N(2, Side::Sell, 100, 10), fills);
    book.submit(N(3, Side::Sell, 100, 10), fills);

    auto r = book.modify(1, 100, 6, 0, fills);                // reduce: keeps place
    CHECK(r.priorityKept && r.restingQty == 6);
    CHECK((book.levelIds(Side::Sell, 100) == std::vector<uint64_t>{1, 2, 3}));

    r = book.modify(2, 100, 12, 0, fills);                    // increase: to the back
    CHECK(!r.priorityKept);
    CHECK((book.levelIds(Side::Sell, 100) == std::vector<uint64_t>{1, 3, 2}));

    r = book.modify(1, 101, 6, 0, fills);                     // reprice: new level
    CHECK(!r.priorityKept && book.levelIds(Side::Sell, 101) == std::vector<uint64_t>{1});

    fills.clear();
    book.submit(N(9, Side::Buy, 95, 5), fills);
    r = book.modify(9, 100, 5, 0, fills);                     // reprice through: matches
    CHECK(fills.size() == 1 && fills[0].restingOrderId == 3 && fills[0].incomingOrderId == 9);
    CHECK(r.filledQty == 5 && r.restingQty == 0 && !book.contains(9));

    CHECK(book.modify(777, 100, 1, 0, fills).reject == Reject::UnknownOrder);
    r = book.modify(2, 100, 0, 0, fills);                     // zero qty == cancel
    CHECK(r.reject == Reject::None && !book.contains(2));
}

void test_rejects() {
    OrderBook::OrderPool pool;
    OrderBook book(pool);
    fills.clear();
    book.submit(N(1, Side::Buy, 100, 1), fills);
    CHECK(book.submit(N(1, Side::Buy, 100, 1), fills).reject == Reject::DuplicateId);
    CHECK(book.submit(N(2, Side::Buy, 100, 0), fills).reject == Reject::InvalidOrder);
    CHECK(book.submit(N(3, Side::Buy, 0, 5), fills).reject == Reject::PriceOutOfRange);
    CHECK(book.submit(N(4, Side::Buy, OrderBook::kDefaultMaxTick + 1, 5), fills).reject == Reject::PriceOutOfRange);
    CHECK(book.submit(N(0, Side::Buy, 100, 5), fills).reject == Reject::InvalidOrder);   // id 0 reserved
    CHECK(book.modify(1, OrderBook::kDefaultMaxTick + 1, 1, 0, fills).reject == Reject::PriceOutOfRange);
    CHECK(book.contains(1));                                                             // untouched
}

void test_pool_exhaustion_rejects_instead_of_crashing() {
    using SmallPool = MemoryPool<Order, 1 << 16>;
    SmallPool pool;
    OrderBook book(pool);
    fills.clear();
    uint64_t id = 1;
    while (pool.available() > 0) book.submit(N(id++, Side::Buy, 100, 1), fills);
    auto r = book.submit(N(id++, Side::Buy, 100, 1), fills);
    CHECK(r.reject == Reject::PoolExhausted && r.restingQty == 0);
    // a marketable order still trades even with the pool empty
    r = book.submit(N(id++, Side::Sell, 100, 3), fills);
    CHECK(r.reject == Reject::None && r.filledQty == 3);
}

void test_narrow_range_and_best_tracking() {
    OrderBook::OrderPool pool;
    OrderBook book(pool, 100, 300);                // custom range
    fills.clear();
    CHECK(book.submit(N(1, Side::Buy, 99, 1), fills).reject == Reject::PriceOutOfRange);
    CHECK(book.submit(N(2, Side::Buy, 301, 1), fills).reject == Reject::PriceOutOfRange);
    book.submit(N(3, Side::Buy, 100, 1), fills);   // range edges are valid
    book.submit(N(4, Side::Sell, 300, 1), fills);
    book.submit(N(5, Side::Buy, 230, 2), fills);   // far apart levels (crosses bitmap words)
    book.submit(N(6, Side::Sell, 231, 2), fills);
    CHECK(*book.bestBid() == 230 && *book.bestAsk() == 231);
    book.cancel(5);
    CHECK(*book.bestBid() == 100);
    book.cancel(6);
    CHECK(*book.bestAsk() == 300);
    std::vector<std::pair<uint64_t, uint64_t>> lv;
    book.submit(N(7, Side::Buy, 150, 4), fills);
    book.submit(N(8, Side::Buy, 150, 6), fills);
    book.forEachLevel(Side::Buy, 10, [&](uint64_t px, uint64_t q) { lv.push_back({px, q}); });
    CHECK((lv == std::vector<std::pair<uint64_t, uint64_t>>{{150, 10}, {100, 1}}));
    std::vector<Fill> f2;
    book.modify(8, 150, 2, 0, f2);
    lv.clear();
    book.forEachLevel(Side::Buy, 1, [&](uint64_t px, uint64_t q) { lv.push_back({px, q}); });
    CHECK((lv == std::vector<std::pair<uint64_t, uint64_t>>{{150, 6}}));
}

void test_memory_pool_reuse() {
    MemoryPool<int, 4> pool;
    int* a = pool.acquire();
    int* b = pool.acquire();
    CHECK(pool.available() == 2);
    pool.release(a);
    CHECK(pool.available() == 3);
    int* c = pool.acquire();
    CHECK(c == a);
    pool.acquire(); pool.acquire();
    CHECK(pool.acquire() == nullptr);   // exhausted -> nullptr, no throw
    (void)b;
}

void test_spsc_queue() {
    SPSCQueue<int, 4> q;
    CHECK(q.push(1)); CHECK(q.push(2)); CHECK(q.push(3));
    CHECK(!q.push(4)); // capacity-1 usable slots for this ring impl
    auto v1 = q.pop();
    CHECK(v1 && *v1 == 1);
    CHECK(q.push(4));
    auto v2 = q.pop(); auto v3 = q.pop(); auto v4 = q.pop();
    CHECK(*v2 == 2 && *v3 == 3 && *v4 == 4);
    CHECK(!q.pop());
}

void test_protocol_parse() {
    auto m = protocol::parse(R"({"id": 7, "symbol": "AAPL", "side": "sell", "price": "150.25", "quantity": 10})");
    CHECK(m && m->type == MsgType::New && m->id == 7 && m->side == Side::Sell);
    CHECK(m && m->priceTicks == 15025 && m->quantity == 10 && m->traderId == 0 && m->ts == -1);
    m = protocol::parse(R"({"type":"cancel","id":7,"symbol":"AAPL","trader":3})");
    CHECK(m && m->type == MsgType::Cancel && m->traderId == 3);
    m = protocol::parse(R"({"type":"modify","id":7,"symbol":"AAPL","price":"1.00","quantity":0,"ts":123})");
    CHECK(m && m->type == MsgType::Modify && m->priceTicks == 100 && m->quantity == 0 && m->ts == 123);
    m = protocol::parse(R"({"id":1,"symbol":"A","side":"buy","price":12.5,"quantity":1})");   // numeric price
    CHECK(m && m->priceTicks == 1250);
    m = protocol::parse(R"({"id":1,"symbol":"A","side":"buy","price":"7","quantity":1})");
    CHECK(m && m->priceTicks == 700);
    CHECK(protocol::decimalToTicks("150.250") == std::optional<uint64_t>(15025));
    // rejected
    CHECK(!protocol::parse(R"({"type":"new","id":"x","symbol":"A","side":"buy","price":"1","quantity":1})"));
    CHECK(!protocol::parse(R"({"type":"zap","id":1,"symbol":"A"})"));
    CHECK(!protocol::parse(R"({"id":1,"symbol":"A","side":"up","price":"1","quantity":1})"));
    CHECK(!protocol::parse("garbage"));
    CHECK(!protocol::parse(R"({"id":1,"symbol":"A","side":"buy","price":"1","quantity":1} trailing)"));
    CHECK(!protocol::parse(R"({"id":1,"symbol":"A","side":"buy","price":"0.001","quantity":1})"));  // 0 ticks
    CHECK(!protocol::parse(R"({"id":1,"symbol":"A","side":"buy","price":"1.005","quantity":1})"));  // off tick
    CHECK(!protocol::parse(R"({"id":1,"symbol":"A","side":"buy","price":1e-3,"quantity":1})"));
    CHECK(!protocol::parse(R"({"id":1,"symbol":"A","side":"buy","price":"-1","quantity":1})"));
    CHECK(!protocol::parse(R"({"id":1,"symbol":"A","side":"buy","price":"1","quantity":-1})"));
    CHECK(!protocol::parse(R"({"id":1,"symbol":"A","side":"buy","price":"1","quantity":4294967296})"));
    CHECK(!protocol::parse(R"({"id":0,"symbol":"A","side":"buy","price":"1","quantity":1})"));
    CHECK(!protocol::parse(std::string("{\"id\":1,\"symbol\":\"\u0000MSFT\",\"side\":\"buy\",\"price\":\"1\",\"quantity\":1}")));
    CHECK(!protocol::parse(R"({"id":1,"symbol":"TOOLONGSYMBOL123","side":"buy","price":"1","quantity":1})"));
    CHECK(!protocol::parse(R"([1,2,3])"));
    CHECK(protocol::price(15025) == "150.25" && protocol::price(1234567) == "12345.67" && protocol::price(5) == "0.05");
}

// ---------------------------------------------------------------------------
// Randomized differential + invariant test against a deliberately naive book.

struct NaiveOrder { uint64_t id, seq; Side side; uint64_t px; uint32_t qty; };

struct NaiveBook {
    std::vector<NaiveOrder> orders;
    uint64_t seq = 0;

    NaiveOrder* find(uint64_t id) {
        for (auto& o : orders) if (o.id == id) return &o;
        return nullptr;
    }
    void submit(uint64_t id, Side side, uint64_t px, uint32_t qty, std::vector<Fill>& out) {
        while (qty > 0) {
            NaiveOrder* best = nullptr;   // best opposite price, then oldest
            for (auto& o : orders) {
                if (o.side == side) continue;
                bool crosses = side == Side::Buy ? o.px <= px : o.px >= px;
                if (!crosses) continue;
                if (!best) { best = &o; continue; }
                bool better = side == Side::Buy ? o.px < best->px : o.px > best->px;
                if (better || (o.px == best->px && o.seq < best->seq)) best = &o;
            }
            if (!best) break;
            uint32_t t = std::min(qty, best->qty);
            out.push_back({best->id, id, best->px, t, 0, 0, side});
            best->qty -= t; qty -= t;
            if (best->qty == 0) orders.erase(orders.begin() + (best - orders.data()));
        }
        if (qty > 0) orders.push_back({id, seq++, side, px, qty});
    }
    bool cancel(uint64_t id) {
        for (size_t i = 0; i < orders.size(); ++i)
            if (orders[i].id == id) { orders.erase(orders.begin() + i); return true; }
        return false;
    }
    void modify(uint64_t id, uint64_t px, uint32_t qty, std::vector<Fill>& out) {
        NaiveOrder* o = find(id);
        if (!o) return;
        if (qty == 0) { cancel(id); return; }
        if (px == o->px && qty <= o->qty) { o->qty = qty; return; }
        Side s = o->side;
        cancel(id);
        submit(id, s, px, qty, out);
    }
    std::vector<uint64_t> level(Side side, uint64_t px) const {
        std::vector<NaiveOrder> lv;
        for (auto& o : orders) if (o.side == side && o.px == px) lv.push_back(o);
        std::sort(lv.begin(), lv.end(), [](auto& a, auto& b) { return a.seq < b.seq; });
        std::vector<uint64_t> ids;
        for (auto& o : lv) ids.push_back(o.id);
        return ids;
    }
};

void test_randomized_against_naive(uint32_t seed, int steps) {
    std::mt19937_64 rng(seed);
    OrderBook::OrderPool pool;
    OrderBook book(pool);
    NaiveBook naive;
    std::vector<Fill> a, b;
    std::map<uint64_t, uint64_t> entitled, filled;   // per order id
    uint64_t nextId = 1;
    const uint64_t lo = 990, hi = 1010;              // narrow band -> lots of crossing
    auto rnd = [&](uint64_t l, uint64_t h) { return l + rng() % (h - l + 1); };
    int mismatches = 0;

    for (int step = 0; step < steps && mismatches == 0; ++step) {
        a.clear(); b.clear();
        int op = rnd(0, 9);
        if (op < 6 || nextId < 5) {
            uint64_t id = nextId++;
            Side s = rnd(0, 1) ? Side::Buy : Side::Sell;
            uint64_t px = rnd(lo, hi);
            uint32_t q = rnd(1, 50);
            entitled[id] = q;
            book.submit(N(id, s, px, q), a);
            naive.submit(id, s, px, q, b);
        } else if (op < 8) {
            uint64_t id = rnd(1, nextId + 3);        // sometimes unknown ids
            size_t before = book.orderCount();
            auto bb = book.bestBid(), ba = book.bestAsk();
            bool known = naive.cancel(id);
            auto r = book.cancel(id);
            CHECK((r.reject == Reject::None) == known);
            if (!known) {                              // unknown cancel: no-op
                CHECK(book.orderCount() == before && book.bestBid() == bb && book.bestAsk() == ba);
            }
        } else {
            uint64_t id = rnd(1, nextId - 1);
            if (NaiveOrder* o = naive.find(id)) {
                uint64_t px = rnd(0, 2) ? o->px : rnd(lo, hi);
                uint32_t q = rnd(0, 60);
                entitled[id] = filled[id] + q;
                naive.modify(id, px, q, b);
                book.modify(id, px, q, 0, a);
            }
        }

        // identical fills, in identical order
        bool same = a.size() == b.size();
        for (size_t i = 0; same && i < a.size(); ++i)
            same = a[i].restingOrderId == b[i].restingOrderId && a[i].incomingOrderId == b[i].incomingOrderId
                && a[i].priceTicks == b[i].priceTicks && a[i].quantity == b[i].quantity;
        CHECK(same);
        for (const Fill& f : a) { filled[f.restingOrderId] += f.quantity; filled[f.incomingOrderId] += f.quantity; }

        // invariant: no crossed book after matching
        if (book.bestBid() && book.bestAsk()) CHECK(*book.bestBid() < *book.bestAsk());
        // invariant: same resting set and FIFO order within every level
        CHECK(book.orderCount() == naive.orders.size());
        for (uint64_t px = lo; px <= hi; ++px) {
            CHECK(book.levelIds(Side::Buy, px) == naive.level(Side::Buy, px));
            CHECK(book.levelIds(Side::Sell, px) == naive.level(Side::Sell, px));
        }
        if (failures) ++mismatches;
    }
    // invariant: nobody is ever filled beyond what they asked for
    for (auto& [id, q] : filled) CHECK(q <= entitled[id]);
    std::cerr << "randomized seed " << seed << ": " << steps << " steps, "
              << (mismatches ? "MISMATCH" : "ok") << "\n";
}

int main(int argc, char** argv) {
    test_basic_cross();
    test_price_time_priority();
    test_better_price_priority();
    test_no_cross_rests_order();
    test_cancel();
    test_cancel_after_full_fill_is_noop();
    test_modify_priority_rules();
    test_rejects();
    test_pool_exhaustion_rejects_instead_of_crashing();
    test_narrow_range_and_best_tracking();
    test_memory_pool_reuse();
    test_spsc_queue();
    test_protocol_parse();
    int seeds = argc > 1 ? std::atoi(argv[1]) : 20;
    for (int s = 1; s <= seeds && failures == 0; ++s) test_randomized_against_naive(s, 3000);
    std::cerr << "\n" << checks << " checks, "
              << (failures == 0 ? "ALL TESTS PASSED" : std::to_string(failures) + " FAILED") << "\n";
    return failures == 0 ? 0 : 1;
}
