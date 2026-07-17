#include <cassert>
#include <iostream>
#include "SPSCQueue.h"
#include "MemoryPool.h"
#include "OrderBook.h"

#define CHECK(cond) do { \
    if (!(cond)) { std::cerr << "FAIL: " << #cond << " at line " << __LINE__ << "\n"; failures++; } \
    else { std::cerr << "PASS: " << #cond << "\n"; } \
} while (0)

int failures = 0;

void test_basic_cross() {
    OrderBook::OrderPool pool;
    OrderBook book(pool);
    // Resting sell at 100.00 x10
    auto f0 = book.submit(1, Side::Sell, 10000, 10, "AAPL", 1);
    CHECK(f0.empty());
    // Incoming buy at 100.00 x4 should match 4
    auto f1 = book.submit(2, Side::Buy, 10000, 4, "AAPL", 2);
    CHECK(f1.size() == 1);
    CHECK(f1[0].quantity == 4);
    CHECK(f1[0].restingOrderId == 1);
    // Book should still have 6 resting at ask
    CHECK(book.bestAsk().has_value() && *book.bestAsk() == 10000);
}

void test_price_time_priority() {
    OrderBook::OrderPool pool;
    OrderBook book(pool);
    // Two sell orders at same price, order 1 first (should fill first), order 2 second
    book.submit(1, Side::Sell, 5000, 5, "MSFT", 1);
    book.submit(2, Side::Sell, 5000, 5, "MSFT", 2);
    // Buy 7 -> should fill 5 from order 1, 2 from order 2 (time priority)
    auto fills = book.submit(3, Side::Buy, 5000, 7, "MSFT", 3);
    CHECK(fills.size() == 2);
    CHECK(fills[0].restingOrderId == 1 && fills[0].quantity == 5);
    CHECK(fills[1].restingOrderId == 2 && fills[1].quantity == 2);
}

void test_better_price_priority() {
    OrderBook::OrderPool pool;
    OrderBook book(pool);
    // Sell resting at 101 (id=1) and 100 (id=2) -- lower ask should fill first regardless of order
    book.submit(1, Side::Sell, 10100, 5, "GOOG", 1);
    book.submit(2, Side::Sell, 10000, 5, "GOOG", 2);
    auto fills = book.submit(3, Side::Buy, 10100, 5, "GOOG", 3);
    CHECK(fills.size() == 1);
    CHECK(fills[0].restingOrderId == 2); // the 100.00 order, best price, fills first
}

void test_no_cross_rests_order() {
    OrderBook::OrderPool pool;
    OrderBook book(pool);
    auto f = book.submit(1, Side::Buy, 9000, 3, "TSLA", 1); // no resting asks
    CHECK(f.empty());
    CHECK(book.bestBid().has_value() && *book.bestBid() == 9000);
}

void test_memory_pool_reuse() {
    MemoryPool<int, 4> pool;
    int* a = pool.acquire();
    int* b = pool.acquire();
    CHECK(pool.available() == 2);
    pool.release(a);
    CHECK(pool.available() == 3);
    int* c = pool.acquire();
    CHECK(c == a); // reused freed slot
    (void)b;
}

void test_spsc_queue() {
    SPSCQueue<int, 4> q;
    CHECK(q.push(1));
    CHECK(q.push(2));
    CHECK(q.push(3));
    CHECK(!q.push(4)); // capacity-1 usable slots for this simple ring impl
    auto v1 = q.pop();
    CHECK(v1.has_value() && *v1 == 1);
    CHECK(q.push(4));
    auto v2 = q.pop(); auto v3 = q.pop(); auto v4 = q.pop();
    CHECK(*v2 == 2 && *v3 == 3 && *v4 == 4);
    CHECK(!q.pop().has_value());
}

int main() {
    test_basic_cross();
    test_price_time_priority();
    test_better_price_priority();
    test_no_cross_rests_order();
    test_memory_pool_reuse();
    test_spsc_queue();
    std::cerr << "\n" << (failures == 0 ? "ALL TESTS PASSED" : std::to_string(failures) + " TEST(S) FAILED") << "\n";
    return failures == 0 ? 0 : 1;
}
