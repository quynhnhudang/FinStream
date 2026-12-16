// Order book replay benchmark: feeds N synthetic operations straight into
// the book (no network, no parsing) and reports throughput and per-op
// latency percentiles. Runs the baseline std::map book and the current
// OrderBook on the SAME pre-generated workload and checks they did identical
// work (fill count / filled quantity / resting orders).
//
//   bench_orderbook [n_ops=5000000] [seed=42] [repeats=5]
//
// Workload (deterministic): mid price random-walks around $100.00 (10000
// ticks). 50% new limit orders (qty 1-100, within 20 ticks of mid; ~20%
// marketable, crossing up to 5 ticks), 40% cancels of a previously
// submitted order (some already filled -> unknown-id no-op), 10% modifies
// (half size reductions at the same price, half reprices by +/-3 ticks).
// At most 20000 orders are outstanding (beyond that the op is a cancel),
// so the book never hits the 65536-order pool limit.
//
// Each implementation is run `repeats` times, alternating, and the median
// run is reported: single runs on a laptop vary by tens of percent.
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <random>
#include <string>
#include <vector>
#include "../OrderBook.h"
#include "MapOrderBook.h"

using Clock = std::chrono::steady_clock;

struct Op {
    enum Kind : uint8_t { New, Cancel, Modify } kind;
    Side side;
    uint32_t qty;
    uint64_t id;
    uint64_t price;
};

static std::vector<Op> makeWorkload(size_t n, uint64_t seed) {
    std::mt19937_64 rng(seed);
    auto uni = [&](int64_t lo, int64_t hi) { return lo + int64_t(rng() % uint64_t(hi - lo + 1)); };
    std::vector<Op> ops;
    ops.reserve(n);
    std::vector<std::pair<uint64_t, uint64_t>> live;   // (id, price) as submitted
    live.reserve(n);
    int64_t mid = 10000;
    uint64_t nextId = 1;
    for (size_t i = 0; i < n; ++i) {
        if (i % 16 == 0) mid = std::clamp<int64_t>(mid + uni(-1, 1), 9000, 11000);
        int r = uni(0, 99);
        if (live.size() > 20000) r = 60;                 // cap outstanding orders
        if (r < 50 || live.size() < 100) {
            Side s = uni(0, 1) ? Side::Buy : Side::Sell;
            int64_t off = uni(1, 20);
            if (uni(0, 4) == 0) off = -uni(0, 5);          // marketable
            int64_t px = s == Side::Buy ? mid - off : mid + off;
            ops.push_back({Op::New, s, uint32_t(uni(1, 100)), nextId, uint64_t(px)});
            live.push_back({nextId++, uint64_t(px)});
        } else if (r < 90) {   // cancel
            size_t k = size_t(uni(0, int64_t(live.size()) - 1));
            ops.push_back({Op::Cancel, Side::Buy, 0, live[k].first, 0});
            live[k] = live.back();
            live.pop_back();
        } else {
            auto& [id, px] = live[size_t(uni(0, int64_t(live.size()) - 1))];
            if (uni(0, 1)) ops.push_back({Op::Modify, Side::Buy, uint32_t(uni(1, 20)), id, px});
            else { px = uint64_t(int64_t(px) + uni(-3, 3)); ops.push_back({Op::Modify, Side::Buy, uint32_t(uni(1, 100)), id, px}); }
        }
    }
    return ops;
}

struct Result {
    double seconds = 0, nsPerOp = 0, opsPerSec = 0;
    uint64_t p50 = 0, p99 = 0, p999 = 0, max = 0;
    uint64_t fills = 0, filledQty = 0, resting = 0;
};

template <typename Book>
static inline void apply(Book& book, const Op& op, std::vector<Fill>& fills) {
    switch (op.kind) {
        case Op::New: book.submit({op.id, op.side, op.price, op.qty, 0, 0}, fills); break;
        case Op::Cancel: book.cancel(op.id); break;
        case Op::Modify: book.modify(op.id, op.price, op.qty, 0, fills); break;
    }
}

template <typename Book>
static Result run(const std::vector<Op>& ops) {
    Result r;
    std::vector<Fill> fills;
    fills.reserve(1024);
    {   // pass 1: throughput, no per-op timing
        auto pool = std::make_unique<OrderBook::OrderPool>();
        auto book = std::make_unique<Book>(*pool);
        auto t0 = Clock::now();
        for (const Op& op : ops) {
            fills.clear();
            apply(*book, op, fills);
            r.fills += fills.size();
            for (const Fill& f : fills) r.filledQty += f.quantity;
        }
        r.seconds = std::chrono::duration<double>(Clock::now() - t0).count();
        r.resting = book->orderCount();
    }
    {   // pass 2: per-op latency on a fresh book
        auto pool = std::make_unique<OrderBook::OrderPool>();
        auto book = std::make_unique<Book>(*pool);
        std::vector<uint32_t> lat(ops.size());
        for (size_t i = 0; i < ops.size(); ++i) {
            fills.clear();
            auto t0 = Clock::now();
            apply(*book, ops[i], fills);
            auto t1 = Clock::now();
            lat[i] = uint32_t(std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
        }
        auto pct = [&](double p) {
            size_t k = std::min(lat.size() - 1, size_t(p * double(lat.size())));
            std::nth_element(lat.begin(), lat.begin() + k, lat.end());
            return uint64_t(lat[k]);
        };
        r.p50 = pct(0.50); r.p99 = pct(0.99); r.p999 = pct(0.999);
        r.max = *std::max_element(lat.begin(), lat.end());
    }
    r.nsPerOp = r.seconds * 1e9 / double(ops.size());
    r.opsPerSec = double(ops.size()) / r.seconds;
    return r;
}

static uint64_t timerResolutionNs() {
    uint64_t best = ~0ull;
    for (int i = 0; i < 100000; ++i) {
        auto a = Clock::now(), b = Clock::now();
        while (b == a) b = Clock::now();
        best = std::min<uint64_t>(best, uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(b - a).count()));
    }
    return best;
}

static void print(const char* name, const Result& r) {
    std::printf("%-22s %10.0f ops/s %8.1f ns/op | latency ns p50 %5llu p99 %6llu p99.9 %7llu max %9llu"
                " | fills %llu qty %llu resting %llu\n",
                name, r.opsPerSec, r.nsPerOp, (unsigned long long)r.p50, (unsigned long long)r.p99,
                (unsigned long long)r.p999, (unsigned long long)r.max, (unsigned long long)r.fills,
                (unsigned long long)r.filledQty, (unsigned long long)r.resting);
}

static Result median(std::vector<Result> rs) {
    std::sort(rs.begin(), rs.end(), [](const Result& a, const Result& b) { return a.opsPerSec < b.opsPerSec; });
    Result m = rs[rs.size() / 2];
    auto med = [&](uint64_t Result::*f) {
        std::vector<uint64_t> v; for (auto& r : rs) v.push_back(r.*f);
        std::sort(v.begin(), v.end()); return v[v.size() / 2];
    };
    m.p50 = med(&Result::p50); m.p99 = med(&Result::p99); m.p999 = med(&Result::p999); m.max = med(&Result::max);
    return m;
}

int main(int argc, char** argv) {
    size_t n = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 5000000;
    uint64_t seed = argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 42;
    int repeats = argc > 3 ? std::atoi(argv[3]) : 5;
    std::printf("ops=%zu seed=%llu repeats=%d timer_resolution_ns=%llu\n", n, (unsigned long long)seed,
                repeats, (unsigned long long)timerResolutionNs());
    auto ops = makeWorkload(n, seed);
    std::vector<Result> bs, cs;
    for (int i = 0; i < repeats; ++i) { bs.push_back(run<MapOrderBook>(ops)); cs.push_back(run<OrderBook>(ops)); }
    std::printf("throughput per run (Mops/s): baseline");
    for (auto& r : bs) std::printf(" %.1f", r.opsPerSec / 1e6);
    std::printf(" | current");
    for (auto& r : cs) std::printf(" %.1f", r.opsPerSec / 1e6);
    std::printf("\nmedians:\n");
    auto base = median(bs), cur = median(cs);
    print("baseline (std::map)", base);
    print("current (OrderBook.h)", cur);
    bool same = base.fills == cur.fills && base.filledQty == cur.filledQty && base.resting == cur.resting;
    std::printf("identical work: %s   speedup (throughput): %.2fx\n", same ? "yes" : "NO", cur.opsPerSec / base.opsPerSec);
    return same ? 0 : 1;
}
