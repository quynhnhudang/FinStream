#pragma once
// Transport-independent engine core: one OrderBook + pool per symbol, turns
// InMsg into events delivered to a Sink. Used by main.cpp (Redis) and
// replay.cpp (stdin/stdout), so both run exactly the same logic.
//
// Sink must provide:
//   void ack(const InMsg&, uint64_t ts);
//   void trade(const char* symbol, const Fill&, uint64_t ts);
//   void cancelled(const InMsg&, const OrderResult&, uint64_t ts);
//   void modified(const InMsg&, const OrderResult&, uint64_t ts);
//   void rejected(const InMsg&, Reject, uint64_t ts);
//
// Event order per message: new -> ack, trades..., [reject pool_exhausted];
// modify -> modify, trades...; cancel -> cancel. Invalid -> reject only.
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>
#include "OrderBook.h"
#include "Protocol.h"

class Engine {
public:
    struct Stats { uint64_t messages = 0, fills = 0, rejects = 0; };

    template <typename Sink>
    void process(const InMsg& m, uint64_t nowTs, Sink& sink) {
        const uint64_t ts = m.ts >= 0 ? static_cast<uint64_t>(m.ts) : nowTs;
        ++stats_.messages;
        OrderBook& book = bookFor(m.symbol);
        fills_.clear();

        switch (m.type) {
        case MsgType::New: {
            OrderResult r = book.submit({m.id, m.side, m.priceTicks, m.quantity, m.traderId, ts}, fills_);
            if (r.reject != Reject::None && r.reject != Reject::PoolExhausted) {
                ++stats_.rejects;
                sink.rejected(m, r.reject, ts);
                return;
            }
            sink.ack(m, ts);
            emitFills(m, ts, sink);
            if (r.reject == Reject::PoolExhausted) { ++stats_.rejects; sink.rejected(m, r.reject, ts); }
            return;
        }
        case MsgType::Cancel: {
            OrderResult r = book.cancel(m.id);
            if (r.reject != Reject::None) { ++stats_.rejects; sink.rejected(m, r.reject, ts); return; }
            sink.cancelled(m, r, ts);
            return;
        }
        case MsgType::Modify: {
            OrderResult r = book.modify(m.id, m.priceTicks, m.quantity, ts, fills_);
            if (r.reject != Reject::None && r.reject != Reject::PoolExhausted) {
                ++stats_.rejects;
                sink.rejected(m, r.reject, ts);
                return;
            }
            sink.modified(m, r, ts);
            emitFills(m, ts, sink);
            if (r.reject == Reject::PoolExhausted) { ++stats_.rejects; sink.rejected(m, r.reject, ts); }
            return;
        }
        }
    }

    const Stats& stats() const { return stats_; }
    OrderBook* find(const std::string& symbol) {
        auto it = books_.find(symbol);
        return it == books_.end() ? nullptr : it->second.book.get();
    }

private:
    struct Entry {
        std::unique_ptr<OrderBook::OrderPool> pool;
        std::unique_ptr<OrderBook> book;
    };
    std::unordered_map<std::string, Entry> books_;
    std::vector<Fill> fills_;   // reused across messages
    Stats stats_;

    OrderBook& bookFor(const char* symbol) {
        auto it = books_.find(symbol);
        if (it == books_.end()) {
            Entry e;
            e.pool = std::make_unique<OrderBook::OrderPool>();
            e.book = std::make_unique<OrderBook>(*e.pool);
            it = books_.emplace(symbol, std::move(e)).first;
        }
        return *it->second.book;
    }

    template <typename Sink>
    void emitFills(const InMsg& m, uint64_t ts, Sink& sink) {
        stats_.fills += fills_.size();
        for (const Fill& f : fills_) sink.trade(m.symbol, f, ts);
    }
};
