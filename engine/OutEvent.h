#pragma once
// Fixed-size engine event, passed from the matching thread to the publisher
// thread through an SPSC queue. The matching thread only fills in plain
// fields; all string formatting (and the Redis I/O) happens on the
// publisher thread, off the matching hot path.
//
// InputDone is not published: it marks "every event for input entry
// `input` has been queued", so the publisher may XACK that entry once the
// events before it are written.
#include <cstdint>
#include <cstring>
#include <string>
#include "OrderBook.h"
#include "Protocol.h"
#include "Streams.h"

struct OutEvent {
    enum Kind : uint8_t { Ack, Trade, Cancel, Modify, RejectEv, InputDone } kind = Ack;
    uint64_t seq = 0;
    uint64_t ts = 0;
    InMsg msg;           // the message that caused it (symbol, id, price, ...)
    Fill fill{};         // Trade
    OrderResult result;  // Cancel / Modify
    Reject reason = Reject::None;
    streams::StreamId input;   // InputDone

    bool isTrade() const { return kind == Trade; }

    std::string toJson() const {
        switch (kind) {
            case Ack: return protocol::ackJson(msg, ts, seq);
            case Trade: return protocol::tradeJson(msg.symbol, fill, ts, seq);
            case Cancel: return protocol::cancelJson(msg, result, ts, seq);
            case Modify: return protocol::modifyJson(msg, result, ts, seq);
            case RejectEv: return protocol::rejectJson(msg, reason, ts, seq);
            case InputDone: break;
        }
        return {};
    }
};

// Sink that drops everything: used while rebuilding the book from already
// acknowledged input on startup (the events were published before).
struct NullSink {
    void ack(const InMsg&, uint64_t, uint64_t) {}
    void trade(const InMsg&, const Fill&, uint64_t, uint64_t) {}
    void cancelled(const InMsg&, const OrderResult&, uint64_t, uint64_t) {}
    void modified(const InMsg&, const OrderResult&, uint64_t, uint64_t) {}
    void rejected(const InMsg&, Reject, uint64_t, uint64_t) {}
};

// Engine sink that turns callbacks into OutEvents via a push function.
template <typename Push>
struct OutEventSink {
    Push push;
    void ack(const InMsg& m, uint64_t ts, uint64_t seq) { OutEvent e; e.kind = OutEvent::Ack; e.seq = seq; e.ts = ts; e.msg = m; push(e); }
    void trade(const InMsg& m, const Fill& f, uint64_t ts, uint64_t seq) { OutEvent e; e.kind = OutEvent::Trade; e.seq = seq; e.ts = ts; e.msg = m; e.fill = f; push(e); }
    void cancelled(const InMsg& m, const OrderResult& r, uint64_t ts, uint64_t seq) { OutEvent e; e.kind = OutEvent::Cancel; e.seq = seq; e.ts = ts; e.msg = m; e.result = r; push(e); }
    void modified(const InMsg& m, const OrderResult& r, uint64_t ts, uint64_t seq) { OutEvent e; e.kind = OutEvent::Modify; e.seq = seq; e.ts = ts; e.msg = m; e.result = r; push(e); }
    void rejected(const InMsg& m, Reject why, uint64_t ts, uint64_t seq) { OutEvent e; e.kind = OutEvent::RejectEv; e.seq = seq; e.ts = ts; e.msg = m; e.reason = why; push(e); }
};
