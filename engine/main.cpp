// Redis-facing engine process. Three threads, two SPSC queues:
//
//   ingest:    XREADGROUP "orders" -> parse JSON -> Inbound    --SPSC-->
//   matching:  Engine::process (no allocation, no I/O)         --SPSC--> OutEvent
//   publisher: OutEvent -> JSON -> pipelined XADD "trades" / "order_events",
//              then XACK the input entries whose events were all written
//
// Delivery (README "Delivery guarantees"): input is acknowledged only after
// its events are written, in the same pipeline and after them, so a crash
// never loses an order -- at worst its events are written twice. On
// startup the engine rebuilds its book by replaying the acknowledged part of
// the "orders" stream without publishing, then reprocesses the pending
// (delivered, unacknowledged) entries normally. Matching is deterministic
// and the clock is the input entry's id, so the reissued events are
// byte-identical to the originals, same "seq" included; consumers drop
// duplicates by seq.
//
// Shutdown: SIGTERM/SIGINT stop the ingest thread; the matching thread
// finishes everything already read, the publisher writes and acknowledges
// it, then the process exits 0. Anything read from Redis but not yet
// acknowledged would simply be redelivered on the next start.
//
// Metrics: Prometheus text on :METRICS_PORT/metrics (default 9100, 0 = off),
// health on /healthz (200 once startup recovery is done). See Metrics.h.
//
// All matching logic lives in Engine.h.
#include <atomic>
#include <csignal>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#include "Engine.h"
#include "Metrics.h"
#include "OutEvent.h"
#include "Protocol.h"
#include "RedisClient.h"
#include "SPSCQueue.h"
#include "Streams.h"

namespace {

using streams::StreamId;

std::atomic<bool> g_stop{false};   // set by SIGTERM / SIGINT
extern "C" void onSignal(int) { g_stop.store(true); }

std::string envStr(const char* name, const char* dflt) {
    const char* v = std::getenv(name);
    return v && *v ? v : dflt;
}

uint64_t envUint(const char* name, uint64_t dflt) {
    const char* v = std::getenv(name);
    return v && *v ? std::strtoull(v, nullptr, 10) : dflt;
}

uint64_t envTicks(const char* name, uint64_t dflt) {
    const char* v = std::getenv(name);
    if (!v) return dflt;
    auto t = protocol::decimalToTicks(v);
    if (!t || *t == 0) { std::cerr << "[engine] bad " << name << "=" << v << "\n"; std::exit(2); }
    return *t;
}

// One input entry, parsed on the ingest thread.
struct Inbound {
    StreamId id;
    bool ok = false;   // false: malformed (acknowledged, not processed)
    InMsg msg;
};

using InQueue = SPSCQueue<Inbound, 1 << 14>;
using OutQueue = SPSCQueue<OutEvent, 1 << 15>;

// Run a thread body; any exception ends the whole process with a message
// (instead of std::terminate's silent abort).
template <typename F>
std::thread guardedThread(const char* name, F body) {
    return std::thread([name, body]() mutable {
        try {
            body();
        } catch (const std::exception& e) {
            std::cerr << "[engine] fatal in " << name << " thread: " << e.what() << "\n";
            std::_Exit(1);
        }
    });
}

template <typename Q, typename T>
void pushBlocking(Q& q, const T& item) {
    while (!q.push(item)) std::this_thread::yield();
}

int run() {
    const std::string redisHost = envStr("REDIS_HOST", "127.0.0.1");
    const int redisPort = int(envUint("REDIS_PORT", 6379));
    const std::string ordersStream = envStr("ORDERS_STREAM", "orders");
    const std::string group = envStr("ENGINE_GROUP", "engine");
    const std::string consumer = envStr("ENGINE_CONSUMER", "engine-1");
    // Approximate cap on trades / order_events stream length (XADD MAXLEN ~); 0 = unbounded.
    const std::string eventsMaxlen = std::to_string(envUint("EVENTS_MAXLEN", 100000));
    // TEST ONLY: exit right after writing the events for the Nth input but
    // before acknowledging it, to exercise crash recovery.
    const uint64_t faultExitBeforeAck = envUint("ENGINE_FAULT_EXIT_BEFORE_ACK", 0);
    // Price band of the flat order book arrays; orders outside it are rejected.
    const uint64_t minTick = envTicks("ENGINE_MIN_PRICE", OrderBook::kDefaultMinTick);
    const uint64_t maxTick = envTicks("ENGINE_MAX_PRICE", OrderBook::kDefaultMaxTick);
    const int metricsPort = int(envUint("METRICS_PORT", 9100));

    std::signal(SIGTERM, onSignal);
    std::signal(SIGINT, onSignal);
    std::signal(SIGPIPE, SIG_IGN);   // a dropped connection becomes an error, not a kill

    std::cerr << "[engine] redis " << redisHost << ":" << redisPort << ", input stream '" << ordersStream
              << "' group '" << group << "', price band " << protocol::price(minTick) << "-"
              << protocol::price(maxTick) << "\n";

    RedisClient ctl(redisHost, redisPort);
    RedisClient readClient(redisHost, redisPort);
    RedisClient pubClient(redisHost, redisPort);
    streams::ensureGroup(ctl, ordersStream, group);

    auto inQ = std::make_unique<InQueue>();     // heap: too big for the stack
    auto outQ = std::make_unique<OutQueue>();
    std::atomic<bool> ingestDone{false}, matchingDone{false};
    EngineMetrics metrics;
    metrics.inQueueDepth = [&] { return inQ->size(); };
    metrics.outQueueDepth = [&] { return outQ->size(); };
    std::unique_ptr<MetricsServer> metricsServer;
    if (metricsPort > 0) metricsServer = std::make_unique<MetricsServer>(metrics, metricsPort, g_stop);
    auto& malformed = metrics.malformed;

    // ---------------- publisher ----------------
    std::thread publisher = guardedThread("publisher", [&]() {
        std::vector<StreamId> acks;
        acks.reserve(1 << 14);
        uint64_t acked = 0;
        char idBuf[48];
        const bool capped = eventsMaxlen != "0";

        auto flushAll = [&]() {
            if (!acks.empty()) {
                if (faultExitBeforeAck && acked + acks.size() >= faultExitBeforeAck) {
                    pubClient.flush();   // events written...
                    std::cerr << "[engine] FAULT INJECTION: exiting before XACK of " << acks.size()
                              << " entries\n";
                    std::_Exit(3);       // ...acknowledgement never sent
                }
                // Same pipeline, after the XADDs: Redis runs it after them.
                pubClient.appendCommandHeader(3 + acks.size());
                pubClient.appendArg("XACK");
                pubClient.appendArg(ordersStream);
                pubClient.appendArg(group);
                for (const auto& id : acks) {
                    int n = id.format(idBuf, sizeof idBuf);
                    pubClient.appendArg(std::string_view(idBuf, size_t(n)));
                }
                acked += acks.size();
                metrics.acked.store(acked, std::memory_order_relaxed);
                acks.clear();
            }
            pubClient.flush();
        };
        uint64_t published = 0;

        while (true) {
            auto ev = outQ->pop();
            if (!ev) {
                flushAll();   // nothing queued: push out what we have
                if (matchingDone.load() && outQ->empty()) break;   // shutdown: all drained
                std::this_thread::sleep_for(std::chrono::microseconds(50));
                continue;
            }
            if (ev->kind == OutEvent::InputDone) {
                acks.push_back(ev->input);
            } else {
                const char* stream = ev->isTrade() ? "trades" : "order_events";
                std::string json = ev->toJson();
                if (capped) pubClient.append({"XADD", stream, "MAXLEN", "~", eventsMaxlen, "*", "data", json});
                else pubClient.append({"XADD", stream, "*", "data", json});
                metrics.published.store(++published, std::memory_order_relaxed);
            }
            if (pubClient.pending() >= 256 || pubClient.bufferedBytes() >= (1 << 16) || acks.size() >= 4096)
                flushAll();
        }
    });

    Engine engine(minTick, maxTick);
    auto push = [&](const OutEvent& e) { pushBlocking(*outQ, e); };
    OutEventSink<decltype(push)> sink{push};
    NullSink silent;
    auto inputDone = [&](StreamId id) {
        OutEvent e;
        e.kind = OutEvent::InputDone;
        e.input = id;
        push(e);
    };

    // ---------------- recovery ----------------
    // Acks happen in input order, so the acknowledged entries are exactly
    // those before the first pending one (or all delivered ones if none is
    // pending).
    {
        const StreamId lastDelivered = streams::lastDeliveredId(ctl, ordersStream, group);
        const auto firstPending = streams::firstPending(ctl, ordersStream, group);
        if (streams::wasTrimmed(ctl, ordersStream))
            std::cerr << "[engine] WARNING: '" << ordersStream << "' was trimmed; the rebuilt book and seq "
                         "numbering will not match the previous run\n";
        uint64_t replayed = 0, reprocessed = 0;
        if (!lastDelivered.isZero()) {
            const std::string end = lastDelivered.str();
            std::string start = "-";
            while (true) {
                RedisReply r = ctl.command({"XRANGE", ordersStream, start, end, "COUNT", "1000"});
                if (r.isError()) throw RedisError("XRANGE: " + r.str);
                auto entries = streams::parseEntries(r);
                for (const auto& e : entries) {
                    auto msg = e.hasData ? protocol::parse(e.payload) : std::nullopt;
                    const bool live = firstPending && e.id >= *firstPending;
                    if (live) {
                        if (msg) engine.process(*msg, e.id.ms, sink);
                        inputDone(e.id);
                        ++reprocessed;
                    } else {
                        if (msg) engine.process(*msg, e.id.ms, silent);
                        ++replayed;
                    }
                }
                if (entries.size() < 1000) break;
                start = "(" + entries.back().id.str();
            }
        }
        std::cerr << "[engine] recovery: replayed " << replayed << " acknowledged entries silently, "
                  << "reprocessed " << reprocessed << " pending; seq=" << engine.lastSeq() << "\n";
        metrics.recoveryReplayed.store(replayed);
        metrics.recoveryReprocessed.store(reprocessed);
    }
    auto updateMetrics = [&] {
        const auto& s = engine.stats();
        metrics.orders.store(s.messages, std::memory_order_relaxed);
        metrics.fills.store(s.fills, std::memory_order_relaxed);
        metrics.rejects.store(s.rejects, std::memory_order_relaxed);
        metrics.lastSeq.store(engine.lastSeq(), std::memory_order_relaxed);
    };
    updateMetrics();
    metrics.ready.store(true);

    // ---------------- ingest ----------------
    std::thread ingest = guardedThread("ingest", [&]() {
        while (!g_stop.load()) {
            // short BLOCK so a stop request is noticed within ~0.5 s
            RedisReply r = readClient.command({"XREADGROUP", "GROUP", group, consumer, "COUNT", "512",
                                               "BLOCK", "500", "STREAMS", ordersStream, ">"});
            if (r.isError()) throw RedisError("XREADGROUP: " + r.str);
            if (r.isNil()) continue;   // timeout
            for (const auto& stream : r.elements) {
                if (stream.size() != 2) continue;
                for (auto& e : streams::parseEntries(stream[1])) {
                    Inbound in;
                    in.id = e.id;
                    if (auto msg = e.hasData ? protocol::parse(e.payload) : std::nullopt) {
                        in.ok = true;
                        in.msg = *msg;
                    } else {
                        malformed.fetch_add(1, std::memory_order_relaxed);
                    }
                    pushBlocking(*inQ, in);
                }
            }
        }
        ingestDone.store(true);
    });

    // ---------------- matching ----------------
    auto lastReport = std::chrono::steady_clock::now();
    while (true) {
        auto in = inQ->pop();
        if (!in) {
            if (ingestDone.load() && inQ->empty()) break;   // shutdown: everything read is processed
            std::this_thread::sleep_for(std::chrono::microseconds(50));
            continue;
        }
        if (in->ok) engine.process(in->msg, in->id.ms, sink);
        inputDone(in->id);
        updateMetrics();

        auto now = std::chrono::steady_clock::now();
        if (now - lastReport > std::chrono::seconds(5)) {
            const auto& s = engine.stats();
            std::cerr << "[engine] messages=" << s.messages << " fills=" << s.fills
                      << " rejects=" << s.rejects << " malformed=" << malformed.load()
                      << " seq=" << engine.lastSeq() << " in_queue=" << inQ->size()
                      << " out_queue=" << outQ->size() << "\n";
            lastReport = now;
        }
    }
    matchingDone.store(true);
    ingest.join();
    publisher.join();   // returns after the final write + XACK
    std::cerr << "[engine] stopped cleanly: messages=" << engine.stats().messages << " seq=" << engine.lastSeq()
              << " acked=" << metrics.acked.load() << "\n";
    return 0;
}

}  // namespace

int main() {
    // Any Redis failure ends the process (non-zero); the supervisor restarts
    // it and startup recovery picks up where it left off.
    try {
        return run();
    } catch (const std::exception& e) {
        std::cerr << "[engine] fatal: " << e.what() << "\n";
        return 1;
    }
}
