// Offline replay: order messages (one JSON object per line) on stdin ->
// engine events (one JSON object per line) on stdout. Same Engine as the
// Redis process. Used by the differential test against the Python
// reference book (engine/test_differential.py).
//
//   ./replay < orders.jsonl > events.jsonl
#include <iostream>
#include <string>
#include "Engine.h"
#include "Protocol.h"

namespace {
struct StdoutSink {
    void ack(const InMsg& m, uint64_t ts) { std::cout << protocol::ackJson(m, ts) << '\n'; }
    void trade(const char* s, const Fill& f, uint64_t ts) { std::cout << protocol::tradeJson(s, f, ts) << '\n'; }
    void cancelled(const InMsg& m, const OrderResult& r, uint64_t ts) { std::cout << protocol::cancelJson(m, r, ts) << '\n'; }
    void modified(const InMsg& m, const OrderResult& r, uint64_t ts) { std::cout << protocol::modifyJson(m, r, ts) << '\n'; }
    void rejected(const InMsg& m, Reject w, uint64_t ts) { std::cout << protocol::rejectJson(m, w, ts) << '\n'; }
};
}  // namespace

int main() {
    std::ios::sync_with_stdio(false);
    Engine engine;
    StdoutSink sink;
    std::string line;
    uint64_t lineNo = 0, malformed = 0;
    while (std::getline(std::cin, line)) {
        ++lineNo;
        auto msg = protocol::parse(line);
        if (!msg) { ++malformed; continue; }
        engine.process(*msg, lineNo, sink);   // line number as clock if no "ts"
    }
    std::cerr << "[replay] lines=" << lineNo << " malformed=" << malformed
              << " fills=" << engine.stats().fills << "\n";
    return 0;
}
