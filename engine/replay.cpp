// Offline replay: order messages (one JSON object per line) on stdin ->
// engine events (one JSON object per line) on stdout. Same Engine and
// parser as the Redis process. Used by the differential test against the
// Python reference book (engine/test_differential.py) and as a
// single-threaded end-to-end throughput check (docs/benchmarks.md).
//
//   ./replay < orders.jsonl > events.jsonl
//
// Plain stdio with a 1 MiB output buffer: iostreams (char-at-a-time
// getline, many small writes) made I/O the dominant cost.
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>
#include "Engine.h"
#include "Protocol.h"

namespace {
void emit(const std::string& s) {
    std::fwrite(s.data(), 1, s.size(), stdout);
    std::fputc('\n', stdout);
}

struct StdoutSink {
    void ack(const InMsg& m, uint64_t ts, uint64_t q) { emit(protocol::ackJson(m, ts, q)); }
    void trade(const InMsg& m, const Fill& f, uint64_t ts, uint64_t q) { emit(protocol::tradeJson(m.symbol, f, ts, q)); }
    void cancelled(const InMsg& m, const OrderResult& r, uint64_t ts, uint64_t q) { emit(protocol::cancelJson(m, r, ts, q)); }
    void modified(const InMsg& m, const OrderResult& r, uint64_t ts, uint64_t q) { emit(protocol::modifyJson(m, r, ts, q)); }
    void rejected(const InMsg& m, Reject w, uint64_t ts, uint64_t q) { emit(protocol::rejectJson(m, w, ts, q)); }
};
}  // namespace

int main() {
    static char outBuf[1 << 20];
    std::setvbuf(stdout, outBuf, _IOFBF, sizeof(outBuf));
    Engine engine;
    StdoutSink sink;
    char* line = nullptr;
    size_t cap = 0;
    ssize_t len;
    uint64_t lineNo = 0, malformed = 0;
    while ((len = ::getline(&line, &cap, stdin)) >= 0) {   // POSIX getline: reuses one buffer
        ++lineNo;
        std::string_view text(line, size_t(len));
        if (!text.empty() && text.back() == '\n') text.remove_suffix(1);
        auto msg = protocol::parse(text);
        if (!msg) { ++malformed; continue; }
        engine.process(*msg, lineNo, sink);   // line number as clock if no "ts"
    }
    std::free(line);
    std::fflush(stdout);
    std::fprintf(stderr, "[replay] lines=%llu malformed=%llu fills=%llu\n", (unsigned long long)lineNo,
                 (unsigned long long)malformed, (unsigned long long)engine.stats().fills);
    return 0;
}
