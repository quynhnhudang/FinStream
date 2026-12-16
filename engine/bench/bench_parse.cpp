// Parser micro-benchmark: protocol::parse() over a corpus of real wire
// messages (one JSON object per line), repeated until `min_msgs` parses have
// run. Reports ns/message and messages/sec (median of `repeats` runs).
//
//   bench_parse corpus.jsonl [min_msgs=2000000] [repeats=5]
//
// Only depends on protocol::parse() and InMsg, so the same file compiles
// against an older Protocol.h for before/after comparisons; with
// -DBENCH_PARSE_DOM it times the DOM-based reference parser instead
// (see docs/benchmarks.md).
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <string>
#include <vector>
#ifdef BENCH_PARSE_DOM
#include "fuzz/ParseDom.h"
#define PARSE protocol_ref::parse
#else
#include "Protocol.h"
#define PARSE protocol::parse
#endif

int main(int argc, char** argv) {
    if (argc < 2) { std::fprintf(stderr, "usage: bench_parse corpus.jsonl [min_msgs] [repeats]\n"); return 2; }
    std::ifstream in(argv[1]);
    std::vector<std::string> lines;
    for (std::string l; std::getline(in, l);) if (!l.empty()) lines.push_back(l);
    if (lines.empty()) { std::fprintf(stderr, "empty corpus\n"); return 2; }
    size_t minMsgs = argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 2000000;
    int repeats = argc > 3 ? std::atoi(argv[3]) : 5;
    size_t passes = (minMsgs + lines.size() - 1) / lines.size();
    size_t total = passes * lines.size();

    std::vector<double> nsPerMsg;
    uint64_t checksum = 0, ok = 0;
    for (int r = 0; r < repeats; ++r) {
        auto t0 = std::chrono::steady_clock::now();
        for (size_t p = 0; p < passes; ++p)
            for (const auto& l : lines)
                if (auto m = PARSE(l)) { checksum += m->id ^ m->quantity; ++ok; }
        auto dt = std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - t0).count();
        nsPerMsg.push_back(dt / total);
    }
    std::sort(nsPerMsg.begin(), nsPerMsg.end());
    double med = nsPerMsg[nsPerMsg.size() / 2];
    std::printf("corpus %zu lines, %zu parses/run, accepted %.1f%%, checksum %llu\n", lines.size(), total,
                100.0 * ok / (double(total) * repeats), (unsigned long long)checksum);
    std::printf("median %.1f ns/msg = %.2fM msgs/s (runs:", med, 1e3 / med);
    for (double v : nsPerMsg) std::printf(" %.1f", v);
    std::printf(" ns)\n");
}
