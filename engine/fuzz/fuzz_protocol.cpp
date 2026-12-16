// Fuzz harness for protocol::parse (the untrusted-input boundary).
//
// Two entry points:
//  * LLVMFuzzerTestOneInput -- for libFuzzer (build with -fsanitize=fuzzer,
//    -DFINSTREAM_LIBFUZZER; needs an LLVM toolchain that ships libFuzzer,
//    which Apple clang does not)
//  * main() -- a self-contained randomized mutation fuzzer: starts from
//    valid messages and applies byte flips, insertions, deletions,
//    duplications, key splices, truncations and pure noise. Build it with
//    -fsanitize=address,undefined so memory errors abort the run.
//
//   fuzz_protocol [iterations=2000000] [seed=1]
//
// Beyond "doesn't crash", every successful parse is checked for invariants
// (symbol fits and is NUL-terminated, price > 0 for new/modify, side valid),
// and every input is also run through the DOM-based reference parser
// (ParseDom.h): both must accept/reject the same inputs and produce
// identical messages.
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <random>
#include <string>
#include <vector>
#include "../Protocol.h"
#include "ParseDom.h"

static const std::string* g_input = nullptr;   // for failure reports

[[noreturn]] static void fail(const char* what) {
    std::fprintf(stderr, "INVARIANT VIOLATION: %s\ninput (%zu bytes): ", what, g_input ? g_input->size() : 0);
    if (g_input) for (unsigned char c : *g_input) {
        if (c >= 32 && c < 127) std::fputc(c, stderr); else std::fprintf(stderr, "\\x%02x", c);
    }
    std::fputc('\n', stderr);
    std::abort();
}

static void checkInvariants(const InMsg& m) {
    size_t len = strnlen(m.symbol, sizeof(m.symbol));
    if (len == 0 || len >= sizeof(m.symbol)) fail("bad symbol length");
    if (m.type != MsgType::Cancel && m.priceTicks == 0) fail("price that rounds to 0 ticks accepted");
    if (m.side != Side::Buy && m.side != Side::Sell) fail("bad side");
}

static bool sameMsg(const InMsg& a, const InMsg& b) {
    return a.type == b.type && a.side == b.side && std::memcmp(a.symbol, b.symbol, sizeof(a.symbol)) == 0 &&
           a.id == b.id && a.priceTicks == b.priceTicks && a.quantity == b.quantity &&
           a.traderId == b.traderId && a.ts == b.ts;
}

// Parse one input; returns whether it was accepted.
static bool one(const std::string& s) {
    g_input = &s;
    auto m = protocol::parse(s);
    auto ref = protocol_ref::parse(s);
    if (m.has_value() != ref.has_value()) fail(m ? "SAX parser accepted, DOM reference rejected"
                                                 : "SAX parser rejected, DOM reference accepted");
    if (!m) return false;
    if (!sameMsg(*m, *ref)) fail("SAX and DOM parsers disagree on field values");
    checkInvariants(*m);
    return true;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    one(std::string(reinterpret_cast<const char*>(data), size));
    return 0;
}

#ifndef FINSTREAM_LIBFUZZER
int main(int argc, char** argv) {
    long iters = argc > 1 ? std::atol(argv[1]) : 2000000;
    std::mt19937_64 rng(argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 1);
    const std::vector<std::string> seeds = {
        R"({"type":"new","id":1,"symbol":"AAPL","side":"buy","price":"150.25","quantity":10,"trader":7})",
        R"({"id":2,"symbol":"MSFT","side":"sell","price":"99.99","quantity":1})",
        R"({"type":"cancel","id":1,"symbol":"AAPL","trader":7})",
        R"({"type":"modify","id":1,"symbol":"AAPL","price":"150.20","quantity":5,"trader":7,"ts":1700000000000})",
        R"({"id":3,"symbol":"X","side":"buy","price":"1.00","quantity":2,"price":"2.50","meta":{"id":9,"price":[1,{"q":2}]},"trader":null})",
        R"({"type":"modify","id":-0,"symbol":"A.B-C_1","price":12,"quantity":0,"ts":0,"id":7})",
        R"({"type":"new","id":18446744073709551615,"symbol":"ABCDEFGHIJKLMNO","side":"buy","price":1e3,"quantity":4294967295})",
    };
    const char* tokens[] = {"\"", ":", ",", "{", "}", "[", "]", "\\", "\\u0000", "-", "e", "E", ".", "1e308",
                            "NaN", "inf", "-1", "null", "true", "\"id\"", "\"price\"", "\"quantity\"",
                            "\"symbol\"", "\"side\"", "\"type\"", "\"trader\"", "\"ts\"", " ", "\n", "\xff"};
    auto rnd = [&](size_t n) { return n ? size_t(rng() % n) : 0; };
    long accepted = 0;
    for (long it = 0; it < iters; ++it) {
        std::string s = seeds[rnd(seeds.size())];
        int nmut = 1 + int(rnd(8));
        for (int k = 0; k < nmut; ++k) {
            switch (rnd(8)) {
                case 0: if (!s.empty()) s[rnd(s.size())] ^= char(1 << rnd(8)); break;          // bit flip
                case 1: s.insert(rnd(s.size() + 1), 1, char(rng())); break;                     // random byte
                case 2: if (!s.empty()) { size_t a = rnd(s.size()); s.erase(a, rnd(s.size() - a + 1)); } break;
                case 3: if (!s.empty()) { size_t a = rnd(s.size()); s.insert(rnd(s.size() + 1), s.substr(a, rnd(16))); } break;
                case 4: s.insert(rnd(s.size() + 1), tokens[rnd(sizeof(tokens) / sizeof(*tokens))]); break;
                case 5: s.resize(rnd(s.size() + 1)); break;                                     // truncate
                case 6: { std::string junk(rnd(64), '\0'); for (auto& c : junk) c = char(rng()); s = junk; } break;
                case 7: s += seeds[rnd(seeds.size())]; break;                                   // concatenation
            }
        }
        accepted += one(s);
    }
    std::printf("fuzz_protocol: %ld inputs, %ld parsed OK, no crashes or invariant violations\n", iters, accepted);
    return 0;
}
#endif
