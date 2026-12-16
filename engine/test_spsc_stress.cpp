// SPSC queue stress test: one producer, one consumer, N items through a
// small ring so it is full/empty constantly. Checks every item arrives once
// and in order. Meant to run under ThreadSanitizer (FINSTREAM_SANITIZE=thread).
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include "SPSCQueue.h"

struct Item { uint64_t seq; uint64_t check; char pad[48]; };

int main(int argc, char** argv) {
    const uint64_t n = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 2000000;
    static SPSCQueue<Item, 1024> q;
    std::thread producer([&] {
        for (uint64_t i = 0; i < n; ++i) {
            Item it{i, i * 0x9E3779B97F4A7C15ull, {}};
            while (!q.push(it)) std::this_thread::yield();
        }
    });
    uint64_t expect = 0, bad = 0;
    while (expect < n) {
        auto it = q.pop();
        if (!it) { std::this_thread::yield(); continue; }
        if (it->seq != expect || it->check != expect * 0x9E3779B97F4A7C15ull) ++bad;
        ++expect;
    }
    producer.join();
    std::printf("spsc stress: %llu items, %llu out of order/corrupt\n",
                (unsigned long long)n, (unsigned long long)bad);
    return bad == 0 ? 0 : 1;
}
