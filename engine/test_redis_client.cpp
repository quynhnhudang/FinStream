// Integration test for RedisClient against a LIVE redis (not run by ctest).
//
//   REDIS_HOST=127.0.0.1 REDIS_PORT=6390 ./build/test_redis_client
//
// Checks a single publish, then 5000 pipelined publishes (appendPublish +
// flush) arriving complete and in order, including payloads with CR/LF and
// binary-ish bytes, which exercise RESP bulk-string framing.
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include "RedisClient.h"

int main() {
    const char* hostEnv = std::getenv("REDIS_HOST");
    const char* portEnv = std::getenv("REDIS_PORT");
    std::string host = hostEnv ? hostEnv : "127.0.0.1";
    int port = portEnv ? std::atoi(portEnv) : 6379;
    const std::string channel = "finstream_test_channel";
    const int n = 5000;

    RedisClient sub(host, port);
    sub.subscribe(channel);

    std::thread publisher([&] {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        RedisClient pub(host, port);
        pub.publish(channel, "hello world");
        for (int i = 0; i < n; ++i) {
            pub.appendPublish(channel, "msg " + std::to_string(i) + (i % 7 == 0 ? "\r\n$3\r\n*" : ""));
            if (pub.pending() == 256) pub.flush();
        }
        pub.flush();
    });

    int failures = 0;
    if (sub.readMessage() != "hello world") { std::cerr << "FAIL: single publish\n"; ++failures; }
    for (int i = 0; i < n; ++i) {
        std::string want = "msg " + std::to_string(i) + (i % 7 == 0 ? "\r\n$3\r\n*" : "");
        std::string got = sub.readMessage();
        if (got != want) {
            std::cerr << "FAIL: message " << i << ": got [" << got << "]\n";
            ++failures;
            break;
        }
    }
    publisher.join();
    std::cerr << (failures ? "redis client test FAILED\n" : "redis client test: single + 5000 pipelined publishes OK\n");
    return failures ? 1 : 0;
}
