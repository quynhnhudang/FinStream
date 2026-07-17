#include <iostream>
#include <thread>
#include <chrono>
#include "RedisClient.h"

int main() {
    RedisClient sub("127.0.0.1", 6379);
    std::cerr << "connected sub client\n";
    sub.subscribe("test_channel");
    std::cerr << "subscribed\n";

    std::thread publisher([]() {
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
        RedisClient pub("127.0.0.1", 6379);
        pub.publish("test_channel", "hello world");
        std::cerr << "published\n";
    });

    std::string msg = sub.readMessage();
    std::cerr << "received: [" << msg << "]\n";
    publisher.join();
    return msg == "hello world" ? 0 : 1;
}
