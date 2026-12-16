#pragma once
// Minimal HTTP endpoint for Prometheus scraping and health checks:
//
//   GET /metrics  -> Prometheus text exposition format
//   GET /healthz  -> 200 "ok" once startup recovery has finished, else 503
//
// One background thread, one request per connection (HTTP/1.0 style,
// Connection: close). Values are atomics written by the engine threads
// with relaxed stores, so scraping never blocks or races the hot path.
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <functional>
#include <iostream>
#include <string>
#include <thread>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

struct EngineMetrics {
    std::atomic<uint64_t> orders{0};        // input messages processed (incl. rejected)
    std::atomic<uint64_t> fills{0};
    std::atomic<uint64_t> rejects{0};
    std::atomic<uint64_t> malformed{0};
    std::atomic<uint64_t> published{0};     // events written to Redis
    std::atomic<uint64_t> acked{0};         // input entries acknowledged
    std::atomic<uint64_t> lastSeq{0};
    std::atomic<uint64_t> recoveryReplayed{0};
    std::atomic<uint64_t> recoveryReprocessed{0};
    std::atomic<bool> ready{false};         // recovery finished
    std::function<size_t()> inQueueDepth;   // set before the server starts
    std::function<size_t()> outQueueDepth;

    std::string render() const {
        std::string out;
        auto metric = [&](const char* name, const char* type, const char* help, uint64_t v) {
            char buf[512];
            std::snprintf(buf, sizeof buf, "# HELP %s %s\n# TYPE %s %s\n%s %llu\n", name, help, name, type, name,
                          (unsigned long long)v);
            out += buf;
        };
        auto ld = [](const std::atomic<uint64_t>& a) { return a.load(std::memory_order_relaxed); };
        metric("engine_orders_total", "counter", "Order messages processed (new/cancel/modify, incl. rejected).", ld(orders));
        metric("engine_fills_total", "counter", "Trades (fills) produced.", ld(fills));
        metric("engine_rejects_total", "counter", "Messages rejected (unknown id, out of range, ...).", ld(rejects));
        metric("engine_malformed_total", "counter", "Input entries that failed to parse (dropped).", ld(malformed));
        metric("engine_events_published_total", "counter", "Events written to the trades/order_events streams.", ld(published));
        metric("engine_inputs_acked_total", "counter", "Input stream entries acknowledged.", ld(acked));
        metric("engine_last_seq", "gauge", "seq of the last event produced.", ld(lastSeq));
        metric("engine_input_queue_depth", "gauge", "Parsed orders waiting for the matching thread.",
               inQueueDepth ? inQueueDepth() : 0);
        metric("engine_output_queue_depth", "gauge", "Events waiting for the publisher thread.",
               outQueueDepth ? outQueueDepth() : 0);
        metric("engine_recovery_replayed", "gauge", "Acknowledged entries replayed silently at startup.", ld(recoveryReplayed));
        metric("engine_recovery_reprocessed", "gauge", "Pending entries reprocessed at startup.", ld(recoveryReprocessed));
        metric("engine_ready", "gauge", "1 once startup recovery has finished.", ready.load() ? 1 : 0);
        return out;
    }
};

// Serves EngineMetrics until `stop` becomes true (checked every 200 ms).
class MetricsServer {
public:
    MetricsServer(EngineMetrics& m, int port, const std::atomic<bool>& stop) : m_(m), stop_(stop) {
        fd_ = socket(AF_INET, SOCK_STREAM, 0);
        int one = 1;
        setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        addr.sin_port = htons(uint16_t(port));
        if (fd_ < 0 || bind(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof addr) != 0 || listen(fd_, 16) != 0) {
            std::cerr << "[engine] metrics: cannot listen on :" << port << " (errno " << errno << "), disabled\n";
            if (fd_ >= 0) close(fd_);
            fd_ = -1;
            return;
        }
        thread_ = std::thread([this] { loop(); });
    }
    ~MetricsServer() {
        if (thread_.joinable()) thread_.join();
        if (fd_ >= 0) close(fd_);
    }

private:
    EngineMetrics& m_;
    const std::atomic<bool>& stop_;
    int fd_ = -1;
    std::thread thread_;

    void loop() {
        while (!stop_.load()) {
            pollfd p{fd_, POLLIN, 0};
            if (poll(&p, 1, 200) <= 0) continue;
            int c = accept(fd_, nullptr, nullptr);
            if (c < 0) continue;
            timeval tv{1, 0};   // don't let a slow client stall the loop
            setsockopt(c, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
            char req[1024];
            ssize_t n = recv(c, req, sizeof req - 1, 0);
            std::string path;
            if (n > 0) {
                req[n] = 0;
                std::string line(req, strcspn(req, "\r\n"));   // "GET /metrics HTTP/1.1"
                size_t a = line.find(' '), b = line.rfind(' ');
                if (a != std::string::npos && b > a) path = line.substr(a + 1, b - a - 1);
            }
            int status = 200;
            std::string body, type = "text/plain; charset=utf-8";
            if (path == "/metrics") {
                body = m_.render();
                type = "text/plain; version=0.0.4; charset=utf-8";
            } else if (path == "/healthz") {
                status = m_.ready.load() ? 200 : 503;
                body = status == 200 ? "ok\n" : "recovering\n";
            } else {
                status = 404;
                body = "not found\n";
            }
            std::string resp = "HTTP/1.0 " + std::to_string(status) +
                               (status == 200 ? " OK" : status == 503 ? " Service Unavailable" : " Not Found") +
                               "\r\nContent-Type: " + type + "\r\nContent-Length: " + std::to_string(body.size()) +
                               "\r\nConnection: close\r\n\r\n" + body;
            send(c, resp.data(), resp.size(), 0);   // SIGPIPE is ignored process-wide (main.cpp)
            close(c);
        }
    }
};
