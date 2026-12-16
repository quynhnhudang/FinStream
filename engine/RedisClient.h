#pragma once
#include <cstring>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unistd.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <sys/socket.h>
#include <netinet/tcp.h>

// Talks RESP directly over a TCP socket -- just enough for PUBLISH /
// SUBSCRIBE (and, via command(), the handful of stream commands the engine
// needs), so we don't need to link hiredis.
//
// Publishing is pipelined: appendPublish() queues commands in a reusable
// buffer, flush() writes them in one go and then consumes one reply per
// queued command. Steady state allocates nothing.
class RedisClient {
public:
    RedisClient(const std::string& host, int port) {
        struct addrinfo hints{}, *res;
        hints.ai_family = AF_INET;
        hints.ai_socktype = SOCK_STREAM;
        std::string portStr = std::to_string(port);
        if (getaddrinfo(host.c_str(), portStr.c_str(), &hints, &res) != 0)
            throw std::runtime_error("RedisClient: DNS resolution failed for " + host);
        fd_ = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
        if (fd_ < 0 || connect(fd_, res->ai_addr, res->ai_addrlen) != 0) {
            freeaddrinfo(res);
            if (fd_ >= 0) close(fd_);
            throw std::runtime_error("RedisClient: connect failed to " + host + ":" + portStr);
        }
        freeaddrinfo(res);
        int one = 1;
        setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        out_.reserve(1 << 16);
    }
    RedisClient(const RedisClient&) = delete;
    RedisClient& operator=(const RedisClient&) = delete;
    ~RedisClient() { if (fd_ >= 0) close(fd_); }

    // --- pipelined publish ---
    void appendPublish(std::string_view channel, std::string_view message) {
        appendArrayHeader(3);
        appendBulk("PUBLISH");
        appendBulk(channel);
        appendBulk(message);
        ++pending_;
    }
    size_t pending() const { return pending_; }
    size_t bufferedBytes() const { return out_.size(); }
    void flush() {
        if (out_.empty()) return;
        sendAll(out_.data(), out_.size());
        out_.clear();
        for (; pending_ > 0; --pending_) expectInteger();
    }
    void publish(std::string_view channel, std::string_view message) {
        appendPublish(channel, message);
        flush();
    }

    // --- pub/sub ---
    void subscribe(const std::string& channel) {
        appendArrayHeader(2);
        appendBulk("SUBSCRIBE");
        appendBulk(channel);
        sendAll(out_.data(), out_.size());
        out_.clear();
        // confirmation: *3 / $9 subscribe / $n channel / :1
        readLine();
        skipBulkString();
        skipBulkString();
        readLine();
    }

    // Blocks until the next pub/sub message; returns its payload.
    std::string readMessage() {
        // *3 / $7 message / $n channel / $n payload
        readLine();
        skipBulkString();
        skipBulkString();
        return readBulk();
    }

private:
    int fd_ = -1;
    std::string recvBuf_;
    size_t recvPos_ = 0;
    std::string out_;
    size_t pending_ = 0;

    void appendArrayHeader(size_t n) { out_ += '*'; out_ += std::to_string(n); out_ += "\r\n"; }
    void appendBulk(std::string_view s) {
        out_ += '$'; out_ += std::to_string(s.size()); out_ += "\r\n";
        out_.append(s.data(), s.size()); out_ += "\r\n";
    }

    void sendAll(const char* data, size_t len) {
        size_t sent = 0;
        while (sent < len) {
            ssize_t n = send(fd_, data + sent, len - sent, 0);
            if (n <= 0) throw std::runtime_error("RedisClient: send failed");
            sent += static_cast<size_t>(n);
        }
    }

    void fillBuf() {
        if (recvPos_ > 0 && recvPos_ == recvBuf_.size()) { recvBuf_.clear(); recvPos_ = 0; }
        else if (recvPos_ > (1 << 16)) { recvBuf_.erase(0, recvPos_); recvPos_ = 0; }
        char tmp[16384];
        ssize_t n = recv(fd_, tmp, sizeof(tmp), 0);
        if (n <= 0) throw std::runtime_error("RedisClient: connection closed");
        recvBuf_.append(tmp, static_cast<size_t>(n));
    }

    std::string_view readLineView() {
        size_t pos;
        while ((pos = recvBuf_.find("\r\n", recvPos_)) == std::string::npos) fillBuf();
        std::string_view line(recvBuf_.data() + recvPos_, pos - recvPos_);
        recvPos_ = pos + 2;
        return line;
    }
    std::string readLine() { return std::string(readLineView()); }

    void expectInteger() {
        std::string_view l = readLineView();
        if (l.empty() || l[0] == '-') throw std::runtime_error("RedisClient: error reply " + std::string(l));
    }

    std::string readBulk() {
        std::string len = readLine();          // $n
        if (len.size() < 2 || len[0] != '$') throw std::runtime_error("RedisClient: expected bulk string");
        long n = std::stol(len.substr(1));
        if (n < 0) return {};
        while (recvBuf_.size() - recvPos_ < size_t(n) + 2) fillBuf();
        std::string out = recvBuf_.substr(recvPos_, size_t(n));
        recvPos_ += size_t(n) + 2;
        return out;
    }
    void skipBulkString() { readBulk(); }
};
