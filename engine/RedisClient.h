#pragma once
#include <cstring>
#include <initializer_list>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>
#include <unistd.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <sys/socket.h>
#include <netinet/tcp.h>

// One RESP2 reply, fully materialized. Used for the low-rate commands
// (XREADGROUP batches, XINFO, XPENDING, XRANGE during recovery); the
// publish path skips replies without building these.
struct RedisReply {
    enum Type { Nil, Status, Error, Integer, Bulk, Array } type = Nil;
    std::string str;        // Status / Error / Bulk
    long long integer = 0;  // Integer
    std::vector<RedisReply> elements;  // Array

    bool isNil() const { return type == Nil; }
    bool isError() const { return type == Error; }
    const RedisReply& operator[](size_t i) const { return elements.at(i); }
    size_t size() const { return elements.size(); }
};

struct RedisError : std::runtime_error {
    using std::runtime_error::runtime_error;
};

// Talks RESP directly over a TCP socket, so we don't need to link hiredis.
//
// Two ways to send commands:
//  * command(args...) -- send one command, wait for and return its reply.
//  * append(args...) + flush() -- pipelining: queue commands in a reusable
//    buffer, write them in one go, then consume one reply per command
//    (throwing RedisError on the first error reply). Steady state allocates
//    nothing. Redis executes a connection's commands in order, so a command
//    appended after others runs after them.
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

    // --- pipelining ---
    void append(std::initializer_list<std::string_view> args) {
        appendArrayHeader(args.size());
        for (auto a : args) appendBulk(a);
        ++pending_;
    }
    // Variable-length command (e.g. XACK with many ids): header first, then
    // appendArg() exactly n times.
    void appendCommandHeader(size_t n) { appendArrayHeader(n); ++pending_; }
    void appendArg(std::string_view a) { appendBulk(a); }

    size_t pending() const { return pending_; }
    size_t bufferedBytes() const { return out_.size(); }
    void flush() {
        if (out_.empty()) return;
        sendAll(out_.data(), out_.size());
        out_.clear();
        std::string firstError;
        for (; pending_ > 0; --pending_) {
            std::string err = skipReply();
            if (!err.empty() && firstError.empty()) firstError = err;
        }
        if (!firstError.empty()) throw RedisError("RedisClient: error reply: " + firstError);
    }

    // --- one-shot commands ---
    RedisReply command(std::initializer_list<std::string_view> args) {
        if (pending_ != 0) throw std::logic_error("RedisClient::command with pipelined commands queued");
        appendArrayHeader(args.size());
        for (auto a : args) appendBulk(a);
        sendAll(out_.data(), out_.size());
        out_.clear();
        return readReply();
    }
    void publish(std::string_view channel, std::string_view message) {
        append({"PUBLISH", channel, message});
        flush();
    }

    // --- pub/sub (kept for test_redis_client) ---
    void subscribe(const std::string& channel) {
        RedisReply r = command({"SUBSCRIBE", channel});
        if (r.type != RedisReply::Array) throw RedisError("RedisClient: SUBSCRIBE failed");
    }
    // Blocks until the next pub/sub message; returns its payload.
    std::string readMessage() {
        RedisReply r = readReply();   // ["message", channel, payload]
        if (r.type != RedisReply::Array || r.size() != 3) throw RedisError("RedisClient: unexpected pub/sub reply");
        return r[2].str;
    }

    RedisReply readReply() {
        std::string_view line = readLineView();
        if (line.empty()) throw RedisError("RedisClient: empty reply line");
        char t = line[0];
        std::string rest(line.substr(1));
        RedisReply r;
        switch (t) {
            case '+': r.type = RedisReply::Status; r.str = std::move(rest); return r;
            case '-': r.type = RedisReply::Error; r.str = std::move(rest); return r;
            case ':': r.type = RedisReply::Integer; r.integer = std::stoll(rest); return r;
            case '$': {
                long long n = std::stoll(rest);
                if (n < 0) return r;   // Nil
                r.type = RedisReply::Bulk;
                r.str = std::string(readBytes(size_t(n)));
                return r;
            }
            case '*': {
                long long n = std::stoll(rest);
                if (n < 0) return r;   // Nil array
                r.type = RedisReply::Array;
                r.elements.reserve(size_t(n));
                for (long long i = 0; i < n; ++i) r.elements.push_back(readReply());
                return r;
            }
        }
        throw RedisError("RedisClient: bad reply type '" + std::string(1, t) + "'");
    }

private:
    int fd_ = -1;
    std::string recvBuf_;
    size_t recvPos_ = 0;
    std::string out_;
    size_t pending_ = 0;

    void appendArrayHeader(size_t n) { out_ += '*'; appendNumber(n); out_ += "\r\n"; }
    void appendBulk(std::string_view s) {
        out_ += '$'; appendNumber(s.size()); out_ += "\r\n";
        out_.append(s.data(), s.size()); out_ += "\r\n";
    }
    void appendNumber(size_t n) {   // no std::to_string temporary
        char buf[24];
        int len = 0;
        do { buf[len++] = char('0' + n % 10); n /= 10; } while (n);
        while (len) out_ += buf[--len];
    }

    void sendAll(const char* data, size_t len) {
        size_t sent = 0;
        while (sent < len) {
            ssize_t n = send(fd_, data + sent, len - sent, 0);
            if (n <= 0) throw RedisError("RedisClient: send failed");
            sent += static_cast<size_t>(n);
        }
    }

    void fillBuf() {
        if (recvPos_ > 0 && recvPos_ == recvBuf_.size()) { recvBuf_.clear(); recvPos_ = 0; }
        else if (recvPos_ > (1 << 16)) { recvBuf_.erase(0, recvPos_); recvPos_ = 0; }
        char tmp[16384];
        ssize_t n = recv(fd_, tmp, sizeof(tmp), 0);
        if (n <= 0) throw RedisError("RedisClient: connection closed");
        recvBuf_.append(tmp, static_cast<size_t>(n));
    }

    // Views stay valid only until the next read.
    std::string_view readLineView() {
        size_t pos;
        while ((pos = recvBuf_.find("\r\n", recvPos_)) == std::string::npos) fillBuf();
        std::string_view line(recvBuf_.data() + recvPos_, pos - recvPos_);
        recvPos_ = pos + 2;
        return line;
    }
    std::string_view readBytes(size_t n) {   // n bytes + trailing CRLF
        while (recvBuf_.size() - recvPos_ < n + 2) fillBuf();
        std::string_view s(recvBuf_.data() + recvPos_, n);
        recvPos_ += n + 2;
        return s;
    }

    static long long parseLen(std::string_view s) {
        bool neg = !s.empty() && s[0] == '-';
        long long v = 0;
        for (size_t i = neg ? 1 : 0; i < s.size(); ++i) v = v * 10 + (s[i] - '0');
        return neg ? -v : v;
    }

    // Consume one reply without materializing it. Returns the error text if
    // the reply (or any nested element) is an error, else "".
    std::string skipReply() {
        std::string_view line = readLineView();
        if (line.empty()) throw RedisError("RedisClient: empty reply line");
        switch (line[0]) {
            case '-': return std::string(line.substr(1));
            case '+': case ':': return {};
            case '$': {
                long long n = parseLen(line.substr(1));
                if (n >= 0) readBytes(size_t(n));
                return {};
            }
            case '*': {
                long long n = parseLen(line.substr(1));
                std::string err;
                for (long long i = 0; i < n; ++i) {
                    std::string e = skipReply();
                    if (!e.empty() && err.empty()) err = e;
                }
                return err;
            }
        }
        throw RedisError("RedisClient: bad reply type");
    }
};
