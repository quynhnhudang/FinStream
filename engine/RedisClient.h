#pragma once
#include <string>
#include <sstream>
#include <stdexcept>
#include <cstring>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <netdb.h>

// Talks RESP directly over a TCP socket -- just enough to PUBLISH and
// SUBSCRIBE, so we don't need to link hiredis for two commands.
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
            throw std::runtime_error("RedisClient: connect failed to " + host + ":" + portStr);
        }
        freeaddrinfo(res);
    }

    ~RedisClient() { if (fd_ >= 0) close(fd_); }

    void publish(const std::string& channel, const std::string& message) {
        std::ostringstream cmd;
        cmd << "*3\r\n$7\r\nPUBLISH\r\n"
            << "$" << channel.size() << "\r\n" << channel << "\r\n"
            << "$" << message.size() << "\r\n" << message << "\r\n";
        sendAll(cmd.str());
        readLine(); // ":N\r\n" subscriber count, don't care
    }

    void subscribe(const std::string& channel) {
        std::ostringstream cmd;
        cmd << "*2\r\n$9\r\nSUBSCRIBE\r\n"
            << "$" << channel.size() << "\r\n" << channel << "\r\n";
        sendAll(cmd.str());

        // confirmation is a 3-element array: *3 / $9 subscribe / $n channel / :1
        // -- have to consume all of it or the next readMessage() desyncs.
        readLine();
        skipBulkString();
        skipBulkString();
        readLine();
    }

    std::string readMessage() {
        // *3 / $7 message / $n channel / $n payload
        readLine();
        skipBulkString();
        skipBulkString();
        std::string lenLine = readLine();
        int len = std::stoi(lenLine.substr(1));
        std::string payload = readExact(len);
        readLine();
        return payload;
    }

private:
    int fd_ = -1;
    std::string recvBuf_;

    void sendAll(const std::string& data) {
        size_t sent = 0;
        while (sent < data.size()) {
            ssize_t n = send(fd_, data.data() + sent, data.size() - sent, 0);
            if (n <= 0) throw std::runtime_error("RedisClient: send failed");
            sent += static_cast<size_t>(n);
        }
    }

    void fillBuf() {
        char tmp[4096];
        ssize_t n = recv(fd_, tmp, sizeof(tmp), 0);
        if (n <= 0) throw std::runtime_error("RedisClient: connection closed");
        recvBuf_.append(tmp, n);
    }

    std::string readLine() {
        size_t pos;
        while ((pos = recvBuf_.find("\r\n")) == std::string::npos) fillBuf();
        std::string line = recvBuf_.substr(0, pos);
        recvBuf_.erase(0, pos + 2);
        return line;
    }

    std::string readExact(size_t n) {
        while (recvBuf_.size() < n) fillBuf();
        std::string out = recvBuf_.substr(0, n);
        recvBuf_.erase(0, n);
        return out;
    }

    void skipBulkString() {
        readLine(); // $len
        readLine(); // data
    }
};
