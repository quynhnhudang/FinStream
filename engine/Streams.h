#pragma once
// Redis Streams helpers for the engine process (see main.cpp for how they
// fit together, and README "Delivery guarantees").
#include <cstdint>
#include <cstdio>
#include <optional>
#include <string>
#include <vector>
#include "RedisClient.h"

namespace streams {

// A stream entry id "<ms>-<seq>". Redis assigns them in increasing order,
// and <ms> is the server time at XADD; the engine uses it as its clock so
// that reprocessing an entry yields byte-identical events.
struct StreamId {
    uint64_t ms = 0, seq = 0;

    static std::optional<StreamId> parse(const std::string& s) {
        StreamId id;
        size_t dash = s.find('-');
        if (dash == std::string::npos || dash == 0 || dash + 1 == s.size()) return std::nullopt;
        for (size_t i = 0; i < s.size(); ++i) {
            if (i == dash) continue;
            if (s[i] < '0' || s[i] > '9') return std::nullopt;
            uint64_t& part = i < dash ? id.ms : id.seq;
            part = part * 10 + uint64_t(s[i] - '0');
        }
        return id;
    }
    // Writes "<ms>-<seq>" into buf (>= 42 bytes); returns its length.
    int format(char* buf, size_t n) const {
        return std::snprintf(buf, n, "%llu-%llu", (unsigned long long)ms, (unsigned long long)seq);
    }
    std::string str() const { char b[48]; format(b, sizeof b); return b; }
    bool operator<(const StreamId& o) const { return ms != o.ms ? ms < o.ms : seq < o.seq; }
    bool operator>=(const StreamId& o) const { return !(*this < o); }
    bool isZero() const { return ms == 0 && seq == 0; }
};

struct Entry {
    StreamId id;
    std::string payload;   // the "data" field; empty if absent
    bool hasData = false;
};

// Entries from an XRANGE reply, or from one stream of an XREADGROUP reply:
// [[id, [field, value, ...]], ...]
inline std::vector<Entry> parseEntries(const RedisReply& arr) {
    std::vector<Entry> out;
    if (arr.type != RedisReply::Array) return out;
    out.reserve(arr.size());
    for (const auto& e : arr.elements) {
        if (e.type != RedisReply::Array || e.size() != 2) continue;
        auto id = StreamId::parse(e[0].str);
        if (!id) continue;
        Entry entry;
        entry.id = *id;
        const RedisReply& fields = e[1];
        for (size_t i = 0; i + 1 < fields.size(); i += 2)
            if (fields[i].str == "data") { entry.payload = fields[i + 1].str; entry.hasData = true; }
        out.push_back(std::move(entry));
    }
    return out;
}

// XGROUP CREATE <stream> <group> 0 MKSTREAM; "already exists" is fine.
inline void ensureGroup(RedisClient& c, const std::string& stream, const std::string& group) {
    RedisReply r = c.command({"XGROUP", "CREATE", stream, group, "0", "MKSTREAM"});
    if (r.isError() && r.str.rfind("BUSYGROUP", 0) != 0)
        throw RedisError("XGROUP CREATE " + stream + " " + group + ": " + r.str);
}

// Value for `key` in a flat [k, v, k, v, ...] reply (XINFO output).
inline const RedisReply* field(const RedisReply& kv, const std::string& key) {
    for (size_t i = 0; i + 1 < kv.size(); i += 2)
        if (kv[i].str == key) return &kv[i + 1];
    return nullptr;
}

// The group's last-delivered-id (0-0 if nothing was ever delivered).
inline StreamId lastDeliveredId(RedisClient& c, const std::string& stream, const std::string& group) {
    RedisReply r = c.command({"XINFO", "GROUPS", stream});
    if (r.isError()) throw RedisError("XINFO GROUPS " + stream + ": " + r.str);
    for (const auto& g : r.elements) {
        const RedisReply* name = field(g, "name");
        const RedisReply* last = field(g, "last-delivered-id");
        if (name && last && name->str == group) return StreamId::parse(last->str).value_or(StreamId{});
    }
    throw RedisError("group " + group + " not found on " + stream);
}

// Oldest entry that was delivered to the group but not acknowledged.
inline std::optional<StreamId> firstPending(RedisClient& c, const std::string& stream, const std::string& group) {
    RedisReply r = c.command({"XPENDING", stream, group, "-", "+", "1"});
    if (r.isError()) throw RedisError("XPENDING: " + r.str);
    if (r.type != RedisReply::Array || r.size() == 0) return std::nullopt;
    return StreamId::parse(r[0][0].str);
}

// True if entries were ever trimmed from the stream (then a full replay of
// the stream no longer reproduces the book or the seq numbering).
inline bool wasTrimmed(RedisClient& c, const std::string& stream) {
    RedisReply r = c.command({"XINFO", "STREAM", stream});
    if (r.isError()) return false;
    const RedisReply* len = field(r, "length");
    const RedisReply* added = field(r, "entries-added");   // Redis >= 7
    return len && added && added->integer > len->integer;
}

}  // namespace streams
