#pragma once
// Wire format between Redis and the engine.
//
// Incoming (channel "orders"), JSON objects:
//   {"type":"new",   "id":1, "symbol":"AAPL", "side":"buy", "price":"150.25", "quantity":10, "trader":7}
//   {"type":"cancel","id":1, "symbol":"AAPL", "trader":7}
//   {"type":"modify","id":1, "symbol":"AAPL", "price":"150.20", "quantity":5, "trader":7}
// "type" defaults to "new" and "trader" to 0 (older generators).
// Optional "ts" (ms) overrides the engine clock -- used for deterministic replay.
// For modify, "quantity" is the new OPEN quantity.
//
// Outgoing: trades on "trades", everything else on "order_events" (see the
// to*Json functions below for the exact shapes).
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <optional>
#include <string>
#include "OrderBook.h"

enum class MsgType : uint8_t { New, Cancel, Modify };

// Fixed-size so it can travel through the SPSC queue without allocating.
struct InMsg {
    MsgType type = MsgType::New;
    Side side = Side::Buy;
    char symbol[16] = {};
    uint64_t id = 0;
    uint64_t priceTicks = 0;
    uint32_t quantity = 0;
    uint32_t traderId = 0;
    int64_t ts = -1;   // -1: use engine clock
};

namespace protocol {

// ---------- parsing (hand-rolled; fixed flat schema) ----------

// Raw value text for "key", or nullopt if absent. Handles quoted and bare
// values; no nesting/escapes (none appear in this schema).
inline std::optional<std::string> field(const std::string& json, const char* key) {
    std::string pat = std::string("\"") + key + "\"";
    size_t pos = json.find(pat);
    if (pos == std::string::npos) return std::nullopt;
    pos = json.find(':', pos + pat.size());
    if (pos == std::string::npos) return std::nullopt;
    ++pos;
    while (pos < json.size() && (json[pos] == ' ' || json[pos] == '"')) ++pos;
    size_t end = pos;
    while (end < json.size() && json[end] != ',' && json[end] != '}' && json[end] != '"') ++end;
    return json.substr(pos, end - pos);
}

// Price string -> integer cents. 1 tick = $0.01.
inline uint64_t toTicks(double price) { return static_cast<uint64_t>(price * 100.0 + 0.5); }

inline std::optional<InMsg> parse(const std::string& json) {
    try {
        InMsg m;
        auto type = field(json, "type");
        if (!type || *type == "new") m.type = MsgType::New;
        else if (*type == "cancel") m.type = MsgType::Cancel;
        else if (*type == "modify") m.type = MsgType::Modify;
        else return std::nullopt;

        auto id = field(json, "id");
        auto sym = field(json, "symbol");
        if (!id || !sym || sym->empty() || sym->size() >= sizeof(m.symbol)) return std::nullopt;
        m.id = std::stoull(*id);
        std::memcpy(m.symbol, sym->data(), sym->size());
        if (auto t = field(json, "trader")) m.traderId = static_cast<uint32_t>(std::stoul(*t));
        if (auto ts = field(json, "ts")) m.ts = std::stoll(*ts);

        if (m.type != MsgType::Cancel) {
            auto price = field(json, "price"), qty = field(json, "quantity");
            if (!price || !qty) return std::nullopt;
            double p = std::stod(*price);
            if (!(p > 0) || p > 1e9) return std::nullopt;
            m.priceTicks = toTicks(p);
            long long q = std::stoll(*qty);
            if (q < 0 || q > UINT32_MAX) return std::nullopt;
            m.quantity = static_cast<uint32_t>(q);
        }
        if (m.type == MsgType::New) {
            auto side = field(json, "side");
            if (!side || (*side != "buy" && *side != "sell")) return std::nullopt;
            m.side = *side == "buy" ? Side::Buy : Side::Sell;
        }
        return m;
    } catch (...) {   // stoull/stod on garbage
        return std::nullopt;
    }
}

// ---------- serialization ----------

inline const char* sideName(Side s) { return s == Side::Buy ? "buy" : "sell"; }

// Exact 2-decimal price from ticks (no floating-point formatting surprises).
inline std::string price(uint64_t ticks) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%llu.%02llu",
                  static_cast<unsigned long long>(ticks / 100), static_cast<unsigned long long>(ticks % 100));
    return buf;
}

inline std::string tradeJson(const char* symbol, const Fill& f, uint64_t ts) {
    char buf[384];
    std::snprintf(buf, sizeof(buf),
        "{\"type\":\"trade\",\"symbol\":\"%s\",\"price\":%s,\"quantity\":%u,"
        "\"resting_order_id\":%llu,\"incoming_order_id\":%llu,"
        "\"resting_trader\":%u,\"incoming_trader\":%u,\"side\":\"%s\",\"timestamp\":%llu}",
        symbol, price(f.priceTicks).c_str(), f.quantity,
        (unsigned long long)f.restingOrderId, (unsigned long long)f.incomingOrderId,
        f.restingTraderId, f.incomingTraderId, sideName(f.incomingSide), (unsigned long long)ts);
    return buf;
}

inline std::string ackJson(const InMsg& m, uint64_t ts) {
    char buf[320];
    std::snprintf(buf, sizeof(buf),
        "{\"type\":\"ack\",\"id\":%llu,\"symbol\":\"%s\",\"trader\":%u,\"side\":\"%s\","
        "\"price\":%s,\"quantity\":%u,\"timestamp\":%llu}",
        (unsigned long long)m.id, m.symbol, m.traderId, sideName(m.side),
        price(m.priceTicks).c_str(), m.quantity, (unsigned long long)ts);
    return buf;
}

inline std::string cancelJson(const InMsg& m, const OrderResult& r, uint64_t ts) {
    char buf[320];
    std::snprintf(buf, sizeof(buf),
        "{\"type\":\"cancel\",\"id\":%llu,\"symbol\":\"%s\",\"trader\":%u,\"side\":\"%s\","
        "\"remaining\":%u,\"timestamp\":%llu}",
        (unsigned long long)m.id, m.symbol, r.traderId, sideName(r.side), r.restingQty,
        (unsigned long long)ts);
    return buf;
}

inline std::string modifyJson(const InMsg& m, const OrderResult& r, uint64_t ts) {
    char buf[320];
    std::snprintf(buf, sizeof(buf),
        "{\"type\":\"modify\",\"id\":%llu,\"symbol\":\"%s\",\"trader\":%u,\"side\":\"%s\","
        "\"price\":%s,\"quantity\":%u,\"priority_kept\":%s,\"timestamp\":%llu}",
        (unsigned long long)m.id, m.symbol, r.traderId, sideName(r.side),
        price(m.priceTicks).c_str(), m.quantity, r.priorityKept ? "true" : "false",
        (unsigned long long)ts);
    return buf;
}

inline std::string rejectJson(const InMsg& m, Reject why, uint64_t ts) {
    char buf[256];
    std::snprintf(buf, sizeof(buf),
        "{\"type\":\"reject\",\"id\":%llu,\"symbol\":\"%s\",\"reason\":\"%s\",\"timestamp\":%llu}",
        (unsigned long long)m.id, m.symbol, rejectName(why), (unsigned long long)ts);
    return buf;
}

}  // namespace protocol
