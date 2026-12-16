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
// "price" may be a string or a number; it must be > 0 and on the $0.01 tick
// grid. Exactly one JSON object per message; anything else is rejected.
//
// Outgoing: trades on "trades", everything else on "order_events" (see the
// *Json functions below for the exact shapes). Every event carries "seq",
// a per-engine counter that increases by one per published event.
//
// Parsing uses nlohmann/json's SAX interface (the tokenizer is vetted and
// fuzzed upstream) rather than the hand-rolled scanner this replaced:
// fuzzing showed the old scanner accepted prices that round to 0 ticks,
// symbols starting with a NUL byte, and arbitrary non-JSON (see
// engine/fuzz/). SAX instead of nlohmann's DOM: no per-message tree
// allocation, and about 2x faster (docs/benchmarks.md). The fuzzer checks
// it against a DOM-based reference parser (engine/fuzz/ParseDom.h).
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <optional>
#include <string>
#include <string_view>
#include <nlohmann/json.hpp>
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

// ---------- parsing ----------

// "150.25" -> 15025. Digits, optional '.', at most 2 decimals (extra
// decimals allowed only if they are zeros). nullopt on anything else.
inline std::optional<uint64_t> decimalToTicks(std::string_view s) {
    if (s.empty() || s.size() > 20) return std::nullopt;
    uint64_t whole = 0, frac = 0;
    size_t i = 0, intDigits = 0, fracDigits = 0;
    for (; i < s.size() && s[i] != '.'; ++i, ++intDigits) {
        if (s[i] < '0' || s[i] > '9' || intDigits >= 12) return std::nullopt;
        whole = whole * 10 + uint64_t(s[i] - '0');
    }
    if (i < s.size()) {   // fractional part
        for (++i; i < s.size(); ++i, ++fracDigits) {
            if (s[i] < '0' || s[i] > '9') return std::nullopt;
            if (fracDigits < 2) frac = frac * 10 + uint64_t(s[i] - '0');
            else if (s[i] != '0') return std::nullopt;   // off the tick grid
        }
        if (fracDigits == 0) return std::nullopt;        // "12."
    }
    if (intDigits == 0) return std::nullopt;             // ".5"
    if (fracDigits == 1) frac *= 10;
    return whole * 100 + frac;
}

// One top-level JSON value as seen by the SAX handler. Strings are copied
// into a small inline buffer (every string field we accept is short), so
// parsing never builds a DOM or touches the heap for a normal message.
struct Field {
    enum Kind : uint8_t { Absent, Null, Bool, Unsigned, Negative, Float, Str, LongStr, Container };
    Kind kind = Absent;
    uint64_t u = 0;     // Unsigned
    double d = 0;       // Float
    uint8_t len = 0;    // Str
    char s[24];         // Str (not NUL-terminated; may contain NUL bytes)
    std::string_view str() const { return {s, len}; }
    bool isStr(const char* lit) const { return kind == Str && str() == lit; }
};

// Price field -> ticks. String "150.25" (exact decimal) or a JSON number;
// must be on the $0.01 grid. nullopt on anything else.
inline std::optional<uint64_t> priceTicks(const Field& f) {
    switch (f.kind) {
        case Field::Str: return decimalToTicks(f.str());
        case Field::Unsigned:
            if (f.u > 1000000000000ull) return std::nullopt;
            return f.u * 100;
        case Field::Float: {
            double d = f.d;
            if (!(d > 0) || d > 1e12) return std::nullopt;
            double t = d * 100.0;
            double r = static_cast<double>(static_cast<uint64_t>(t + 0.5));
            if (r - t > 1e-6 || t - r > 1e-6) return std::nullopt;   // off the tick grid
            return static_cast<uint64_t>(r);
        }
        default: return std::nullopt;
    }
}

// Non-negative JSON integer <= max.
inline bool getUnsigned(const Field& f, uint64_t max, uint64_t& out) {
    if (f.kind != Field::Unsigned || f.u > max) return false;
    out = f.u;
    return true;
}

inline bool validSymbol(std::string_view s) {
    if (s.empty() || s.size() >= sizeof(InMsg::symbol)) return false;
    for (char c : s)
        if (!((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
              c == '.' || c == '_' || c == '-')) return false;
    return true;
}

// SAX handler: records the top-level fields we care about and ignores the
// rest. Nested containers are skipped (a field whose value is an object or
// array is marked Container and later rejected). Duplicate keys: the last
// one wins, the same as nlohmann's DOM parser.
class OrderSax : public nlohmann::json_sax<nlohmann::json> {
public:
    Field type, id, symbol, side, price, quantity, trader, ts;
    bool topLevelObject = false;

    bool null() override { return set(Field::Null); }
    bool boolean(bool) override { return set(Field::Bool); }
    bool number_integer(number_integer_t v) override {
        // nlohmann reports non-negative integers via number_unsigned
        return v < 0 ? set(Field::Negative) : setU(uint64_t(v));
    }
    bool number_unsigned(number_unsigned_t v) override { return setU(v); }
    bool number_float(number_float_t v, const string_t&) override {
        if (Field* f = cur()) { f->kind = Field::Float; f->d = v; }
        return true;
    }
    bool string(string_t& v) override {
        if (Field* f = cur()) {
            if (v.size() > sizeof(f->s)) { f->kind = Field::LongStr; return true; }
            f->kind = Field::Str;
            f->len = uint8_t(v.size());
            std::memcpy(f->s, v.data(), v.size());
        }
        return true;
    }
    bool binary(binary_t&) override { return set(Field::Container); }   // not produced by text JSON
    bool start_object(std::size_t) override { return open(); }
    bool start_array(std::size_t) override { return open(); }
    bool end_object() override { --depth_; return true; }
    bool end_array() override { --depth_; return true; }
    bool key(string_t& k) override {
        if (depth_ != 1) return true;   // key inside a nested object
        target_ = k == "type" ? &type : k == "id" ? &id : k == "symbol" ? &symbol : k == "side" ? &side
                : k == "price" ? &price : k == "quantity" ? &quantity : k == "trader" ? &trader
                : k == "ts" ? &ts : nullptr;
        return true;
    }
    bool parse_error(std::size_t, const std::string&, const nlohmann::detail::exception&) override {
        return false;
    }

private:
    int depth_ = 0;
    Field* target_ = nullptr;   // field the next top-level value belongs to

    // The field a scalar at the current position should land in, if any.
    Field* cur() { return depth_ == 1 ? target_ : nullptr; }
    bool set(Field::Kind k) {
        if (Field* f = cur()) f->kind = k;
        return true;
    }
    bool setU(uint64_t v) {
        if (Field* f = cur()) { f->kind = Field::Unsigned; f->u = v; }
        return true;
    }
    bool open() {
        if (depth_ == 0) {   // the document itself must be an object
            topLevelObject = true;
        } else if (Field* f = cur()) {
            f->kind = Field::Container;
        }
        ++depth_;
        return true;
    }
};

// Parse one incoming order message. nullopt if it is not exactly one valid
// JSON object with the required, well-typed fields.
inline std::optional<InMsg> parse(std::string_view text) {
    OrderSax h;
    // strict=true: trailing non-whitespace (e.g. two concatenated objects) is an error
    if (!nlohmann::json::sax_parse(text.begin(), text.end(), &h, nlohmann::json::input_format_t::json,
                                   /*strict=*/true))
        return std::nullopt;
    if (!h.topLevelObject) return std::nullopt;   // "5", "[...]", "\"str\""
    InMsg m;

    if (h.type.kind == Field::Absent) m.type = MsgType::New;
    else if (h.type.isStr("new")) m.type = MsgType::New;
    else if (h.type.isStr("cancel")) m.type = MsgType::Cancel;
    else if (h.type.isStr("modify")) m.type = MsgType::Modify;
    else return std::nullopt;

    if (!getUnsigned(h.id, UINT64_MAX, m.id) || m.id == 0) return std::nullopt;
    if (h.symbol.kind != Field::Str || !validSymbol(h.symbol.str())) return std::nullopt;
    std::memcpy(m.symbol, h.symbol.s, h.symbol.len);

    if (h.trader.kind != Field::Absent) {
        uint64_t t;
        if (!getUnsigned(h.trader, UINT32_MAX, t)) return std::nullopt;
        m.traderId = static_cast<uint32_t>(t);
    }
    if (h.ts.kind != Field::Absent) {
        uint64_t t;
        if (!getUnsigned(h.ts, uint64_t(INT64_MAX), t)) return std::nullopt;
        m.ts = static_cast<int64_t>(t);
    }
    if (m.type != MsgType::Cancel) {
        auto ticks = priceTicks(h.price);
        if (!ticks || *ticks == 0) return std::nullopt;
        m.priceTicks = *ticks;
        uint64_t q;
        if (!getUnsigned(h.quantity, UINT32_MAX, q)) return std::nullopt;
        m.quantity = static_cast<uint32_t>(q);
    }
    if (m.type == MsgType::New) {
        if (h.side.isStr("buy")) m.side = Side::Buy;
        else if (h.side.isStr("sell")) m.side = Side::Sell;
        else return std::nullopt;
    }
    return m;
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

inline std::string tradeJson(const char* symbol, const Fill& f, uint64_t ts, uint64_t seq) {
    char buf[384];
    std::snprintf(buf, sizeof(buf),
        "{\"type\":\"trade\",\"seq\":%llu,\"symbol\":\"%s\",\"price\":%s,\"quantity\":%u,"
        "\"resting_order_id\":%llu,\"incoming_order_id\":%llu,"
        "\"resting_trader\":%u,\"incoming_trader\":%u,\"side\":\"%s\",\"timestamp\":%llu}",
        (unsigned long long)seq, symbol, price(f.priceTicks).c_str(), f.quantity,
        (unsigned long long)f.restingOrderId, (unsigned long long)f.incomingOrderId,
        f.restingTraderId, f.incomingTraderId, sideName(f.incomingSide), (unsigned long long)ts);
    return buf;
}

inline std::string ackJson(const InMsg& m, uint64_t ts, uint64_t seq) {
    char buf[320];
    std::snprintf(buf, sizeof(buf),
        "{\"type\":\"ack\",\"seq\":%llu,\"id\":%llu,\"symbol\":\"%s\",\"trader\":%u,\"side\":\"%s\","
        "\"price\":%s,\"quantity\":%u,\"timestamp\":%llu}",
        (unsigned long long)seq, (unsigned long long)m.id, m.symbol, m.traderId, sideName(m.side),
        price(m.priceTicks).c_str(), m.quantity, (unsigned long long)ts);
    return buf;
}

inline std::string cancelJson(const InMsg& m, const OrderResult& r, uint64_t ts, uint64_t seq) {
    char buf[320];
    std::snprintf(buf, sizeof(buf),
        "{\"type\":\"cancel\",\"seq\":%llu,\"id\":%llu,\"symbol\":\"%s\",\"trader\":%u,\"side\":\"%s\","
        "\"remaining\":%u,\"timestamp\":%llu}",
        (unsigned long long)seq, (unsigned long long)m.id, m.symbol, r.traderId, sideName(r.side), r.restingQty,
        (unsigned long long)ts);
    return buf;
}

inline std::string modifyJson(const InMsg& m, const OrderResult& r, uint64_t ts, uint64_t seq) {
    char buf[320];
    std::snprintf(buf, sizeof(buf),
        "{\"type\":\"modify\",\"seq\":%llu,\"id\":%llu,\"symbol\":\"%s\",\"trader\":%u,\"side\":\"%s\","
        "\"price\":%s,\"quantity\":%u,\"priority_kept\":%s,\"timestamp\":%llu}",
        (unsigned long long)seq, (unsigned long long)m.id, m.symbol, r.traderId, sideName(r.side),
        price(m.priceTicks).c_str(), m.quantity, r.priorityKept ? "true" : "false",
        (unsigned long long)ts);
    return buf;
}

inline std::string rejectJson(const InMsg& m, Reject why, uint64_t ts, uint64_t seq) {
    char buf[256];
    std::snprintf(buf, sizeof(buf),
        "{\"type\":\"reject\",\"seq\":%llu,\"id\":%llu,\"symbol\":\"%s\",\"reason\":\"%s\",\"timestamp\":%llu}",
        (unsigned long long)seq, (unsigned long long)m.id, m.symbol, rejectName(why), (unsigned long long)ts);
    return buf;
}

}  // namespace protocol
