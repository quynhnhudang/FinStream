#pragma once
// Reference (oracle) parser for the fuzzer: the straightforward DOM-based
// implementation that protocol::parse used before it switched to a SAX
// handler. Building a full nlohmann::json DOM allocates for every message,
// so it is kept OFF the hot path; fuzz_protocol checks that the SAX parser
// accepts exactly the same inputs and produces identical InMsg values.
#include "../Protocol.h"

namespace protocol_ref {
using protocol::decimalToTicks;
using protocol::validSymbol;

inline std::optional<uint64_t> priceTicks(const nlohmann::json& v) {
    if (v.is_string()) return decimalToTicks(v.get_ref<const std::string&>());
    if (v.is_number_integer()) {
        if (v.is_number_unsigned() || v.get<int64_t>() >= 0) {
            uint64_t d = v.get<uint64_t>();
            if (d > 1000000000000ull) return std::nullopt;
            return d * 100;
        }
        return std::nullopt;
    }
    if (v.is_number_float()) {
        double d = v.get<double>();
        if (!(d > 0) || d > 1e12) return std::nullopt;
        double t = d * 100.0;
        double r = static_cast<double>(static_cast<uint64_t>(t + 0.5));
        if (r - t > 1e-6 || t - r > 1e-6) return std::nullopt;   // off the tick grid
        return static_cast<uint64_t>(r);
    }
    return std::nullopt;
}

inline bool getUnsigned(const nlohmann::json& obj, const char* key, uint64_t max, uint64_t& out) {
    auto it = obj.find(key);
    if (it == obj.end() || !it->is_number_integer()) return false;
    if (!it->is_number_unsigned() && it->get<int64_t>() < 0) return false;
    uint64_t v = it->get<uint64_t>();
    if (v > max) return false;
    out = v;
    return true;
}

inline std::optional<InMsg> parse(std::string_view text) {
    nlohmann::json j = nlohmann::json::parse(text.begin(), text.end(), nullptr,
                                             /*allow_exceptions=*/false);
    if (!j.is_object()) return std::nullopt;   // also covers parse errors (discarded)
    InMsg m;

    auto type = j.find("type");
    if (type == j.end()) m.type = MsgType::New;
    else if (!type->is_string()) return std::nullopt;
    else if (*type == "new") m.type = MsgType::New;
    else if (*type == "cancel") m.type = MsgType::Cancel;
    else if (*type == "modify") m.type = MsgType::Modify;
    else return std::nullopt;

    if (!getUnsigned(j, "id", UINT64_MAX, m.id) || m.id == 0) return std::nullopt;
    auto sym = j.find("symbol");
    if (sym == j.end() || !sym->is_string() || !validSymbol(sym->get_ref<const std::string&>()))
        return std::nullopt;
    const std::string& symStr = sym->get_ref<const std::string&>();
    std::memcpy(m.symbol, symStr.data(), symStr.size());

    if (j.contains("trader")) {
        uint64_t t;
        if (!getUnsigned(j, "trader", UINT32_MAX, t)) return std::nullopt;
        m.traderId = static_cast<uint32_t>(t);
    }
    if (j.contains("ts")) {
        uint64_t ts;
        if (!getUnsigned(j, "ts", uint64_t(INT64_MAX), ts)) return std::nullopt;
        m.ts = static_cast<int64_t>(ts);
    }
    if (m.type != MsgType::Cancel) {
        auto price = j.find("price");
        if (price == j.end()) return std::nullopt;
        auto ticks = priceTicks(*price);
        if (!ticks || *ticks == 0) return std::nullopt;
        m.priceTicks = *ticks;
        uint64_t q;
        if (!getUnsigned(j, "quantity", UINT32_MAX, q)) return std::nullopt;
        m.quantity = static_cast<uint32_t>(q);
    }
    if (m.type == MsgType::New) {
        auto side = j.find("side");
        if (side == j.end() || !side->is_string()) return std::nullopt;
        if (*side == "buy") m.side = Side::Buy;
        else if (*side == "sell") m.side = Side::Sell;
        else return std::nullopt;
    }
    return m;
}
}  // namespace protocol_ref
