// Encoding helpers and checksums.
#pragma once
#include <array>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

namespace quasar {

struct Corrupt : std::runtime_error {
    using std::runtime_error::runtime_error;
};

class Writer {
public:
    std::string out;
    void u8(uint8_t v) { out.push_back((char)v); }
    void u32(uint32_t v) { for (int i = 0; i < 4; i++) u8(v >> (8 * i)); }
    void u64(uint64_t v) { for (int i = 0; i < 8; i++) u8(v >> (8 * i)); }
    void varint(uint64_t v) {
        for (; v >= 128; v >>= 7) u8(v | 128);
        u8(v);
    }
    void text(std::string_view s) {
        varint(s.size());
        out.append(s);
    }
};

// Every read is checked against the end of the data.
class Reader {
public:
    explicit Reader(std::string_view data) : data_(data) {}
    bool done() const { return at_ == data_.size(); }
    size_t at() const { return at_; }
    uint8_t u8() { return (uint8_t)take(1)[0]; }
    uint32_t u32() { uint32_t v = 0; for (int i = 0; i < 4; i++) v |= (uint32_t)u8() << (8 * i); return v; }
    uint64_t u64() { uint64_t v = 0; for (int i = 0; i < 8; i++) v |= (uint64_t)u8() << (8 * i); return v; }
    uint64_t varint() {
        uint64_t v = 0;
        for (int shift = 0; shift < 64; shift += 7) {
            uint8_t b = u8();
            v |= (uint64_t)(b & 127) << shift;
            if (b < 128) return v;
        }
        throw Corrupt("bad number");
    }
    std::string_view text() { return take(varint()); }
    std::string_view take(size_t n) {
        if (n > data_.size() - at_) throw Corrupt("data ends early");
        at_ += n;
        return data_.substr(at_ - n, n);
    }

private:
    std::string_view data_;
    size_t at_ = 0;
};

inline uint32_t crc32(std::string_view data) {
    // Eight bytes at a time: table[k][b] is the effect of byte b followed by k zero bytes.
    static const auto table = [] {
        std::array<std::array<uint32_t, 256>, 8> t{};
        for (uint32_t i = 0; i < 256; i++) {
            uint32_t c = i;
            for (int k = 0; k < 8; k++) c = c & 1 ? 0xEDB88320u ^ (c >> 1) : c >> 1;
            t[0][i] = c;
        }
        for (int k = 1; k < 8; k++)
            for (int i = 0; i < 256; i++) t[k][i] = t[k - 1][i] >> 8 ^ t[0][t[k - 1][i] & 255];
        return t;
    }();
    auto p = reinterpret_cast<const unsigned char*>(data.data());
    size_t n = data.size();
    uint32_t c = ~0u;
    for (; n >= 8; n -= 8, p += 8) {
        c ^= p[0] | p[1] << 8 | p[2] << 16 | (uint32_t)p[3] << 24;
        c = table[7][c & 255] ^ table[6][c >> 8 & 255] ^ table[5][c >> 16 & 255] ^ table[4][c >> 24] ^
            table[3][p[4]] ^ table[2][p[5]] ^ table[1][p[6]] ^ table[0][p[7]];
    }
    for (; n > 0; n--, p++) c = table[0][(c ^ *p) & 255] ^ c >> 8;
    return ~c;
}

inline uint64_t hash64(std::string_view data) {
    uint64_t h = 1469598103934665603ull;
    for (unsigned char b : data) h = (h ^ b) * 1099511628211ull;
    h = (h ^ (h >> 32)) * 0x9E3779B97F4A7C15ull;
    return h ^ (h >> 29);
}

}  // namespace quasar
