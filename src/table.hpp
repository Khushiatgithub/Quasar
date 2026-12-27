// A sorted, immutable file: blocks of entries, then an index and a Bloom filter held in memory.
#pragma once
#include <algorithm>
#include <memory>
#include <optional>
#include "disk.hpp"

namespace quasar {

constexpr size_t BLOCK = 4096;

struct Item {
    std::string key;
    std::optional<std::string> value;  // empty: the key was deleted
};

class Bloom {
public:
    static constexpr int BITS = 10, PROBES = 7;  // about 1% false positives
    std::string bits;
    explicit Bloom(size_t keys = 0) : bits(keys * BITS / 8 + 8, 0) {}
    void add(uint64_t h) { probe(h, [&](size_t i) { bits[i / 8] |= 1 << (i % 8); return true; }); }
    bool may_contain(uint64_t h) const { return probe(h, [&](size_t i) { return bits[i / 8] >> (i % 8) & 1; }); }

private:
    template <class F> bool probe(uint64_t h, F f) const {
        uint64_t step = (h >> 33) | 1;
        for (int i = 0; i < PROBES; i++, h += step)
            if (!f(h % (bits.size() * 8))) return false;
        return true;
    }
};

struct Table {
    struct Block { std::string first; uint64_t offset; uint32_t length; };
    uint64_t number;
    std::string name;
    uint64_t bytes = 0;
    std::vector<Block> blocks;
    Bloom bloom;

    static std::string file_name(uint64_t number) { return "table-" + std::to_string(number); }

    static std::shared_ptr<Table> open(Disk& disk, uint64_t number) {
        auto t = std::make_shared<Table>();
        t->number = number;
        t->name = file_name(number);
        t->bytes = disk.size(t->name);
        if (t->bytes < 16) throw Corrupt(t->name + " is missing or too short");
        std::string foot = disk.read(t->name, t->bytes - 16, 16);
        Reader f(foot);
        uint64_t offset = f.u64();
        uint32_t crc = f.u32();
        if (f.u32() != MAGIC || offset > t->bytes - 16) throw Corrupt(t->name + " has a bad footer");
        std::string meta = disk.read(t->name, offset, t->bytes - 16 - offset);
        if (crc32(meta) != crc) throw Corrupt(t->name + " has a damaged index");
        Reader r(meta);
        for (uint64_t n = r.varint(); n > 0; n--) {
            Block b;
            b.first = r.text();
            b.offset = r.varint();
            b.length = (uint32_t)r.varint();
            t->blocks.push_back(std::move(b));
        }
        t->bloom.bits = r.text();
        return t;
    }

    // Which block could hold `key`; -1 if it sorts before everything.
    int find(std::string_view key) const {
        auto it = std::upper_bound(blocks.begin(), blocks.end(), key, [](std::string_view k, const Block& b) { return k < b.first; });
        return (int)(it - blocks.begin()) - 1;
    }

    std::string load(Disk& disk, int block) const {
        const Block& b = blocks[block];
        std::string data = disk.read(name, b.offset, b.length);
        uint32_t crc = Reader(std::string_view(data).substr(data.size() - 4)).u32();
        data.resize(data.size() - 4);
        if (crc32(data) != crc) throw Corrupt(name + " has a damaged block");
        return data;
    }

    static constexpr uint32_t MAGIC = 0x51534152;
};

class TableBuilder {
public:
    TableBuilder(Disk& disk, uint64_t number) : disk_(disk), number_(number), name_(Table::file_name(number)) {}

    void add(std::string_view key, const std::optional<std::string>& value) {
        if (block_.out.empty()) first_ = key;
        hashes_.push_back(hash64(key));
        block_.text(key);
        block_.varint(value ? value->size() + 1 : 0);
        if (value) block_.out += *value;
        if (block_.out.size() >= BLOCK) end_block();
    }
    uint64_t bytes() const { return offset_; }
    bool empty() const { return hashes_.empty(); }
    void discard() { if (offset_) disk_.remove(name_); }

    std::shared_ptr<Table> finish() {
        if (!block_.out.empty()) end_block();
        Bloom bloom(hashes_.size());
        for (uint64_t h : hashes_) bloom.add(h);
        Writer meta;
        meta.varint(blocks_.size());
        for (auto& b : blocks_) meta.text(b.first), meta.varint(b.offset), meta.varint(b.length);
        meta.text(bloom.bits);
        Writer foot;
        foot.u64(offset_);
        foot.u32(crc32(meta.out));
        foot.u32(Table::MAGIC);
        disk_.append(name_, meta.out + foot.out);
        disk_.sync(name_);
        auto t = std::make_shared<Table>();
        t->number = number_;
        t->name = name_;
        t->bytes = offset_ + meta.out.size() + foot.out.size();
        t->blocks = std::move(blocks_);
        t->bloom = std::move(bloom);
        return t;
    }

private:
    Disk& disk_;
    uint64_t number_, offset_ = 0;
    std::string name_, first_;
    Writer block_;
    std::vector<uint64_t> hashes_;
    std::vector<Table::Block> blocks_;

    void end_block() {
        uint32_t crc = crc32(block_.out);
        block_.u32(crc);
        disk_.append(name_, block_.out);
        blocks_.push_back({first_, offset_, (uint32_t)block_.out.size()});
        offset_ += block_.out.size();
        block_.out.clear();
    }
};

}  // namespace quasar
