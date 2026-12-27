// The storage engine: a log-structured merge tree.
//
// Writes go to a sorted table in memory, which is written out as a file when full. Files are merged
// in the background into at most `levels` sorted runs, each larger than the one before:
//   few levels  -> few places to look, but data is rewritten often (good for scans)
//   many levels -> little rewriting, but more places to look      (good for writes)
// Memory is divided between that in-memory table and a cache of file blocks. tuner.hpp picks both.
//
// There is no write-ahead log here: the Raft log already is one, so each write is synced once.
#pragma once
#include <cmath>
#include <functional>
#include <list>
#include <unordered_map>
#include "table.hpp"

namespace quasar {

struct StoreOptions {
    size_t memory = 32 << 20;   // in-memory table plus block cache
    double write_share = 0.25;  // part of it used by the in-memory table
    int levels = 3;
};

struct StoreStats {
    uint64_t gets = 0, scans = 0, writes = 0, written_bytes = 0;  // asked for by users
    uint64_t block_reads = 0, cache_hits = 0;                     // for gets and scans
    uint64_t scan_seeks = 0;                                      // block lookups needed to start scans
    uint64_t table_bytes = 0, merge_read_bytes = 0;               // file writing and merging
    uint64_t flushes = 0, merges = 0;
};

// Least recently used blocks. It also remembers which blocks a cache of the full memory budget
// would hold, in eight zones, so the tuner can tell how many hits any other size would give.
class BlockCache {
public:
    static constexpr int ZONES = 8;
    uint64_t zone_hits[ZONES] = {}, lookups = 0;

    explicit BlockCache(size_t whole) : zone_blocks_(std::max<size_t>(1, whole / (BLOCK + 128) / ZONES)) {}

    void resize(size_t bytes) { limit_ = bytes; trim(); }
    void clear() { data_.clear(), index_.clear(), used_ = 0; }

    std::shared_ptr<const std::string> find(uint64_t id) {
        lookups++;
        remember(id);
        auto it = index_.find(id);
        if (it == index_.end()) return nullptr;
        data_.splice(data_.begin(), data_, it->second);
        return it->second->second;
    }
    void add(uint64_t id, std::shared_ptr<const std::string> block) {
        used_ += block->size() + 128;
        data_.push_front({id, std::move(block)});
        index_[id] = data_.begin();
        trim();
    }

private:
    size_t limit_ = 0, used_ = 0, zone_blocks_;
    std::list<std::pair<uint64_t, std::shared_ptr<const std::string>>> data_;
    std::unordered_map<uint64_t, decltype(data_)::iterator> index_;
    struct Ghost { uint64_t id; int zone; };
    std::list<Ghost> ghosts_[ZONES];
    std::unordered_map<uint64_t, std::list<Ghost>::iterator> ghost_index_;

    void trim() {
        while (used_ > limit_ && !data_.empty()) {
            used_ -= data_.back().second->size() + 128;
            index_.erase(data_.back().first);
            data_.pop_back();
        }
    }
    void remember(uint64_t id) {
        auto it = ghost_index_.find(id);
        if (it != ghost_index_.end()) {
            int z = it->second->zone;
            zone_hits[z]++;
            ghosts_[0].splice(ghosts_[0].begin(), ghosts_[z], it->second);
            ghosts_[0].front().zone = 0;
        } else {
            ghosts_[0].push_front({id, 0});
            ghost_index_[id] = ghosts_[0].begin();
        }
        for (int z = 0; z < ZONES && ghosts_[z].size() > zone_blocks_; z++) {  // the oldest moves to the next zone
            if (z == ZONES - 1) {
                ghost_index_.erase(ghosts_[z].back().id);
                ghosts_[z].pop_back();
            } else {
                ghosts_[z + 1].splice(ghosts_[z + 1].begin(), ghosts_[z], std::prev(ghosts_[z].end()));
                ghosts_[z + 1].front().zone = z + 1;
            }
        }
    }
};

class Store {
public:
    StoreStats stats;
    BlockCache cache;

    Store(Disk& disk, StoreOptions o) : cache(o.memory), disk_(disk), options_(o) {
        load();
        configure(o.write_share, o.levels);
    }

    // Everything up to this log entry is in files. Later entries must be applied again after a crash.
    uint64_t saved_index() const { return saved_index_; }
    uint64_t saved_term() const { return saved_term_; }
    const StoreOptions& options() const { return options_; }
    size_t memory_limit() const { return (size_t)(options_.memory * options_.write_share); }
    uint64_t file_bytes() const {
        uint64_t n = 0;
        for (auto& t : runs()) n += t->bytes;
        return n;
    }
    size_t run_count() const { return runs().size(); }

    void configure(double write_share, int levels) {
        options_.write_share = write_share;
        options_.levels = std::max(1, levels);
        cache.resize(options_.memory - memory_limit());
    }

    void put(std::string key, std::optional<std::string> value) {
        size_t bytes = key.size() + (value ? value->size() : 0);
        stats.writes++;
        stats.written_bytes += bytes;
        auto [it, added] = memory_.try_emplace(std::move(key));
        if (added) memory_bytes_ += it->first.size() + 96;
        else memory_bytes_ -= it->second ? it->second->size() : 0;
        memory_bytes_ += value ? value->size() : 0;
        it->second = std::move(value);
    }

    std::optional<std::string> get(const std::string& key) {
        stats.gets++;
        auto it = memory_.find(key);
        if (it != memory_.end()) return it->second;
        uint64_t h = hash64(key);
        for (auto& t : runs()) {
            int b = t->find(key);
            if (b < 0 || !t->bloom.may_contain(h)) continue;
            auto block = cached(*t, b);
            for (Reader r(*block); !r.done();) {
                std::string_view k = r.text();
                uint64_t n = r.varint();
                std::string_view v = n ? r.take(n - 1) : std::string_view();
                if (k == key) return n ? std::optional<std::string>(v) : std::nullopt;
                if (k > key) break;
            }
        }
        return std::nullopt;
    }

    // Up to `limit` keys starting at `from`, in order.
    std::vector<Item> scan(const std::string& from, size_t limit) {
        stats.scans++;
        std::vector<Item> found;
        merge(runs(), from, true, [&](std::string_view key, const std::optional<std::string>& value) {
            if (value) found.push_back({std::string(key), value});
            return found.size() < limit;
        });
        return found;
    }

    bool wants_flush() const { return memory_bytes_ >= memory_limit(); }

    // Write the in-memory table to a file. `index` is the last log entry it includes.
    void flush(uint64_t index, uint64_t term) {
        if (!memory_.empty()) {
            TableBuilder b(disk_, next_number_++);
            for (auto& [key, value] : memory_) b.add(key, value);
            fresh_.insert(fresh_.begin(), b.finish());
            stats.table_bytes += fresh_.front()->bytes;
        }
        stats.flushes++;
        saved_index_ = index;
        saved_term_ = term;
        save();
        memory_.clear();
        memory_bytes_ = 0;
    }

    bool wants_merge() const { return job_ || !fresh_.empty() || excess_levels(); }
    bool overloaded() const { return fresh_.size() >= 6; }

    // Do a slice of merging, so that one thread can also keep the cluster running.
    void merge_some(size_t bytes) {
        if (!job_) start_merge();
        if (!job_) return;
        uint64_t stop = job_->read + bytes;
        while (job_->read < stop)
            if (!job_->step(*this)) return finish_merge();
    }
    void merge_all() {
        while (wants_merge()) merge_some(1 << 20);
    }

    // Everything, as one string, for a follower that is too far behind.
    std::string dump() {
        Writer w;
        merge(runs(), "", true, [&](std::string_view key, const std::optional<std::string>& value) {
            if (value) w.text(key), w.text(*value);
            return true;
        }, false);
        return std::move(w.out);
    }
    void replace_all(std::string_view dump, uint64_t index, uint64_t term) {
        if (job_) job_->out.discard();
        job_.reset();
        std::vector<std::shared_ptr<Table>> old = runs();
        TableBuilder b(disk_, next_number_++);
        for (Reader r(dump); !r.done();) {
            std::string key(r.text());
            b.add(key, std::string(r.text()));
        }
        fresh_.clear();
        levels_.clear();
        if (!b.empty()) fresh_.push_back(b.finish());
        memory_.clear();
        memory_bytes_ = 0;
        saved_index_ = index;
        saved_term_ = term;
        save();
        for (auto& t : old) disk_.remove(t->name);
    }

private:
    using TablePtr = std::shared_ptr<Table>;
    Disk& disk_;
    StoreOptions options_;
    std::map<std::string, std::optional<std::string>, std::less<>> memory_;
    size_t memory_bytes_ = 0;
    std::vector<TablePtr> fresh_;   // flushed but not merged yet, newest first
    std::vector<TablePtr> levels_;  // one sorted run per level, newest and smallest first; may be null
    uint64_t next_number_ = 1, saved_index_ = 0, saved_term_ = 0;

    std::vector<TablePtr> runs() const {
        std::vector<TablePtr> all = fresh_;
        for (auto& t : levels_) if (t) all.push_back(t);
        return all;
    }

    std::shared_ptr<const std::string> cached(const Table& t, int block) {
        uint64_t id = t.number << 24 | (uint64_t)block;
        if (auto hit = cache.find(id)) {
            stats.cache_hits++;
            return hit;
        }
        stats.block_reads++;
        auto data = std::make_shared<const std::string>(t.load(disk_, block));
        cache.add(id, data);
        return data;
    }

    // Reads one table in order.
    struct Cursor {
        TablePtr table;
        int block = -1;
        std::shared_ptr<const std::string> data;
        size_t at = 0;
        bool valid = false;
        std::string_view key;
        std::optional<std::string> value;

        template <class Load> void next(Load load) {
            while (!data || at == data->size()) {
                if (++block >= (int)table->blocks.size()) { valid = false; return; }
                data = load(*table, block);
                at = 0;
            }
            Reader r(std::string_view(*data).substr(at));
            key = r.text();
            uint64_t n = r.varint();
            value = n ? std::optional<std::string>(r.take(n - 1)) : std::nullopt;
            at += r.at();
            valid = true;
        }
    };

    // Visit the newest version of every key from `from` on, until `visit` returns false.
    template <class Visit>
    void merge(const std::vector<TablePtr>& tables, const std::string& from, bool with_memory, Visit visit, bool use_cache = true) {
        auto load = [&](const Table& t, int b) {
            return use_cache ? cached(t, b) : std::make_shared<const std::string>(t.load(disk_, b));
        };
        std::vector<Cursor> cursors;
        for (auto& t : tables) {
            Cursor c;
            c.table = t;
            c.block = std::max(t->find(from), 0) - 1;
            stats.scan_seeks += use_cache;
            do c.next(load); while (c.valid && c.key < from);
            cursors.push_back(std::move(c));
        }
        auto it = with_memory ? memory_.lower_bound(from) : memory_.end();
        while (true) {
            Cursor* least = nullptr;  // the first of equals is the newest
            for (auto& c : cursors) if (c.valid && (!least || c.key < least->key)) least = &c;
            bool memory = it != memory_.end() && (!least || it->first <= least->key);
            if (!memory && !least) return;
            std::string key(memory ? std::string_view(it->first) : least->key);
            if (!visit(key, memory ? it->second : least->value)) return;
            if (memory) ++it;
            for (auto& c : cursors) while (c.valid && c.key == key) c.next(load);
        }
    }

    // ---- merging ----
    struct Job {
        std::vector<Cursor> cursors;
        std::vector<TablePtr> inputs;
        TableBuilder out;
        size_t target;
        bool drop_deleted;
        uint64_t read = 0;

        bool step(Store& s) {
            auto load = [&](const Table& t, int b) {
                read += t.blocks[b].length;
                return std::make_shared<const std::string>(t.load(s.disk_, b));
            };
            Cursor* least = nullptr;
            for (auto& c : cursors) if (c.valid && (!least || c.key < least->key)) least = &c;
            if (!least) return false;
            std::string key(least->key);
            if (least->value || !drop_deleted) out.add(key, least->value);
            for (auto& c : cursors) while (c.valid && c.key == key) c.next(load);
            return true;
        }
    };
    std::unique_ptr<Job> job_;

    bool excess_levels() const {
        for (size_t i = options_.levels; i < levels_.size(); i++) if (levels_[i]) return true;
        return false;
    }

    // The largest size of a level. Sizes grow by an equal ratio up to the size of all the data.
    double capacity(size_t level) const {
        double base = std::max<double>(memory_limit(), 1), all = std::max<double>(file_bytes(), base);
        double ratio = std::max(2.0, std::pow(all / base, 1.0 / options_.levels));
        return base * std::pow(ratio, level + 1.0);
    }

    void start_merge() {
        // New files join the first level. If that overflows it, include the next level too, and so on.
        size_t count = std::max<size_t>(levels_.size(), options_.levels);
        levels_.resize(count);
        std::vector<TablePtr> inputs = fresh_;
        double size = 0;
        for (auto& t : inputs) size += t->bytes;
        size_t last = options_.levels - 1, target = 0;
        bool shrink = excess_levels();
        for (;; target++) {
            if (levels_[target]) inputs.push_back(levels_[target]), size += levels_[target]->bytes;
            if (shrink ? target == count - 1 : target >= last || size <= capacity(target)) break;
        }
        if (inputs.empty()) return;
        bool oldest = true;
        for (size_t i = target + 1; i < count; i++) oldest &= !levels_[i];
        job_.reset(new Job{{}, inputs, TableBuilder(disk_, next_number_++), std::min(target, last), oldest});
        for (auto& t : inputs) {
            Cursor c;
            c.table = t;
            c.next([&](const Table& table, int b) {
                job_->read += table.blocks[b].length;
                return std::make_shared<const std::string>(table.load(disk_, b));
            });
            job_->cursors.push_back(std::move(c));
        }
    }

    void finish_merge() {
        auto job = std::move(job_);
        auto used = [&](const TablePtr& t) { return t && std::count(job->inputs.begin(), job->inputs.end(), t); };
        fresh_.erase(std::remove_if(fresh_.begin(), fresh_.end(), used), fresh_.end());
        for (auto& t : levels_) if (used(t)) t = nullptr;
        stats.merges++;
        stats.merge_read_bytes += job->read;
        if (job->out.empty()) {
            job->out.discard();
        } else {
            levels_[job->target] = job->out.finish();
            stats.table_bytes += levels_[job->target]->bytes;
        }
        while (!levels_.empty() && !levels_.back()) levels_.pop_back();
        save();
        for (auto& t : job->inputs) disk_.remove(t->name);
    }

    // ---- the list of live files; replaced atomically ----
    void save() {
        Writer w;
        w.u64(saved_index_);
        w.u64(saved_term_);
        w.u64(next_number_);
        w.varint(fresh_.size());
        for (auto& t : fresh_) w.varint(t->number);
        w.varint(levels_.size());
        for (auto& t : levels_) w.varint(t ? t->number : 0);
        w.u32(crc32(w.out));
        if (disk_.size("manifest.new")) disk_.remove("manifest.new");
        disk_.append("manifest.new", w.out);
        disk_.sync("manifest.new");
        disk_.rename("manifest.new", "manifest");
    }
    void load() {
        std::vector<std::string> live{"manifest"};
        if (uint64_t n = disk_.size("manifest")) {
            std::string data = disk_.read("manifest", 0, n);
            if (n < 4 || crc32(data.substr(0, n - 4)) != Reader(std::string_view(data).substr(n - 4)).u32())
                throw Corrupt("the manifest is damaged");
            Reader r(data);
            saved_index_ = r.u64();
            saved_term_ = r.u64();
            next_number_ = r.u64();
            for (uint64_t k = r.varint(); k > 0; k--) fresh_.push_back(Table::open(disk_, r.varint()));
            for (uint64_t k = r.varint(); k > 0; k--) {
                uint64_t number = r.varint();
                levels_.push_back(number ? Table::open(disk_, number) : nullptr);
            }
        }
        for (auto& t : runs()) live.push_back(t->name);
        for (auto& name : disk_.list())  // leftovers of work a crash interrupted
            if ((name.rfind("table-", 0) == 0 || name == "manifest.new") && !std::count(live.begin(), live.end(), name))
                disk_.remove(name);
    }
};

}  // namespace quasar
