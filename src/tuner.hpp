// Chooses the storage settings for the workload it sees.
//
// It does not experiment on the live system. It measures the workload, predicts the disk time per
// operation of every setting with a cost model, and switches when another is clearly better.
#pragma once
#include "store.hpp"

namespace quasar {

// Typical times for an SSD, in microseconds. Merging and flushing are sequential, so much cheaper
// per block than the scattered reads of gets.
constexpr double RANDOM_READ = 80, SEQUENTIAL_BLOCK = 4;

// Disk time of the work a store has done, from its counters.
inline double disk_time(const StoreStats& s) {
    double seeks = std::min<double>(s.block_reads, s.gets + s.scan_seeks);  // later blocks of a scan are sequential
    return seeks * RANDOM_READ + (s.block_reads - seeks) * SEQUENTIAL_BLOCK +
           (s.table_bytes + s.merge_read_bytes) / (double)BLOCK * SEQUENTIAL_BLOCK;
}

class Tuner {
public:
    static constexpr uint64_t WINDOW = 20000;  // operations between decisions
    static constexpr int SHARES = 8, LEVELS = 8;
    uint64_t changes = 0;

    explicit Tuner(Store& s) : store_(s), before_(count()) {}

    // Cheap; call it often.
    void consider() {
        const StoreStats& now = store_.stats;
        const StoreStats& old = before_.stats;
        double writes = now.writes - old.writes, gets = now.gets - old.gets, scans = now.scans - old.scans;
        if (writes + gets + scans < WINDOW) return;
        double bytes = now.written_bytes - old.written_bytes, seeks = now.scan_seeks - old.scan_seeks;
        double lookups = store_.cache.lookups - before_.lookups;
        double hits[BlockCache::ZONES];
        for (int z = 0; z < BlockCache::ZONES; z++) hits[z] = store_.cache.zone_hits[z] - before_.zone_hits[z];
        before_ = count();

        StoreOptions o = store_.options();
        double data = std::max<double>(store_.file_bytes(), 1);
        double overhead = bytes ? 1 + 96 * writes / bytes : 1;  // memory used per byte of data
        auto cost = [&](double share, int levels) {
            // Reads: how many blocks would be looked up, and how many of those the cache would not have.
            // A get finds its key in one file thanks to the Bloom filters; a scan must look in every run.
            double needed = std::max(lookups - seeks, 0.0) + scans * runs(levels), found = 0;
            double room = (1 - share) * BlockCache::ZONES;
            for (int z = 0; z < BlockCache::ZONES; z++) found += hits[z] * std::clamp(room - z, 0.0, 1.0);
            double reading = needed * (lookups ? 1 - found / lookups : 0) * RANDOM_READ;
            // Writes: once when flushed, then rewritten in each level about half as often as its size ratio.
            double table = share * o.memory / overhead;
            double ratio = std::max(2.0, std::pow(std::max(data / table, 1.0), 1.0 / levels));
            double rewrites = levels * (ratio + 1) / 2;
            return reading + bytes / BLOCK * SEQUENTIAL_BLOCK * (1 + 2 * rewrites);
        };
        double current = cost(o.write_share, o.levels), best = current;
        StoreOptions choice = o;
        for (int s = 1; s < SHARES; s++)
            for (int l = 1; l <= LEVELS; l++) {
                double c = cost(s / (double)SHARES, l);
                if (c < best) best = c, choice.write_share = s / (double)SHARES, choice.levels = l;
            }
        if (best < current * 0.9) {  // small gains are not worth reorganising the files
            store_.configure(choice.write_share, choice.levels);
            changes++;
        }
    }

private:
    struct Count {
        StoreStats stats;
        uint64_t lookups, zone_hits[BlockCache::ZONES];
    };
    Store& store_;
    Count before_;

    Count count() const {
        Count c{store_.stats, store_.cache.lookups, {}};
        std::copy(std::begin(store_.cache.zone_hits), std::end(store_.cache.zone_hits), c.zone_hits);
        return c;
    }
    // Levels are often partly empty, so there are fewer runs than levels.
    static double runs(int levels) { return 0.5 + 0.75 * levels; }
};

}  // namespace quasar
