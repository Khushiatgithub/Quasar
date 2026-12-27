// tuning [workload number]
//
// Self-tuning against every fixed setting, by the disk time of the blocks each one reads and writes.
// The time is modelled (see tuner.hpp), so the result does not depend on the machine.
#include <atomic>
#include <cstdio>
#include <thread>
#include "sim.hpp"
#include "tuner.hpp"
using namespace quasar;

constexpr int KEYS = 40000, VALUE = 100, OPERATIONS = 100000;
struct Phase { double gets, scans, skew; };  // shares of operations; the rest are writes
struct Workload { const char* name; std::vector<Phase> phases; };
static const std::vector<Workload> WORKLOADS = {
    {"mostly writes", {{0.05, 0, 0}}},
    {"mixed", {{0.5, 0, 0.8}}},
    {"mostly reads, popular keys", {{0.95, 0, 0.9}}},
    {"scans and writes", {{0, 0.3, 0}}},
    {"changing", {{0.05, 0, 0}, {0.95, 0, 0.9}, {0, 0.3, 0}}},
};

// Milliseconds of disk time per 1,000 operations. levels = 0 means self-tuning.
static double run(const Workload& w, double share, int levels, std::string* chosen) {
    std::mt19937_64 random(1);
    auto chance = [&] { return (random() >> 11) * 0x1.0p-53; };
    SimDisk disk;
    StoreOptions defaults;
    Store store(disk, {400 << 10, levels ? share : defaults.write_share, levels ? levels : defaults.levels});
    uint64_t index = 0;
    char key[16];
    auto put = [&](uint64_t k) {
        snprintf(key, sizeof key, "key%08llu", (unsigned long long)k);
        store.put(key, std::string(VALUE, (char)('a' + random() % 26)));
        if (store.wants_flush()) store.flush(++index, 1), store.merge_all();
    };
    for (int i = 0; i < KEYS; i++) put(i * 7919ull % KEYS);
    Tuner tuner(store);  // judged on the workload, not on the loading
    double start = disk_time(store.stats);
    for (const Phase& p : w.phases)
        for (int i = 0; i < OPERATIONS; i++) {
            // With skew s, popularity falls as rank^-s; spread the popular keys over the whole range.
            uint64_t k = (uint64_t)(KEYS * std::pow(chance(), 1 / (1 - p.skew))) * 7919 % KEYS;
            double what = chance();
            snprintf(key, sizeof key, "key%08llu", (unsigned long long)k);
            if (what < p.gets) store.get(key);
            else if (what < p.gets + p.scans) store.scan(key, 20);
            else put(k);
            if (!levels) {
                uint64_t before = tuner.changes;
                tuner.consider();
                if (tuner.changes != before) {
                    store.merge_all();
                    char text[40];
                    snprintf(text, sizeof text, " %.3g/%d", store.options().write_share, store.options().levels);
                    *chosen += text;
                }
            }
        }
    return (disk_time(store.stats) - start) / (OPERATIONS * w.phases.size());
}

int main(int argc, char** argv) {
    size_t only = argc > 1 ? std::stoul(argv[1]) - 1 : WORKLOADS.size();
    struct Job { size_t workload; double share; int levels; double cost = 0; std::string chosen; };
    std::vector<Job> jobs;
    for (size_t w = 0; w < WORKLOADS.size(); w++) {
        if (only < WORKLOADS.size() && w != only) continue;
        jobs.push_back({w, 0, 0, 0, {}});
        for (int s = 1; s < 8; s++) for (int l = 1; l <= 8; l++) jobs.push_back({w, s / 8.0, l, 0, {}});
    }
    std::atomic<size_t> next{0};
    std::vector<std::thread> threads;
    for (unsigned t = 0; t < std::max(1u, std::thread::hardware_concurrency() / 2); t++)
        threads.emplace_back([&] {
            for (size_t j; (j = next++) < jobs.size();)
                jobs[j].cost = run(WORKLOADS[jobs[j].workload], jobs[j].share, jobs[j].levels, &jobs[j].chosen);
        });
    for (auto& t : threads) t.join();
    StoreOptions d;
    bool worse = false;  // than not tuning at all
    printf("%-28s %8s %8s %8s %8s  %s\n", "ms of disk / 1,000 ops", "tuned", "default", "best", "worst", "best fixed; tuner's choices (write share/levels)");
    for (size_t w = 0; w < WORKLOADS.size(); w++) {
        const Job *tuned = nullptr, *normal = nullptr, *best = nullptr, *worst = nullptr;
        for (const Job& j : jobs) {
            if (j.workload != w) continue;
            if (!j.levels) { tuned = &j; continue; }
            if (j.share == d.write_share && j.levels == d.levels) normal = &j;
            if (!best || j.cost < best->cost) best = &j;
            if (!worst || j.cost > worst->cost) worst = &j;
        }
        if (!tuned) continue;
        worse |= tuned->cost > normal->cost * 1.05;
        printf("%-28s %8.2f %8.2f %8.2f %8.2f  %.3g/%d;%s\n", WORKLOADS[w].name, tuned->cost, normal->cost, best->cost, worst->cost,
               best->share, best->levels, tuned->chosen.c_str());
    }
    return worse;
}
