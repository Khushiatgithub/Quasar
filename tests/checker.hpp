// Decides whether what the clients saw could have come from a single, correct copy of the data
// (linearizability), using the search of Wing and Gong with remembered dead ends.
#pragma once
#include <cstdint>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace quasar {

struct Operation {
    bool write;
    int value;            // written or seen; 0 means "no value"
    int64_t start, end;   // end is FOREVER if the client never heard back
    static constexpr int64_t FOREVER = INT64_MAX;
};

// All operations on one key, at most 64. Written values must be distinct.
inline bool linearizable(const std::vector<Operation>& ops) {
    uint64_t must = 0;
    for (size_t i = 0; i < ops.size(); i++) if (ops[i].end != Operation::FOREVER) must |= 1ull << i;
    std::set<std::pair<uint64_t, int>> tried;
    std::vector<std::pair<uint64_t, int>> stack{{0, 0}};
    while (!stack.empty()) {
        auto [done, value] = stack.back();
        stack.pop_back();
        if ((done & must) == must) return true;
        if (!tried.insert({done, value}).second) continue;
        // The next operation must have started before any unfinished one ended.
        int64_t limit = Operation::FOREVER;
        for (size_t i = 0; i < ops.size(); i++) if (!(done >> i & 1)) limit = std::min(limit, ops[i].end);
        auto possible = [&](size_t i) { return !(done >> i & 1) && ops[i].start <= limit; };
        // A read that fits now can go first without loss: it changes nothing for the others.
        size_t fits = 0;
        while (fits < ops.size() && !(possible(fits) && !ops[fits].write && ops[fits].value == value)) fits++;
        if (fits < ops.size()) {
            stack.push_back({done | 1ull << fits, value});
            continue;
        }
        for (size_t i = 0; i < ops.size(); i++)
            if (possible(i) && ops[i].write) stack.push_back({done | 1ull << i, ops[i].value});
    }
    return false;
}

}  // namespace quasar
