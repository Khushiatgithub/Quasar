// fuzz [first seed] [seeds] [bug]
//
// Consensus alone, against an adversary that ignores time: it delivers any waiting message next, or
// loses it, and crashes or restarts nodes at any moment. This reaches rare orders of events, such as
// several leaders failing one after another, that a realistic cluster almost never shows.
#include <atomic>
#include <cstdio>
#include <map>
#include <mutex>
#include <thread>
#include "raft.hpp"

using namespace quasar;

static void run(uint64_t seed, RaftOptions::Bug bug, std::atomic<uint64_t>& commits, std::atomic<uint64_t>& terms) {
    std::mt19937_64 random(seed);
    auto pick = [&](uint64_t n) { return random() % n; };
    int count = pick(2) ? 3 : 5;
    std::vector<std::unique_ptr<Raft>> nodes(count);
    std::vector<std::vector<Record>> disks(count);
    std::vector<Message> waiting;
    std::map<Index, std::pair<Term, std::string>> agreed;
    std::map<Term, int> leaders;
    std::vector<Index> checked(count);
    auto start = [&](int i) {
        RaftOptions o;
        o.id = i;
        o.nodes = count;
        o.seed = random();
        o.heartbeat = 1;
        o.election = 3;
        o.batch_bytes = 1;
        o.in_flight = 1 + pick(6);
        o.bug = bug;
        nodes[i] = std::make_unique<Raft>(o);
        for (auto& r : disks[i]) nodes[i]->recover(r);
        nodes[i]->recovered(0, 0);
        checked[i] = 0;
    };
    // The same order as Node::work(), but the crash may come after any part of it.
    auto work = [&](int i) {
        Raft& r = *nodes[i];
        for (auto& record : r.take_records()) disks[i].push_back(std::move(record));
        r.persisted();
        for (; checked[i] < r.commit(); checked[i]++) {
            Index at = checked[i] + 1;
            auto now = std::make_pair(r.entry(at).term, r.entry(at).data);
            auto [it, fresh] = agreed.try_emplace(at, now);
            if (!fresh && it->second != now) throw std::logic_error("two different entries were committed at " + std::to_string(at));
        }
        if (r.role() == Raft::Leader) {
            auto [it, fresh] = leaders.try_emplace(r.term(), i);
            if (!fresh && it->second != i) throw std::logic_error("two leaders in term " + std::to_string(r.term()));
        }
        for (auto& m : r.take_messages())
            if (waiting.size() < 400) waiting.push_back(std::move(m));
    };
    for (int i = 0; i < count; i++) start(i);
    uint64_t loss = pick(4) * 10, crash = 1 + pick(20);
    for (int step = 0; step < 4000; step++) {
        int i = (int)pick(count);
        uint64_t what = pick(1000);
        if (what < crash) nodes[i].reset();
        else if (what < crash * 2 + 10) { if (!nodes[i]) start(i); }
        else if (!nodes[i]) continue;
        else if (what < 250) nodes[i]->tick(), work(i);
        else if (what < 300) { if (nodes[i]->propose("v" + std::to_string(step))) work(i); }
        else if (!waiting.empty()) {
            size_t k = pick(waiting.size());
            Message m = std::move(waiting[k]);
            waiting[k] = std::move(waiting.back());
            waiting.pop_back();
            if (pick(100) < loss || !nodes[m.to]) continue;
            int to = m.to;
            nodes[to]->receive(std::move(m));
            work(to);
        }
    }
    commits += agreed.size();
    terms += leaders.size();
}

int main(int argc, char** argv) {
    uint64_t first = argc > 1 ? std::stoull(argv[1]) : 1, count = argc > 2 ? std::stoull(argv[2]) : 5000;
    std::string name = argc > 3 ? argv[3] : "none";
    std::map<std::string, RaftOptions::Bug> bugs{{"none", RaftOptions::None}, {"vote-twice", RaftOptions::VoteTwice},
        {"commit-old-term", RaftOptions::CommitOldTerm}, {"keep-conflicts", RaftOptions::KeepConflicts}};
    if (!bugs.count(name)) return fprintf(stderr, "unknown bug %s\n", name.c_str()), 2;
    std::atomic<uint64_t> next{first}, failed{0}, commits{0}, terms{0};
    std::mutex print;
    std::vector<std::thread> threads;
    for (unsigned t = 0; t < std::max(1u, std::thread::hardware_concurrency() / 2); t++)
        threads.emplace_back([&] {
            for (uint64_t seed; (seed = next++) < first + count;) try {
                run(seed, bugs[name], commits, terms);
            } catch (const std::exception& e) {
                std::lock_guard<std::mutex> hold(print);
                if (failed++ < 3) printf("seed %llu: %s\n", (unsigned long long)seed, e.what());
            }
        });
    for (auto& t : threads) t.join();
    printf("%llu runs, %llu failed; %llu entries committed, %llu leaders\n", (unsigned long long)count,
           (unsigned long long)failed.load(), (unsigned long long)commits.load(), (unsigned long long)terms.load());
    return failed ? 1 : 0;
}
