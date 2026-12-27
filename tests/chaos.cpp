// chaos [first seed] [seeds] [bug]
//
// Each seed is a cluster of 3 or 5 nodes that suffers random crashes (also in the middle of disk
// writes), restarts, network cuts, lost, repeated and reordered messages for 20 simulated seconds
// while clients read and write. Afterwards everything is repaired and the results are checked.
#include <atomic>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <thread>
#include "checker.hpp"
#include "sim.hpp"

using namespace quasar;

struct Totals { std::atomic<uint64_t> crashes{0}, snapshots{0}, operations{0}, unknown{0}, merges{0}, elections{0}; };

struct Client {
    int id, target = 0;
    uint64_t call = 0;
};

static void run(uint64_t seed, RaftOptions::Bug bug, bool skip_sync, Totals& totals) {
    SimOptions o;
    o.seed = seed;
    std::mt19937_64 random(seed * 7919);
    auto pick = [&](uint64_t n) { return random() % n; };
    o.nodes = pick(2) ? 3 : 5;
    o.drop = pick(3) ? 0.02 : 0;
    o.duplicate = 0.02;
    o.delay_max = pick(4) ? 5000 : 60000;  // sometimes messages overtake each other a lot
    if (pick(2)) o.batch_bytes = 1, o.in_flight = 8;  // one entry per message, so logs are often copied only in part
    o.bug = bug;
    o.skip_sync = skip_sync;
    Sim sim(o);
    std::map<std::string, std::vector<Operation>> seen;
    int next_value = 1;
    bool stopping = false;
    std::vector<Client> clients(5);

    std::function<void(int)> act = [&](int c) {
        if (stopping) return;
        Client& client = clients[c];
        uint64_t call = ++client.call;
        // New keys come into use over time, which keeps each key's history short enough to check.
        std::string key = "key-" + std::to_string(sim.now / 1000000) + "-" + std::to_string(pick(12));
        bool write = pick(2);
        int value = write ? next_value++ : 0;
        auto& ops = seen[key];
        size_t slot = ops.size();
        if (slot >= 64) return sim.at(sim.now + 50000, [&, c] { act(c); });
        ops.push_back({write, value, sim.now, Operation::FOREVER});
        Command command{write ? Command::Set : Command::Get, key, std::to_string(value) + std::string(write ? 100 : 0, '.'), 0};
        if (write && pick(8) == 0) command = {Command::Delete, key, "", 0}, ops[slot].value = 0;
        auto again = [&, c, call](int64_t wait) {
            if (clients[c].call != call) return;
            clients[c].call++;
            sim.at(sim.now + wait, [&, c] { act(c); });
        };
        sim.submit(client.target, command, [&, c, key, slot, write, again](Answer a) {
            Operation& op = seen[key][slot];
            totals.operations++;
            if (a.status == Answer::NotLeader) {
                op.start = op.end = -1;  // it never ran
                int known = sim.nodes[clients[c].target] ? sim.nodes[clients[c].target]->raft.leader() : -1;
                clients[c].target = known >= 0 ? known : (int)pick(o.nodes);
                return again(20000);
            }
            if (a.status == Answer::Unknown) totals.unknown++;
            else {
                op.end = sim.now;
                if (!write) op.value = a.value ? std::stoi(*a.value) : 0;
            }
            again(pick(8000));
        });
        sim.at(sim.now + 600000, [&, c, call, again] {  // no answer: give up and try another node
            if (clients[c].call == call) clients[c].target = (int)pick(o.nodes);
            again(0);
        });
    };
    for (int c = 0; c < (int)clients.size(); c++) clients[c].id = c, sim.at(500000, [&, c] { act(c); });

    auto heal = [&] { for (auto& row : sim.cut) std::fill(row.begin(), row.end(), false); };
    std::function<void()> trouble = [&] {
        if (stopping) return;
        int a = (int)pick(o.nodes), b = (int)pick(o.nodes);
        switch (pick(9)) {
            case 0: sim.crash(a); break;
            case 1: if (sim.leader() >= 0) sim.crash(sim.leader()); break;
            case 2: case 3: if (sim.nodes[a]) sim.disks[a].fuse = 1 + pick(60); break;
            case 4: for (int i = 0; i < o.nodes; i++) sim.start(i); break;
            case 5: heal(); break;
            case 6: for (int i = 0; i < o.nodes; i++) if (i != a) sim.cut[a][i] = sim.cut[i][a] = true; break;
            case 7: if (a != b) sim.cut[a][b] = true; break;  // one direction only
            case 8: {
                uint64_t side = pick(1ull << o.nodes);
                for (int i = 0; i < o.nodes; i++)
                    for (int j = 0; j < o.nodes; j++) sim.cut[i][j] = (side >> i & 1) != (side >> j & 1);
            }
        }
        if (pick(2)) sim.start((int)pick(o.nodes));
        sim.at(sim.now + 50000 + pick(700000), trouble);
    };
    sim.at(1000000, trouble);

    sim.run_until(20000000);
    stopping = true;
    heal();
    for (auto& d : sim.disks) d.fuse = -1;
    for (int i = 0; i < o.nodes; i++) sim.start(i);
    sim.options.drop = 0;
    sim.run_until(24000000);

    // The repaired cluster must work again and all copies must be the same.
    int leader = sim.leader();
    if (leader < 0) throw std::logic_error("no leader after everything was repaired");
    bool written = false;
    sim.submit(leader, {Command::Set, "last", "1", 0}, [&](Answer a) { written = a.status == Answer::Ok; });
    sim.run_until(25000000);
    if (!written) throw std::logic_error("the repaired cluster does not accept writes");
    std::string expected = sim.nodes[leader]->store.dump();
    for (auto& n : sim.nodes) {
        if (n->store.dump() != expected) throw std::logic_error("the copies of the data differ");
        totals.merges += n->store.stats.merges;
    }
    for (auto& [key, all] : seen) {
        std::vector<Operation> ops;
        for (auto& op : all) if (op.start >= 0 && (op.write || op.end != Operation::FOREVER)) ops.push_back(op);
        if (!linearizable(ops)) throw std::logic_error("clients saw an impossible history of " + key);
    }
    totals.crashes += sim.crashes;
    totals.snapshots += sim.snapshots;
    totals.elections += sim.leaders.size();
}

int main(int argc, char** argv) {
    uint64_t first = argc > 1 ? std::stoull(argv[1]) : 1, count = argc > 2 ? std::stoull(argv[2]) : 200;
    std::string name = argc > 3 ? argv[3] : "none";
    std::map<std::string, RaftOptions::Bug> bugs{{"none", RaftOptions::None}, {"vote-twice", RaftOptions::VoteTwice},
        {"commit-old-term", RaftOptions::CommitOldTerm}, {"stale-read", RaftOptions::StaleRead},
        {"keep-conflicts", RaftOptions::KeepConflicts}, {"skip-sync", RaftOptions::None}};
    if (!bugs.count(name)) return fprintf(stderr, "unknown bug %s\n", name.c_str()), 2;
    Totals totals;
    std::atomic<uint64_t> next{first}, failed{0};
    std::mutex print;
    auto work = [&] {
        for (uint64_t seed; (seed = next++) < first + count;) {
            try {
                run(seed, bugs[name], name == "skip-sync", totals);
            } catch (const std::exception& e) {
                std::lock_guard<std::mutex> hold(print);
                if (failed++ < 5) printf("seed %llu: %s\n", (unsigned long long)seed, e.what());
            }
        }
    };
    std::vector<std::thread> threads;
    for (unsigned i = 0; i < std::max(1u, std::thread::hardware_concurrency() / 2); i++) threads.emplace_back(work);
    for (auto& t : threads) t.join();
    auto n = [](auto& v) { return (unsigned long long)v.load(); };
    printf("%llu clusters, %llu failed; %llu operations (%llu unanswered), %llu crashes, %llu elections, %llu snapshots, %llu merges\n",
           (unsigned long long)count, n(failed), n(totals.operations), n(totals.unknown), n(totals.crashes),
           n(totals.elections), n(totals.snapshots), n(totals.merges));
    return failed ? 1 : 0;
}
