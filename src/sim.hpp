// A whole cluster in one thread, with simulated time, network and disks.
//
// The nodes run the real code; only the outside world is fake. Every random choice comes from one
// seed, so any failure can be replayed exactly. The browser demo is this same simulator.
#pragma once
#include <queue>
#include <set>
#include "node.hpp"

namespace quasar {

struct SimCrash {};

// Keeps track of what has really reached the disk. A crash throws away the rest, possibly leaving
// part of the last write behind.
class SimDisk : public Disk {
public:
    int64_t fuse = -1;  // crash when this many more operations have been done
    uint64_t syncs = 0;

    void append(const std::string& name, std::string_view data) override {
        burn();
        files_[name].data += data;
    }
    void sync(const std::string& name) override {
        burn();
        syncs++;
        files_[name].safe = files_[name].data.size();
    }
    std::string read(const std::string& name, uint64_t offset, uint64_t length) override {
        const std::string& data = files_.at(name).data;
        if (offset + length > data.size()) throw Corrupt("read past the end of " + name);
        return data.substr(offset, length);
    }
    uint64_t size(const std::string& name) override {
        auto it = files_.find(name);
        return it == files_.end() ? 0 : it->second.data.size();
    }
    void rename(const std::string& from, const std::string& to) override {
        burn();
        files_[to] = std::move(files_.at(from));
        files_.erase(from);
    }
    void remove(const std::string& name) override {
        burn();
        files_.erase(name);
    }
    std::vector<std::string> list() override {
        std::vector<std::string> names;
        for (auto& [name, _] : files_) names.push_back(name);
        return names;
    }
    void crash(std::mt19937_64& random) {
        fuse = -1;
        for (auto& [_, f] : files_) {
            size_t loose = f.data.size() - f.safe;
            if (!loose) continue;
            size_t kept = random() % (loose + 1);
            f.data.resize(f.safe + kept);
            if (kept && random() % 2) f.data.back() ^= (char)(1 + random() % 255);
        }
    }

private:
    struct File { std::string data; size_t safe = 0; };
    std::map<std::string, File> files_;
    void burn() {
        if (fuse > 0 && --fuse == 0) throw SimCrash{};
    }
};

struct SimOptions {
    int nodes = 5;
    uint64_t seed = 1;
    double drop = 0, duplicate = 0;       // chance per message
    int64_t delay_min = 1000, delay_max = 5000;  // microseconds
    StoreOptions store{16 << 10, 0.5, 2};
    Index keep_entries = 40;
    size_t batch_bytes = 256 << 10;
    Index in_flight = 20000;
    RaftOptions::Bug bug = RaftOptions::None;
    bool skip_sync = false;
};

class Sim {
public:
    static constexpr int64_t TICK = 10000;
    struct Flight { Message message; int64_t sent, due; };

    std::mt19937_64 random;
    SimOptions options;
    int64_t now = 0;
    std::vector<std::unique_ptr<Node>> nodes;  // null while crashed
    std::vector<SimDisk> disks;
    std::vector<std::vector<bool>> cut;        // cut[a][b]: messages from a to b are lost
    std::map<uint64_t, Flight> flights;
    std::map<Term, int> leaders;               // who has led each term
    std::map<Index, uint64_t> history;         // what every node must agree each log entry is
    uint64_t crashes = 0, snapshots = 0;

    explicit Sim(SimOptions o) : random(o.seed), options(o), nodes(o.nodes), disks(o.nodes),
          cut(o.nodes, std::vector<bool>(o.nodes)) {
        for (int i = 0; i < o.nodes; i++) start(i), at(TICK + random() % TICK, [this, i] { tick(i); });
    }

    void at(int64_t time, std::function<void()> action) { events_.push({time, order_++, std::move(action)}); }
    void run_until(int64_t time) {
        while (!events_.empty() && events_.top().time <= time) {
            Event e = events_.top();
            events_.pop();
            now = e.time;
            e.action();
        }
        now = time;
    }

    void start(int i) {
        if (nodes[i]) return;
        NodeOptions n;
        n.raft.id = i;
        n.raft.nodes = options.nodes;
        n.raft.seed = random();
        n.raft.snapshot_bytes = 2048;
        n.raft.batch_bytes = options.batch_bytes;
        n.raft.in_flight = options.in_flight;
        n.raft.bug = options.bug;
        n.store = options.store;
        n.keep_entries = options.keep_entries;
        n.merge_slice = 2048;
        n.skip_sync = options.skip_sync;
        guard(i, [&] {
            nodes[i] = std::make_unique<Node>(disks[i], n);
            nodes[i]->send = [this](Message m) { transmit(std::move(m)); };
            nodes[i]->applied = [this, i](Index index, const Entry& e) {
                uint64_t h = hash64(e.data) ^ e.term;
                auto [it, fresh] = history.try_emplace(index, h);
                if (!fresh && it->second != h)
                    throw std::logic_error("node " + std::to_string(i) + " disagrees about entry " + std::to_string(index));
            };
        });
    }
    void crash(int i) {
        if (!nodes[i]) return;
        nodes[i].reset();
        disks[i].crash(random);
        crashes++;
    }

    // Run something on a node, which may crash halfway through.
    template <class F> void guard(int i, F f) {
        try {
            f();
        } catch (const SimCrash&) {
            nodes[i].reset();
            disks[i].crash(random);
            crashes++;
            return;
        }
        if (nodes[i] && nodes[i]->raft.role() == Raft::Leader) {
            auto [it, fresh] = leaders.try_emplace(nodes[i]->raft.term(), i);
            if (!fresh && it->second != i) throw std::logic_error("two leaders in term " + std::to_string(it->first));
        }
    }

    void submit(int i, Command c, Node::Done done) {
        if (!nodes[i]) return;
        guard(i, [&] {
            nodes[i]->submit(std::move(c), std::move(done));
            nodes[i]->work();
        });
    }
    int leader() const {
        int best = -1;
        for (int i = 0; i < options.nodes; i++)
            if (nodes[i] && nodes[i]->raft.role() == Raft::Leader && (best < 0 || nodes[i]->raft.term() > nodes[best]->raft.term()))
                best = i;
        return best;
    }

private:
    struct Event {
        int64_t time;
        uint64_t order;
        std::function<void()> action;
        bool operator<(const Event& o) const { return std::tie(time, order) > std::tie(o.time, o.order); }
    };
    std::priority_queue<Event> events_;
    uint64_t order_ = 0;

    double chance() { return (random() >> 11) * 0x1.0p-53; }

    void tick(int i) {
        if (nodes[i]) guard(i, [&] { nodes[i]->tick(); });
        at(now + TICK, [this, i] { tick(i); });
    }
    void transmit(Message m) {
        if (cut[m.from][m.to] || chance() < options.drop) return;
        snapshots += m.type == Message::Snapshot && m.ok;
        for (int copies = 1 + (chance() < options.duplicate); copies > 0; copies--) {
            int64_t due = now + options.delay_min + random() % (options.delay_max - options.delay_min + 1);
            uint64_t id = order_;
            flights[id] = {Message::decode(m.encode()), now, due};
            at(due, [this, id] {
                Message m = std::move(flights.at(id).message);
                flights.erase(id);
                int to = m.to;
                if (!nodes[to] || cut[m.from][to]) return;
                guard(to, [&] {
                    nodes[to]->receive(std::move(m));
                    nodes[to]->work();
                });
            });
        }
    }
};

}  // namespace quasar
