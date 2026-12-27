// One member of the cluster: Raft, its log on disk, and the stored data.
#pragma once
#include "raft.hpp"
#include "store.hpp"

namespace quasar {

struct Command {
    enum Op : uint8_t { Get, Set, Delete, Scan };
    Op op = Get;
    std::string key, value;  // for a scan, the first key
    uint32_t limit = 0;

    std::string encode() const {
        Writer w;
        w.u8(op);
        w.text(key);
        w.text(value);
        return std::move(w.out);
    }
};

struct Answer {
    // Unknown: a new leader took over in between, so the write may or may not happen.
    enum Status { Ok, NotLeader, Unknown } status = Ok;
    std::optional<std::string> value;
    std::vector<Item> items;
};

// Records on disk: length, checksum, content. A crash can leave the last ones incomplete; those were
// never acknowledged, so reading stops there.
class LogFile {
public:
    explicit LogFile(Disk& disk) : disk_(disk) {}

    void append(const std::vector<Record>& records) {
        Writer w;
        for (const Record& r : records) {
            Writer body;
            body.u8(r.type);
            body.varint(r.a);
            body.varint(r.b);
            body.out += r.data;
            w.u32((uint32_t)body.out.size());
            w.u32(crc32(body.out));
            w.out += body.out;
        }
        disk_.append("log", w.out);
        bytes_ += w.out.size();
    }
    void sync() { disk_.sync("log"); }
    uint64_t bytes() const { return bytes_; }

    void rewrite(const std::vector<Record>& records) {
        if (disk_.size("log.new")) disk_.remove("log.new");
        disk_.append("log.new", encode_all(records));
        disk_.sync("log.new");
        disk_.rename("log.new", "log");
        bytes_ = disk_.size("log");
    }

    template <class F> void replay(F f) {
        uint64_t size = disk_.size("log");
        if (!size) return;
        std::string data = disk_.read("log", 0, size);
        size_t at = 0;
        while (data.size() - at >= 8) {
            Reader head(std::string_view(data).substr(at, 8));
            uint32_t length = head.u32(), crc = head.u32();
            if (length > data.size() - at - 8) return;
            std::string_view body = std::string_view(data).substr(at + 8, length);
            if (crc32(body) != crc) return;
            Reader r(body);
            Record rec{};
            rec.type = (Record::Type)r.u8();
            rec.a = r.varint();
            rec.b = r.varint();
            rec.data = body.substr(r.at());
            f(rec);
            at += 8 + length;
        }
    }

private:
    Disk& disk_;
    uint64_t bytes_ = 0;

    static std::string encode_all(const std::vector<Record>& records) {
        struct Memory : Disk {
            std::string data;
            void append(const std::string&, std::string_view d) override { data += d; }
            void sync(const std::string&) override {}
            std::string read(const std::string&, uint64_t, uint64_t) override { return {}; }
            uint64_t size(const std::string&) override { return 0; }
            void rename(const std::string&, const std::string&) override {}
            void remove(const std::string&) override {}
            std::vector<std::string> list() override { return {}; }
        } memory;
        LogFile(memory).append(records);
        return std::move(memory.data);
    }
};

struct NodeOptions {
    RaftOptions raft;
    StoreOptions store;
    Index keep_entries = 2000;  // kept for followers that are slightly behind
    size_t merge_slice = 256 << 10;
    bool skip_sync = false;     // a deliberate mistake, for the tests
};

class Node {
public:
    using Done = std::function<void(Answer)>;
    std::function<void(Message)> send;
    std::function<void(Index, const Entry&)> applied;  // for the tests' safety checks

    Node(Disk& disk, NodeOptions o) : raft(o.raft), store(disk, o.store), log_(disk), o_(o) {
        raft.make_snapshot = [this] {
            return std::make_shared<const Snapshot>(Snapshot{applied_, raft.term_at(applied_), store.dump()});
        };
        raft.install_snapshot = [this](const Snapshot& s) {
            store.replace_all(s.data, s.index, s.term);
            applied_ = s.index;
        };
        log_.replay([this](const Record& r) { raft.recover(r); });
        raft.recovered(store.saved_index(), store.saved_term());
        applied_ = store.saved_index();
        log_.rewrite(raft.all_records());  // drops any incomplete tail
    }

    Raft raft;
    Store store;
    Index applied_index() const { return applied_; }

    void tick() {
        raft.tick();
        work();
    }
    void receive(Message m) { raft.receive(std::move(m)); }  // call work() after a batch

    void submit(Command c, Done done) {
        if (c.op == Command::Get || c.op == Command::Scan) {
            Raft::Ticket t;
            if (!raft.read(t)) return done({Answer::NotLeader, {}, {}});
            reads_.push_back({t, std::move(c), std::move(done)});
        } else {
            Index i = raft.propose(c.encode());
            if (!i) return done({Answer::NotLeader, {}, {}});
            writes_[i] = {raft.term(), std::move(done)};
        }
    }

    // Save, then apply, then send: nothing leaves this node before it is safely on disk.
    void work() {
        auto records = raft.take_records();
        if (!records.empty()) {
            log_.append(records);
            if (!o_.skip_sync) log_.sync();
        }
        raft.persisted();
        apply();
        answer_reads();
        if (raft.role() != Raft::Leader) fail_writes();
        for (Message& m : raft.take_messages()) send(std::move(m));
        if (store.wants_merge()) store.merge_some(o_.merge_slice);
    }

private:
    struct Read { Raft::Ticket ticket; Command command; Done done; };
    struct Write { Term term; Done done; };
    LogFile log_;
    NodeOptions o_;
    Index applied_ = 0;
    std::vector<Read> reads_;
    std::map<Index, Write> writes_;

    void apply() {
        while (applied_ < raft.commit()) {
            Index i = applied_ + 1;
            const Entry& e = raft.entry(i);
            if (applied) applied(i, e);
            if (!e.data.empty()) {
                Reader r(e.data);
                auto op = (Command::Op)r.u8();
                std::string key(r.text());
                if (op == Command::Set) store.put(std::move(key), std::string(r.text()));
                else store.put(std::move(key), std::nullopt);
            }
            applied_ = i;
            auto w = writes_.find(i);
            if (w != writes_.end()) {
                Write found = std::move(w->second);
                writes_.erase(w);
                found.done({found.term == e.term ? Answer::Ok : Answer::Unknown, {}, {}});
            }
            if (store.wants_flush()) {
                while (store.overloaded()) store.merge_some(o_.merge_slice);  // merging has fallen behind
                store.flush(i, raft.term_at(i));
                raft.compact(i > o_.keep_entries ? i - o_.keep_entries : 0);
                log_.rewrite(raft.all_records());
            }
        }
    }

    void answer_reads() {
        std::vector<Read> waiting;
        for (Read& r : std::exchange(reads_, {})) {
            auto state = raft.read_state(r.ticket);
            if (state == Raft::Lost) r.done({Answer::NotLeader, {}, {}});  // it did not run, so it is safe to repeat
            else if (state == Raft::Waiting || applied_ < r.ticket.index) waiting.push_back(std::move(r));
            else if (r.command.op == Command::Get) r.done({Answer::Ok, store.get(r.command.key), {}});
            else r.done({Answer::Ok, {}, store.scan(r.command.key, r.command.limit)});
        }
        for (Read& r : reads_) waiting.push_back(std::move(r));  // asked for by the answers above
        reads_ = std::move(waiting);
    }

    void fail_writes() {
        for (auto& [_, w] : std::exchange(writes_, {})) w.done({Answer::Unknown, {}, {}});
    }
};

}  // namespace quasar
