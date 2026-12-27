// Raft consensus (Ongaro and Ousterhout, 2014) as a pure state machine.
//
// It never touches a clock, disk or network. The owner feeds it ticks and messages, then
//   1. writes take_records() to disk and syncs,
//   2. calls persisted(),
//   3. sends take_messages().
// Keeping that order is what makes acknowledged writes survive crashes. Because nothing here does
// I/O, the same code runs in the server, in the crash simulator and in the browser demo.
#pragma once
#include <algorithm>
#include <deque>
#include <functional>
#include <memory>
#include <random>
#include <utility>
#include <vector>
#include "bytes.hpp"

namespace quasar {

using Index = uint64_t;
using Term = uint64_t;

struct Entry {
    Term term = 0;
    std::string data;  // empty for the marker each new leader writes
};

struct Message {
    enum Type : uint8_t { PreVote, PreVoteReply, Vote, VoteReply, Append, AppendReply, Snapshot, SnapshotReply };
    Type type = Append;
    int from = 0, to = 0;
    Term term = 0;
    Index index = 0;     // last log index (votes), previous index (append), matched index (reply), snapshot index
    Term log_term = 0;   // term at `index`
    Index commit = 0;
    uint64_t round = 0;  // leadership check, for linearizable reads; or offset, for snapshots
    bool ok = false;     // granted / accepted; on a snapshot, "this is the last piece"
    std::vector<Entry> entries;
    std::string blob;

    std::string encode() const {
        Writer w;
        w.u8(type);
        w.u8(from);
        w.u8(to);
        w.u8(ok);
        for (uint64_t v : {term, index, log_term, commit, round, (uint64_t)entries.size()}) w.varint(v);
        for (const Entry& e : entries) w.varint(e.term), w.text(e.data);
        w.text(blob);
        return std::move(w.out);
    }

    static Message decode(std::string_view data) {
        Reader r(data);
        Message m;
        uint8_t type = r.u8();
        if (type > SnapshotReply) throw Corrupt("unknown message");
        m.type = (Type)type;
        m.from = r.u8();
        m.to = r.u8();
        m.ok = r.u8();
        m.term = r.varint();
        m.index = r.varint();
        m.log_term = r.varint();
        m.commit = r.varint();
        m.round = r.varint();
        for (uint64_t n = r.varint(); n > 0; n--) {
            Entry e;
            e.term = r.varint();
            e.data = r.text();
            m.entries.push_back(std::move(e));
        }
        m.blob = r.text();
        return m;
    }
};

// One change to durable state. Appending at an index discards everything from that index on.
struct Record {
    enum Type : uint8_t { State, Append, Base };
    Type type;
    uint64_t a = 0;  // State: term. Append and Base: index
    uint64_t b = 0;  // State: vote + 1. Append and Base: term
    std::string data;
};

struct Snapshot {
    Index index;
    Term term;
    std::string data;
};

struct RaftOptions {
    int id = 0, nodes = 3;
    int heartbeat = 5, election = 15;  // in ticks; elections start after 1 to 2 times `election`
    uint64_t seed = 1;
    size_t batch_bytes = 256 << 10, snapshot_bytes = 256 << 10;
    Index in_flight = 20000;  // entries sent to a follower but not yet confirmed
    // Deliberate mistakes, so the tests can prove that they would be noticed.
    enum Bug { None, VoteTwice, CommitOldTerm, StaleRead, KeepConflicts } bug = None;
};

class Raft {
public:
    enum Role { Follower, Candidate, Leader };

    std::function<std::shared_ptr<const Snapshot>()> make_snapshot;
    std::function<void(const Snapshot&)> install_snapshot;  // must be durable when it returns

    explicit Raft(RaftOptions o)
        : o_(o), random_(o.seed), next_(o.nodes), match_(o.nodes), seen_round_(o.nodes), heard_(o.nodes),
          votes_(o.nodes), probing_(o.nodes), asked_(o.nodes), sending_(o.nodes) {
        reset_timer();
    }

    Role role() const { return role_; }
    int leader() const { return leader_; }  // -1 when unknown
    Term term() const { return term_; }
    Index commit() const { return commit_; }
    Index last() const { return base_ + log_.size(); }
    Index base() const { return base_; }
    Index matched(int node) const { return match_[node]; }
    Term term_at(Index i) const { return i == base_ ? base_term_ : i > base_ && i <= last() ? log_[i - base_ - 1].term : 0; }
    const Entry& entry(Index i) const { return log_.at(i - base_ - 1); }

    // ---- recovery, before anything else ----
    void recover(const Record& r) {
        if (r.type == Record::State) term_ = r.a, voted_ = (int)r.b - 1;
        else if (r.type == Record::Base) log_.clear(), base_ = r.a, base_term_ = r.b;
        else {
            if (r.a <= base_ || r.a > last() + 1) throw Corrupt("gap in the log");
            log_.resize(r.a - base_ - 1);
            log_.push_back({r.b, r.data});
        }
    }
    // The stored data already contains everything up to `index`.
    void recovered(Index index, Term term) {
        if (term_at(index) != term || index < base_) log_.clear(), base_ = index, base_term_ = term;
        commit_ = index;
        match_[o_.id] = last();
    }

    // ---- input ----
    void tick() {
        clock_++;
        if (role_ == Leader) {
            if (clock_ % o_.heartbeat == 0) broadcast(true);
            if (clock_ % o_.election == 0) {
                // A leader cut off from the majority must stop serving.
                int alive = 1;
                for (int p = 0; p < o_.nodes; p++) alive += p != o_.id && clock_ - heard_[p] <= (uint64_t)o_.election;
                if (alive <= o_.nodes / 2) follow(term_, -1);
            }
        } else if (clock_ >= deadline_) {
            campaign(true);
        }
    }

    // Returns the entry's index, or 0 if this node is not the leader.
    Index propose(std::string data) {
        if (role_ != Leader) return 0;
        append({term_, std::move(data)});
        return last();
    }

    // Start a linearizable read. It may run once read_ready(ticket) and everything up to
    // ticket.index has been applied. Costs a round trip, but no log entry and no disk write.
    struct Ticket { Term term = 0; Index index = 0; uint64_t round = 0; };
    bool read(Ticket& t) {
        if (role_ != Leader || (term_at(commit_) != term_ && o_.bug != RaftOptions::StaleRead)) return false;
        if (!round_open_) round_++, round_open_ = true;
        t = {term_, commit_, round_};
        return true;
    }
    enum ReadState { Waiting, Ready, Lost };
    ReadState read_state(const Ticket& t) const {
        if (role_ != Leader || t.term != term_) return Lost;
        if (o_.bug == RaftOptions::StaleRead) return Ready;
        int agree = 1;
        for (int p = 0; p < o_.nodes; p++) agree += p != o_.id && seen_round_[p] >= t.round;
        return agree > o_.nodes / 2 ? Ready : Waiting;
    }

    void receive(Message m) {
        if (m.from < 0 || m.from >= o_.nodes || m.from == o_.id) return;
        if (m.type == Message::PreVote) {
            // A trial vote changes nothing here. It stops a node returning from a network cut from
            // forcing an election while the present leader is fine.
            bool quiet = role_ != Leader && (leader_ < 0 || clock_ - heard_leader_ >= (uint64_t)o_.election);
            Message r = reply(m, Message::PreVoteReply);
            r.ok = m.term > term_ && quiet && up_to_date(m);
            r.term = r.ok ? m.term : term_;
            return send(std::move(r));
        }
        if (m.type == Message::PreVoteReply && m.ok) {
            if (role_ == Candidate && trial_ && m.term == term_ + 1) count_vote(m.from);
            return;
        }
        if (m.term > term_) follow(m.term, -1);
        if (m.term < term_) {
            // Tell an old leader or candidate about the newer term.
            if (m.type == Message::Append || m.type == Message::Snapshot || m.type == Message::Vote) {
                Message r = reply(m, m.type == Message::Vote ? Message::VoteReply : Message::AppendReply);
                r.index = 0;
                send(std::move(r));
            }
            return;
        }
        switch (m.type) {
            case Message::Vote: {
                Message r = reply(m, Message::VoteReply);
                bool free = voted_ < 0 || voted_ == m.from || o_.bug == RaftOptions::VoteTwice;
                r.ok = role_ == Follower && free && up_to_date(m);
                if (r.ok) {
                    voted_ = m.from;
                    save_state();
                    reset_timer();
                }
                return send(std::move(r));
            }
            case Message::VoteReply:
                if (role_ == Candidate && !trial_ && m.ok) count_vote(m.from);
                return;
            case Message::Append: return on_append(m);
            case Message::Snapshot: return on_snapshot(m);
            case Message::AppendReply:
            case Message::SnapshotReply:
                if (role_ == Leader) on_reply(m);
                return;
            default: return;
        }
    }

    // ---- output ----
    std::vector<Record> take_records() { return std::exchange(records_, {}); }
    void persisted() {
        match_[o_.id] = last();
        if (role_ == Leader) advance_commit();
    }
    std::vector<Message> take_messages() {
        if (role_ == Leader) broadcast(false);
        return std::exchange(messages_, {});
    }

    // Forget entries up to `index`, which the stored data already contains.
    void compact(Index index) {
        index = std::min(index, commit_);
        if (index <= base_) return;
        base_term_ = term_at(index);
        log_.erase(log_.begin(), log_.begin() + (index - base_));
        base_ = index;
    }
    std::vector<Record> all_records() const {
        std::vector<Record> r{{Record::State, term_, (uint64_t)(voted_ + 1), {}}, {Record::Base, base_, base_term_, {}}};
        for (size_t i = 0; i < log_.size(); i++) r.push_back({Record::Append, base_ + 1 + i, log_[i].term, log_[i].data});
        return r;
    }

private:
    RaftOptions o_;
    std::mt19937_64 random_;
    // durable
    Term term_ = 0;
    int voted_ = -1;
    std::deque<Entry> log_;  // entries after base_
    Index base_ = 0;
    Term base_term_ = 0;
    // volatile
    Role role_ = Follower;
    bool trial_ = false;  // the candidate is only asking whether it could win
    int leader_ = -1;
    Index commit_ = 0;
    uint64_t clock_ = 0, deadline_ = 0, heard_leader_ = 0, round_ = 0;
    bool round_open_ = false;  // a read is waiting for the next round to be sent
    std::vector<Index> next_, match_;
    std::vector<uint64_t> seen_round_, heard_;
    std::vector<bool> votes_;
    // Normally entries are streamed without waiting. After a rejection, send one message at a time until
    // the logs match again; otherwise one lost message would make every later one be sent many times.
    std::vector<bool> probing_, asked_;
    struct Transfer { std::shared_ptr<const Snapshot> snapshot; size_t offset = 0; uint64_t sent = 0; };
    std::vector<Transfer> sending_;
    Snapshot incoming_{0, 0, {}};
    std::vector<Record> records_;
    std::vector<Message> messages_;

    void send(Message m) { messages_.push_back(std::move(m)); }
    void save_state() { records_.push_back({Record::State, term_, (uint64_t)(voted_ + 1), {}}); }
    void reset_timer() { deadline_ = clock_ + o_.election + random_() % o_.election; }

    Message make(Message::Type type, int to) const {
        Message m;
        m.type = type;
        m.from = o_.id;
        m.to = to;
        m.term = term_;
        return m;
    }
    Message reply(const Message& m, Message::Type type) const {
        Message r = make(type, m.from);
        r.round = m.round;
        return r;
    }

    bool up_to_date(const Message& m) const {
        Term mine = term_at(last());
        return m.log_term > mine || (m.log_term == mine && m.index >= last());
    }

    void follow(Term term, int leader) {
        if (term > term_) {
            term_ = term;
            voted_ = -1;
            save_state();
        }
        if (role_ != Follower) reset_timer();
        role_ = Follower;
        leader_ = leader;
    }

    void campaign(bool trial) {
        role_ = Candidate;
        trial_ = trial;
        leader_ = -1;
        reset_timer();
        if (!trial) {
            term_++;
            voted_ = o_.id;
            save_state();
        }
        std::fill(votes_.begin(), votes_.end(), false);
        for (int p = 0; p < o_.nodes; p++) {
            if (p == o_.id) continue;
            Message m = make(trial ? Message::PreVote : Message::Vote, p);
            m.term = term_ + trial;
            m.index = last();
            m.log_term = term_at(last());
            send(std::move(m));
        }
        count_vote(o_.id);
    }

    void count_vote(int from) {
        votes_[from] = true;
        if (std::count(votes_.begin(), votes_.end(), true) <= o_.nodes / 2) return;
        if (trial_) return campaign(false);
        role_ = Leader;
        leader_ = o_.id;
        round_open_ = false;
        for (int p = 0; p < o_.nodes; p++) {
            next_[p] = last() + 1;
            match_[p] = 0;
            seen_round_[p] = 0;
            heard_[p] = clock_;
            probing_[p] = true;
            asked_[p] = false;
            sending_[p] = {};
        }
        // Entries from earlier terms may only be committed together with one from this term.
        append({term_, {}});
        broadcast(true);
    }

    void append(Entry e) {
        records_.push_back({Record::Append, last() + 1, e.term, e.data});
        log_.push_back(std::move(e));
    }

    // Send new entries to everyone who needs them; `heartbeat` sends something even if there are none.
    void broadcast(bool heartbeat) {
        heartbeat |= round_open_;
        round_open_ = false;
        for (int p = 0; p < o_.nodes; p++) {
            if (p == o_.id) continue;
            if (next_[p] <= base_ || sending_[p].snapshot) {
                send_snapshot(p);
                if (heartbeat) send_entries(p, true);
            } else {
                send_entries(p, heartbeat);
            }
        }
    }

    void send_entries(int p, bool heartbeat) {
        bool behind = next_[p] <= base_;
        if (probing_[p] && asked_[p] && !heartbeat) return;
        do {
            Message m = make(Message::Append, p);
            m.index = behind ? base_ : next_[p] - 1;
            m.log_term = term_at(m.index);
            m.round = round_;
            size_t bytes = 0;
            if (!behind && next_[p] - match_[p] <= o_.in_flight)
                for (Index i = next_[p]; i <= last() && bytes < o_.batch_bytes; i++) {
                    m.entries.push_back(entry(i));
                    bytes += m.entries.back().data.size() + 16;
                }
            if (m.entries.empty() && !heartbeat) return;
            heartbeat = false;
            m.commit = commit_;
            size_t count = m.entries.size();
            send(std::move(m));
            if (probing_[p]) {
                asked_[p] = true;
                return;
            }
            next_[p] += count;
        } while (!behind && next_[p] <= last());
    }

    void send_snapshot(int p) {
        Transfer& t = sending_[p];
        if (!t.snapshot) t = {make_snapshot(), 0, 0};
        if (t.sent && clock_ - t.sent < (uint64_t)o_.election) return;  // wait for the reply, or resend
        t.sent = clock_ + (clock_ == 0);
        const std::string& data = t.snapshot->data;
        Message m = make(Message::Snapshot, p);
        m.index = t.snapshot->index;
        m.log_term = t.snapshot->term;
        m.round = t.offset;
        m.blob = data.substr(t.offset, o_.snapshot_bytes);
        m.ok = t.offset + m.blob.size() == data.size();
        send(std::move(m));
    }

    void heard_from_leader(const Message& m) {
        follow(m.term, m.from);
        heard_leader_ = clock_;
        reset_timer();
    }

    void on_append(Message& m) {
        heard_from_leader(m);
        Message r = reply(m, Message::AppendReply);
        if (m.index > last() || (m.index >= base_ && term_at(m.index) != m.log_term)) {
            // Our logs differ. Suggest where to try next: before the whole conflicting term.
            Index i = std::min(m.index, last());
            if (m.index <= last())
                for (Term bad = term_at(i); i > commit_ && term_at(i) == bad;) i--;
            r.index = std::max(i, commit_);
            r.log_term = m.index;  // which attempt this answers
            return send(std::move(r));
        }
        Index i = m.index;
        for (Entry& e : m.entries) {
            i++;
            if (i <= base_ || (i <= last() && (term_at(i) == e.term || o_.bug == RaftOptions::KeepConflicts))) continue;
            if (i <= commit_) throw std::logic_error("a committed entry would be overwritten");
            log_.resize(i - base_ - 1);
            append(std::move(e));
        }
        r.ok = true;
        r.index = std::max(i, base_);
        commit_ = std::max(commit_, std::min({m.commit, r.index, last()}));
        send(std::move(r));
    }

    void on_snapshot(Message& m) {
        heard_from_leader(m);
        Message r = reply(m, Message::SnapshotReply);
        r.index = m.index;
        if (m.index <= commit_) {  // nothing new in it
            r.ok = true;
            return send(std::move(r));
        }
        if (incoming_.index != m.index || incoming_.term != m.log_term) incoming_ = {m.index, m.log_term, {}};
        if (m.round == incoming_.data.size()) {
            incoming_.data += m.blob;
            if (m.ok) {
                install_snapshot(incoming_);
                bool keep = m.index <= last() && term_at(m.index) == m.log_term;
                commit_ = m.index;
                if (!keep) {
                    log_.clear();
                    base_ = m.index;
                    base_term_ = m.log_term;
                    records_.push_back({Record::Base, base_, base_term_, {}});
                }
                incoming_ = {0, 0, {}};
                r.ok = true;
                return send(std::move(r));
            }
        }
        r.round = incoming_.data.size();
        send(std::move(r));
    }

    void on_reply(const Message& m) {
        int p = m.from;
        heard_[p] = clock_;
        if (m.type == Message::SnapshotReply) {
            Transfer& t = sending_[p];
            if (!t.snapshot || t.snapshot->index != m.index) return;
            if (m.ok) {
                match_[p] = std::max(match_[p], m.index);
                next_[p] = std::max(next_[p], m.index + 1);
                t = {};
                advance_commit();
            } else {
                t.offset = std::min((size_t)m.round, t.snapshot->data.size());
                t.sent = 0;
            }
            return;
        }
        seen_round_[p] = std::max(seen_round_[p], m.round);
        if (m.ok) {
            match_[p] = std::max(match_[p], std::min(m.index, last()));
            next_[p] = std::max(next_[p], match_[p] + 1);
            probing_[p] = asked_[p] = false;
            advance_commit();
        } else if (m.log_term > match_[p] && (probing_[p] ? m.log_term == next_[p] - 1 : m.log_term < next_[p])) {
            // Otherwise it answers an old attempt.
            next_[p] = std::max(match_[p], std::min(m.index, m.log_term - 1)) + 1;
            probing_[p] = true;
            asked_[p] = false;
        }
    }

    void advance_commit() {
        std::vector<Index> sorted = match_;
        std::sort(sorted.rbegin(), sorted.rend());
        Index agreed = sorted[o_.nodes / 2];
        if (agreed > commit_ && (term_at(agreed) == term_ || o_.bug == RaftOptions::CommitOldTerm)) commit_ = agreed;
    }
};

}  // namespace quasar
