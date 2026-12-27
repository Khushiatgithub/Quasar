// The simulator for the web page: real nodes, with a client that writes, reads and checks the answers.
#include <emscripten.h>
#include "sim.hpp"

using namespace quasar;

namespace {

std::string quote(std::string_view s) {
    std::string out = "\"";
    for (unsigned char c : s) {
        char code[8];
        if (c == '"' || c == '\\') out += '\\', out += (char)c;
        else if (c < 32) snprintf(code, sizeof code, "\\u%04x", c), out += code;
        else out += (char)c;
    }
    return out + "\"";
}

class Demo {
public:
    std::string error;

    Demo(int nodes, uint64_t seed) : sim_(options(nodes, seed)) {
        sim_.at(400000, [this] { act(); });
    }

    void advance(int64_t us) {
        if (!error.empty()) return;
        try {
            sim_.run_until(sim_.now + us);
        } catch (const std::exception& e) {
            error = e.what();
        }
    }
    void power(int i, bool on) {
        if (on) sim_.start(i);
        else sim_.crash(i);
    }
    void link(int a, int b, bool cut) { sim_.cut[a][b] = sim_.cut[b][a] = cut; }
    void ask(bool write, std::string text) { mine_.push_back({write, std::move(text)}); }

    std::string state() const {
        std::string s = "{\"now\":" + std::to_string(sim_.now) + ",\"writes\":" + std::to_string(writes_) + ",\"reads\":" +
                        std::to_string(reads_) + ",\"wrong\":" + std::to_string(wrong_) + ",\"waiting\":" +
                        std::to_string(busy_ ? sim_.now - since_ : 0) + ",\"target\":" + std::to_string(target_) +
                        ",\"error\":" + quote(error) + ",\"answer\":" + quote(answer_) + ",\"answers\":" + std::to_string(answers_) + ",\"nodes\":[";
        for (int i = 0; i < sim_.options.nodes; i++) {
            const Node* n = sim_.nodes[i].get();
            if (i) s += ',';
            if (!n) { s += "null"; continue; }
            const Raft& r = n->raft;
            s += "{\"role\":" + std::to_string(r.role()) + ",\"term\":" + std::to_string(r.term()) + ",\"leader\":" + std::to_string(r.leader()) +
                 ",\"commit\":" + std::to_string(r.commit()) + ",\"last\":" + std::to_string(r.last()) + ",\"log\":[";
            Index from = std::max(r.base(), r.last() > SHOWN ? r.last() - SHOWN : 0) + 1;
            for (Index e = from; e <= r.last(); e++)
                s += (e > from ? "," : "") + std::string("[") + std::to_string(e) + "," + std::to_string(r.term_at(e)) + "," + quote(label(r.entry(e))) + "]";
            s += "]}";
        }
        s += "],\"messages\":[";
        bool first = true;
        for (auto& [id, f] : sim_.flights) {
            const Message& m = f.message;
            s += (first ? "[" : ",[") + std::to_string(id) + "," + std::to_string(m.from) + "," + std::to_string(m.to) + "," +
                 std::to_string(kind(m)) + "," + std::to_string(f.sent) + "," + std::to_string(f.due) + "]";
            first = false;
        }
        return s + "]}";
    }

private:
    static constexpr Index SHOWN = 40;
    struct Mine { bool write; std::string text; };
    Sim sim_;
    std::deque<Mine> mine_;  // asked for by the visitor
    std::string answer_;
    int target_ = 0, next_ = 0, answers_ = 0;
    uint64_t writes_ = 0, reads_ = 0, wrong_ = 0, call_ = 0;
    int64_t since_ = 0;
    bool busy_ = false;
    std::map<std::string, std::pair<int, int>> known_;  // key -> last confirmed value, last attempted value

    static SimOptions options(int nodes, uint64_t seed) {
        SimOptions o;
        o.nodes = nodes;
        o.seed = seed;
        o.delay_min = 8000;  // slow enough to see
        o.delay_max = 16000;
        return o;
    }
    static int kind(const Message& m) {  // 0 heartbeat, 1 entries, 2 vote, 3 reply, 4 snapshot
        switch (m.type) {
            case Message::Append: return m.entries.empty() ? 0 : 1;
            case Message::Snapshot: return 4;
            case Message::AppendReply: return 3;
            default: return 2;
        }
    }
    static std::string label(const Entry& e) {
        if (e.data.empty()) return "new leader";
        Reader r(e.data);
        bool set = r.u8() == Command::Set;
        std::string key(r.text()), value(r.text());
        return set ? key + " = " + value : "delete " + key;
    }

    void act() {
        busy_ = true;
        since_ = sim_.now;
        if (!mine_.empty()) {
            Mine m = mine_.front();
            attempt({m.write ? Command::Set : Command::Get, "note", m.text, 0}, [this, m](const Answer& a) {
                mine_.pop_front();
                answer_ = m.write ? "Saved" : a.value ? "Read back: " + *a.value : "Nothing has been saved yet";
                answers_++;
            });
            return;
        }
        std::string key(1, (char)('a' + sim_.random() % 8));
        if (sim_.random() % 4) {
            int value = ++next_;
            known_[key].second = value;
            attempt({Command::Set, key, std::to_string(value), 0}, [this, key, value](const Answer&) {
                known_[key].first = value;
                writes_++;
            });
        } else {
            attempt({Command::Get, key, "", 0}, [this, key](const Answer& a) {
                // The only client: it must see its last confirmed write, or a later attempt.
                int value = a.value ? std::stoi(*a.value) : 0;
                reads_++;
                wrong_ += value < known_[key].first || value > known_[key].second;
            });
        }
    }

    // Repeat until some node answers. Repeating a write is harmless here: it sets the same value.
    void attempt(Command c, std::function<void(const Answer&)> done) {
        uint64_t call = ++call_;
        auto again = [this, c, done, call](int64_t wait, int target) {
            if (call != call_) return;
            ++call_;
            target_ = target;
            sim_.at(sim_.now + wait, [this, c, done] { attempt(c, done); });
        };
        int other = (target_ + 1) % sim_.options.nodes;
        sim_.at(sim_.now + 300000, [again, other] { again(0, other); });
        sim_.submit(target_, c, [this, done, again, other, call](Answer a) {
            if (call != call_) return;
            if (a.status != Answer::Ok) {
                int hint = sim_.nodes[target_] ? sim_.nodes[target_]->raft.leader() : -1;
                return again(20000, hint >= 0 && hint != target_ ? hint : other);
            }
            ++call_;
            busy_ = false;
            done(a);
            sim_.at(sim_.now + 40000, [this] { act(); });
        });
    }
};

std::unique_ptr<Demo> demo;
std::string text;

}  // namespace

extern "C" {
EMSCRIPTEN_KEEPALIVE void demo_start(int nodes, double seed) { demo = std::make_unique<Demo>(nodes, (uint64_t)seed); }
EMSCRIPTEN_KEEPALIVE void demo_advance(double us) { demo->advance((int64_t)us); }
EMSCRIPTEN_KEEPALIVE void demo_power(int node, int on) { demo->power(node, on); }
EMSCRIPTEN_KEEPALIVE void demo_link(int a, int b, int cut) { demo->link(a, b, cut); }
EMSCRIPTEN_KEEPALIVE void demo_ask(int write, const char* value) { demo->ask(write, value); }
EMSCRIPTEN_KEEPALIVE const char* demo_state() { return (text = demo->state()).c_str(); }
}
