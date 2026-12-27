// quasar --id N --nodes host:port,host:port,... --data FOLDER [--memory MB] [--levels N] [--write-share F] [--fixed]
//
// One thread runs everything. Each turn of the loop reads whatever has arrived, saves it to disk with
// a single sync, then answers. The busier it gets, the more requests share each sync.
#include <chrono>
#include <iostream>
#include <memory>
#include <sstream>
#include "net.hpp"
#include "node.hpp"
#include "tuner.hpp"

using namespace quasar;

constexpr size_t MAX_VALUE = 1 << 20, MAX_FRAME = 64 << 20, MAX_WAITING = 64 << 20;
constexpr int TICK_MS = 10;

struct Bad : std::runtime_error {
    using std::runtime_error::runtime_error;
};

// Reads one command in the Redis protocol. Returns false if it has not fully arrived yet.
static bool read_command(std::string_view in, size_t& at, std::vector<std::string>& words) {
    size_t i = at;
    words.clear();
    auto line = [&](std::string_view& out) {
        size_t end = in.find("\r\n", i);
        if (end == std::string_view::npos) {
            if (in.size() - i > 65536) throw Bad("line too long");
            return false;
        }
        out = in.substr(i, end - i);
        i = end + 2;
        return true;
    };
    auto number = [](std::string_view s, size_t limit) {
        size_t n = 0;
        if (s.empty() || s.size() > 9) throw Bad("bad length");
        for (char c : s) {
            if (c < '0' || c > '9') throw Bad("bad length");
            n = n * 10 + (c - '0');
        }
        if (n > limit) throw Bad("too long");
        return n;
    };
    std::string_view s;
    if (i >= in.size() || !line(s)) return false;
    if (s.empty() || s[0] != '*') {  // typed by hand
        std::istringstream typed{std::string(s)};
        for (std::string w; typed >> w;) words.push_back(w);
    } else {
        for (size_t n = number(s.substr(1), 64); n > 0; n--) {
            if (!line(s)) return false;
            if (s.empty() || s[0] != '$') throw Bad("expected a string");
            size_t length = number(s.substr(1), MAX_VALUE);
            if (in.size() - i < length + 2) return false;
            words.emplace_back(in.substr(i, length));
            i += length + 2;
        }
    }
    at = i;
    return true;
}

static std::string bulk(const std::string& s) { return "$" + std::to_string(s.size()) + "\r\n" + s + "\r\n"; }

class Server {
public:
    Server(int id, std::vector<net::Address> nodes, const std::string& folder, NodeOptions o, bool tune)
        : id_(id), addresses_(std::move(nodes)), disk_(folder), node_(disk_, o), tuner_(node_.store), tune_(tune),
          links_(addresses_.size()), listener_(net::listen(addresses_[id])) {
        node_.send = [this](Message m) { post(std::move(m)); };
    }

    void run() {
        auto next = Clock::now();
        std::vector<pollfd> polls;
        std::vector<uint64_t> owners;
        bool resumed = false;
        while (true) {
            polls.assign(1, {listener_, POLLIN, 0});
            owners.assign(1, 0);
            for (auto& [key, c] : connections_) {
                polls.push_back({c.socket, (short)(POLLIN | (c.out.size() > c.sent ? POLLOUT : 0)), 0});
                owners.push_back(key);
            }
            auto left = std::chrono::ceil<std::chrono::milliseconds>(next - Clock::now()).count();
            net::poll(polls.data(), polls.size(), resumed || node_.store.wants_merge() ? 0 : (int)std::max<long long>(left, 0));
            if (polls[0].revents) accept();
            for (size_t i = 1; i < polls.size(); i++)
                if (polls[i].revents) read(owners[i], polls[i].revents);
            if (Clock::now() >= next) {
                next = std::max(next + std::chrono::milliseconds(TICK_MS), Clock::now());
                connect_peers();
                node_.raft.tick();
                if (tune_) tuner_.consider();
            }
            node_.work();
            resumed = false;
            for (auto& [key, c] : connections_)
                if (c.held && !c.unfinished && !c.closing) handle(key, c), resumed = true;
            for (auto it = connections_.begin(); it != connections_.end();)
                it = write(it->second) ? std::next(it) : drop(it);
        }
    }

private:
    using Clock = std::chrono::steady_clock;
    struct Reply { bool ready = false; std::string text; };
    struct Connection {
        net::Socket socket = net::NONE;
        enum { New, User, FromPeer, ToPeer } kind = New;
        int peer = -1;
        std::string in, out;
        size_t sent = 0;
        uint64_t first = 0;          // number of the oldest waiting reply
        std::deque<Reply> replies;   // in the order asked
        // Commands of one connection must seem to run in order. Reads and writes take different paths
        // through the cluster, so one kind waits until the other has finished.
        int unfinished = 0;
        bool writing = false, held = false;  // held: `in` has a command that must wait
        bool closing = false;
    };
    int id_;
    std::vector<net::Address> addresses_;
    RealDisk disk_;
    Node node_;
    Tuner tuner_;
    bool tune_;
    std::vector<uint64_t> links_;  // connection used to send to each peer; 0 if none
    net::Socket listener_;
    std::map<uint64_t, Connection> connections_;
    uint64_t next_key_ = 1;

    static std::string greeting(int id) { return std::string("QUASAR\x01") + (char)id; }

    std::map<uint64_t, Connection>::iterator drop(std::map<uint64_t, Connection>::iterator it) {
        for (auto& l : links_) if (l == it->first) l = 0;
        net::close(it->second.socket);
        return connections_.erase(it);
    }
    uint64_t add(net::Socket s) {
        connections_[next_key_].socket = s;
        return next_key_++;
    }
    void accept() {
        for (net::Socket s; (s = ::accept(listener_, nullptr, nullptr)) != net::NONE;) {
            if (connections_.size() >= 1000) { net::close(s); continue; }
            net::prepare(s);
            add(s);
        }
    }
    void connect_peers() {
        for (int p = 0; p < (int)addresses_.size(); p++) {
            if (p == id_ || links_[p]) continue;
            net::Socket s = net::connect(addresses_[p]);
            if (s == net::NONE) continue;
            links_[p] = add(s);
            Connection& c = connections_[links_[p]];
            c.kind = Connection::ToPeer;
            c.out = greeting(id_);
        }
    }
    void post(Message m) {
        auto it = connections_.find(links_[m.to]);
        if (it == connections_.end() || it->second.out.size() > MAX_WAITING) return;  // Raft will send it again
        std::string body = m.encode();
        Writer w;
        w.u32((uint32_t)body.size());
        it->second.out += w.out + body;
    }

    void read(uint64_t key, short events) {
        Connection& c = connections_.at(key);
        if (events & (POLLERR | POLLNVAL)) { c.closing = true; return; }
        if (!(events & (POLLIN | POLLHUP))) return;
        for (int n = 1, rounds = 0; n > 0 && rounds < 16; rounds++) {
            n = net::receive(c.socket, c.in);
            if (n < 0) { c.closing = true; return; }
        }
        handle(key, c);
    }
    void handle(uint64_t key, Connection& c) {
        try {
            if (c.kind == Connection::New) {
                std::string hello = greeting(0).substr(0, 7);
                if (c.in.size() < 8 && hello.compare(0, c.in.size(), c.in, 0, 7) == 0) return;
                if (c.in.compare(0, 7, hello) == 0) {
                    c.kind = Connection::FromPeer;
                    c.peer = c.in[7];
                    c.in.erase(0, 8);
                } else {
                    c.kind = Connection::User;
                }
            }
            if (c.kind == Connection::FromPeer) read_messages(c);
            else if (c.kind == Connection::User) read_commands(key, c);
        } catch (const Corrupt&) {
            c.closing = true;
        } catch (const Bad& e) {
            c.replies.push_back({true, std::string("-ERR ") + e.what() + "\r\n"});
            settle(c);
            write(c);
            c.closing = true;
        }
    }
    void read_messages(Connection& c) {
        size_t at = 0;
        while (c.in.size() - at >= 4) {
            uint32_t length = Reader(std::string_view(c.in).substr(at)).u32();
            if (length > MAX_FRAME) throw Corrupt("message too long");
            if (c.in.size() - at - 4 < length) break;
            Message m = Message::decode(std::string_view(c.in).substr(at + 4, length));
            at += 4 + length;
            if (m.from == c.peer && m.to == id_) node_.receive(std::move(m));
        }
        c.in.erase(0, at);
    }
    void read_commands(uint64_t key, Connection& c) {
        size_t at = 0;
        std::vector<std::string> words;
        c.held = false;
        for (size_t next = 0; read_command(c.in, next, words); at = next) {
            if (words.empty()) continue;
            for (char& ch : words[0]) ch = (char)toupper((unsigned char)ch);
            bool write = words[0] == "SET" || words[0] == "DEL", read = words[0] == "GET" || words[0] == "RANGE";
            if (c.unfinished && (c.unfinished >= 10000 || (write && !c.writing) || (read && c.writing))) {
                c.held = true;
                break;
            }
            if (write || read) c.writing = write;
            execute(key, c, words);
        }
        c.in.erase(0, at);
        settle(c);
    }

    void execute(uint64_t key, Connection& c, std::vector<std::string>& w) {
        const std::string& name = w[0];
        uint64_t slot = c.first + c.replies.size();
        c.replies.emplace_back();
        auto now = [&](std::string text) { c.replies.back() = {true, std::move(text)}; };
        auto later = [this, key, slot, &c](auto format) {
            c.unfinished++;
            return [this, key, slot, format](Answer a) {
                auto it = connections_.find(key);
                if (it == connections_.end()) return;
                Connection& c = it->second;
                c.unfinished--;
                c.replies[slot - c.first] = {true, a.status == Answer::Ok ? format(a) : problem(a)};
                settle(c);
            };
        };
        if (name == "GET" && w.size() == 2)
            node_.submit({Command::Get, w[1], {}, 0}, later([](Answer& a) { return a.value ? bulk(*a.value) : std::string("$-1\r\n"); }));
        else if (name == "SET" && w.size() == 3)
            node_.submit({Command::Set, w[1], w[2], 0}, later([](Answer&) { return std::string("+OK\r\n"); }));
        else if (name == "DEL" && w.size() == 2)
            node_.submit({Command::Delete, w[1], {}, 0}, later([](Answer&) { return std::string(":1\r\n"); }));
        else if (name == "RANGE" && w.size() == 3) {
            uint32_t limit = (uint32_t)std::min(10000, std::max(0, atoi(w[2].c_str())));
            node_.submit({Command::Scan, w[1], {}, limit}, later([](Answer& a) {
                std::string out = "*" + std::to_string(a.items.size() * 2) + "\r\n";
                for (auto& i : a.items) out += bulk(i.key) + bulk(*i.value);
                return out;
            }));
        } else if (name == "PING") now("+PONG\r\n");
        else if (name == "INFO") now(bulk(info()));
        else if (name == "COMMAND" || name == "CONFIG") now("*0\r\n");  // asked by redis-cli when it starts
        else now("-ERR use GET key, SET key value, DEL key, RANGE first-key count, INFO or PING\r\n");
    }
    std::string problem(const Answer& a) const {
        if (a.status == Answer::Unknown) return "-UNKNOWN the leader changed; this write may or may not have happened\r\n";
        int l = node_.raft.leader();
        if (l < 0 || l == id_) return "-CLUSTERDOWN no leader at the moment, try again\r\n";
        return "-MOVED 0 " + addresses_[l].text() + "\r\n";
    }
    std::string info() const {
        static const char* roles[] = {"follower", "candidate", "leader"};
        const StoreStats& s = node_.store.stats;
        std::ostringstream o;
        o << "id:" << id_ << "\r\nrole:" << roles[node_.raft.role()] << "\r\nleader:" << node_.raft.leader()
          << "\r\nterm:" << node_.raft.term() << "\r\ncommitted:" << node_.raft.commit() << "\r\napplied:" << node_.applied_index()
          << "\r\nfile_bytes:" << node_.store.file_bytes() << "\r\nruns:" << node_.store.run_count()
          << "\r\nlevels:" << node_.store.options().levels << "\r\nwrite_share:" << node_.store.options().write_share
          << "\r\nretuned:" << tuner_.changes << "\r\nblock_reads:" << s.block_reads << "\r\ncache_hits:" << s.cache_hits
          << "\r\ntable_bytes_written:" << s.table_bytes << "\r\n";
        return o.str();
    }

    void settle(Connection& c) {
        while (!c.replies.empty() && c.replies.front().ready) {
            c.out += c.replies.front().text;
            c.replies.pop_front();
            c.first++;
        }
    }
    bool write(Connection& c) {
        while (!c.closing && c.sent < c.out.size()) {
            int n = net::send(c.socket, std::string_view(c.out).substr(c.sent));
            if (n < 0) c.closing = true;
            if (n <= 0) break;
            c.sent += n;
        }
        if (c.sent == c.out.size()) c.out.clear(), c.sent = 0;
        else if (c.sent > (1 << 20)) c.out.erase(0, c.sent), c.sent = 0;
        return !c.closing;
    }
};

int main(int argc, char** argv) {
    try {
        std::map<std::string, std::string> a{{"--memory", "32"}, {"--levels", "3"}, {"--write-share", "0.25"}};
        bool tune = true;
        for (int i = 1; i < argc; i++) {
            std::string key = argv[i];
            if (key == "--fixed") tune = false;
            else if (i + 1 < argc) a[key] = argv[++i];
            else throw std::runtime_error("missing value for " + key);
        }
        if (!a.count("--id") || !a.count("--nodes") || !a.count("--data"))
            throw std::runtime_error("usage: quasar --id N --nodes host:port,host:port,... --data FOLDER "
                                     "[--memory MB] [--levels N] [--write-share F] [--fixed]");
        std::vector<net::Address> nodes;
        std::stringstream list(a["--nodes"]);
        for (std::string s; std::getline(list, s, ',');) nodes.push_back(net::Address::parse(s));
        NodeOptions o;
        o.raft.id = std::stoi(a["--id"]);
        o.raft.nodes = (int)nodes.size();
        if (nodes.size() > 9 || o.raft.id < 0 || o.raft.id >= o.raft.nodes) throw std::runtime_error("--id must be the position in --nodes, counting from 0 (at most 9 nodes)");
        o.raft.seed = std::random_device{}() ^ ((uint64_t)std::chrono::steady_clock::now().time_since_epoch().count() << 8) ^ o.raft.id;
        o.raft.election = 50;  // 0.5 to 1 second: shorter, and a slow disk would look like a dead leader
        o.store.memory = (size_t)std::max(1, std::stoi(a["--memory"])) << 20;
        o.store.levels = std::clamp(std::stoi(a["--levels"]), 1, 8);
        o.store.write_share = std::clamp(std::stod(a["--write-share"]), 0.05, 0.95);
        net::start();
        Server server(o.raft.id, nodes, a["--data"], o, tune);
        std::cout << "node " << o.raft.id << " is listening on " << nodes[o.raft.id].text() << std::endl;
        server.run();
    } catch (const std::exception& e) {
        std::cerr << "quasar: " << e.what() << "\n";
        return 1;
    }
}
