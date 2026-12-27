// The storage engine against a plain std::map: random operations, settings, reopening and crashes.
#include <atomic>
#include <cstdio>
#include <mutex>
#include <thread>
#include "sim.hpp"
using namespace quasar;

static void run(uint64_t seed) {
    std::mt19937_64 random(seed);
    auto pick = [&](uint64_t n) { return random() % n; };
    auto need = [&](bool ok, const char* what) { if (!ok) throw std::logic_error(what); };
    using Model = std::map<std::string, std::string>;
    SimDisk disk;
    StoreOptions o{(4u << 10) << pick(4), 0.5, 1 + (int)pick(5)};
    auto store = std::make_unique<Store>(disk, o);
    Model model, saved;  // `saved` is what a crash must bring back
    uint64_t index = 0;
    for (int step = 0; step < 6000; step++) {
        std::string key = "k" + std::to_string(pick(pick(2) ? 30 : 1500));
        try {
            switch (uint64_t what = pick(100)) {
                default: {
                    index++;
                    if (what < 12) store->put(key, std::nullopt), model.erase(key);
                    else {
                        std::string value(pick(what == 13 ? 9000 : 90), (char)('a' + pick(26)));
                        store->put(key, value), model[key] = value;
                    }
                    if (store->wants_flush()) {
                        while (store->overloaded()) store->merge_some(3000);  // as the node does
                        store->flush(index, 1);
                        saved = model;
                    }
                    break;
                }
                case 50: case 51: case 52: case 53: case 54: case 55: case 56: case 57: case 58: case 59: {
                    auto got = store->get(key);
                    auto it = model.find(key);
                    need(got.has_value() == (it != model.end()) && (!got || *got == it->second), "get is wrong");
                    break;
                }
                case 60: case 61: case 62: {
                    auto got = store->scan(key, 20);
                    auto it = model.lower_bound(key);
                    for (auto& g : got) {
                        need(it != model.end() && g.key == it->first && *g.value == it->second, "scan is wrong");
                        ++it;
                    }
                    need(got.size() == 20 || it == model.end(), "scan stopped early");
                    break;
                }
                case 63: case 64: case 65: case 66: case 67: case 68: case 69: store->merge_some(3000); break;
                case 70: if (pick(4) == 0) store->merge_all(); break;
                case 71: store->configure((1 + pick(7)) / 8.0, 1 + (int)pick(8)); break;
                case 72: if (pick(10) == 0) disk.fuse = 1 + pick(30); break;
                case 73:
                    if (pick(20) == 0) {
                        std::string all = store->dump();
                        store->replace_all(all, index, 1);
                        saved = model;
                    } else if (pick(10) == 0) {
                        throw SimCrash{};
                    }
            }
        } catch (const SimCrash&) {
            // The operation that was interrupted either happened completely or not at all.
            store.reset();
            disk.crash(random);
            store = std::make_unique<Store>(disk, o);
            Model now;
            std::string all = store->dump();
            for (Reader r(all); !r.done();) {
                std::string k(r.text());
                now[k] = r.text();
            }
            need(now == saved || now == model, "a crash lost or changed data");
            model = saved = now;
            size_t files = 0;
            for (auto& f : disk.list()) files += f.rfind("table-", 0) == 0;
            need(files == store->run_count(), "a crash left unused files behind");
        }
    }
}

int main(int argc, char** argv) {
    uint64_t count = argc > 1 ? std::stoull(argv[1]) : 300;
    std::atomic<uint64_t> next{1}, failed{0};
    std::mutex print;
    std::vector<std::thread> threads;
    for (unsigned t = 0; t < std::max(1u, std::thread::hardware_concurrency() / 2); t++)
        threads.emplace_back([&] {
            for (uint64_t seed; (seed = next++) <= count;) try {
                run(seed);
            } catch (const std::exception& e) {
                std::lock_guard<std::mutex> hold(print);
                if (failed++ < 5) printf("seed %llu: %s\n", (unsigned long long)seed, e.what());
            }
        });
    for (auto& t : threads) t.join();
    printf("%llu stores, %llu failed\n", (unsigned long long)count, (unsigned long long)failed.load());
    return failed > 0;
}
