# QUASAR

A distributed key-value database written from scratch in C++20: Raft consensus, a log-structured storage engine that tunes itself, and a simulator that tries to break them.

**[Try to break it in your browser](https://khushiatgithub.github.io/quasar/)**: kill servers, cut the network, and watch whether it ever loses a saved write. The page runs the real C++ code, compiled to WebAssembly.

![Five servers in a ring, exchanging messages, with controls to kill the leader or cut it off](docs/demo.png)

There are no libraries for the hard parts: consensus, storage, networking and testing are all in `src/` and `tests/`.

## What it does

- **Survives failures.** Three nodes keep working with one down, five with two. A write is confirmed only after a majority has it on disk.
- **Never shows old data.** Reads are linearizable, without writing to the log.
- **Speaks the Redis protocol**: `GET`, `SET`, `DEL`, `RANGE` (ordered scan), `INFO`, `PING`.
- **Tunes itself.** Each node measures its workload and picks its own memory split and number of storage levels.

## Results

Three nodes on one laptop (Intel i5-1334U, Windows 11), each syncing to the same SSD. Run `python benchmark.py`.

| | |
|---|---|
| Leader killed 10 times under load | writes paused 0.82 s (median), 1.50 s (longest) |
| Acknowledged writes lost | 0 of 5,011 |
| One write at a time | about 5 to 6 ms (median) |
| Four clients sending batches of 250 | about 26,000 writes per second |

One computer has no real network between nodes, so expect other numbers on separate machines.

### Self-tuning

`build/tuning` compares it with all 56 fixed settings. The numbers are milliseconds of disk time per 1,000 operations, lower is better, *modelled* from the blocks read and written (80 µs per random read, 4 µs per sequential block). They include the time spent before the tuner reacts.

| Workload | Self-tuned | Default setting | Best fixed setting | Worst fixed setting |
|---|---:|---:|---:|---:|
| Mostly writes | 5.51 | 5.51 | 4.81 | 38.20 |
| Mixed | 27.69 | 27.69 | 26.91 | 43.98 |
| Mostly reads, popular keys | 33.07 | 33.07 | 32.55 | 36.78 |
| Scans and writes | 37.43 | 65.59 | 28.11 | 99.54 |
| Changing between them | 28.83 | 35.99 | 27.10 | 53.64 |

It cut disk time by 43% for scans and 20% for the changing workload. It never beat the best fixed setting, which you would have to know in advance, and it left the other three alone because the predicted gain was under 10%.

## How it is tested

Distributed bugs depend on rare timing, so the tests control time. `src/sim.hpp` runs a whole cluster in one thread with a fake clock, network and disk. Every run comes from a seed, so a failure can be replayed exactly.

| Test | What it does |
|---|---|
| `build/chaos` | 300 clusters, each with 20 simulated seconds of crashes (also halfway through disk writes), torn files, network cuts, and lost, repeated and reordered messages. Checks that clients saw a linearizable history, that all copies are identical, and that the cluster recovers. |
| `build/fuzz` | 5,000 runs of consensus alone against an adversary that picks which message arrives next. |
| `build/store` | 200 storage engines compared with a plain map, with crashes. |
| `tests/test_server.py` | Real processes over TCP: killing leaders, killing everything, catching up, malformed input. |

A test that never fails proves little, so five classic mistakes can be switched on: voting twice, committing an entry from an older term, serving reads without checking leadership, keeping conflicting entries, and skipping the disk sync. The test suite requires each to be caught. Committing an older term's entry fails in only 3 of 5,000 fuzz runs, and the realistic simulator missed it entirely, which is why the fuzzer exists.

## How it works

```
client ── Redis protocol ──> leader ── log entries ──> followers
                               │  sync to disk, then confirm
                               v
                   in-memory table ──> sorted files, merged in the background
```

- `raft.hpp` is a pure state machine with no files, sockets or clock. It has pre-vote, leader step-down, pipelining, fast log repair and chunked snapshots.
- `store.hpp` has no write-ahead log. The Raft log already is one, so each write is synced once instead of twice.
- `node.hpp` joins them. Each step saves, then applies, then sends, so nothing leaves a node before it is on disk.
- `server.cpp` is one thread. Merging runs in small slices between requests. The busier it gets, the more writes share each disk sync.
- `tuner.hpp` tracks which blocks a cache of any size would have held, predicts the disk time of every setting, and switches only for a gain of more than 10%.

## Run it

You need a C++20 compiler and `make`. On Windows, use MSYS2 and `mingw32-make`.

```bash
make -j4
nodes=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
build/quasar --id 0 --nodes $nodes --data data/0 &
build/quasar --id 1 --nodes $nodes --data data/1 &
build/quasar --id 2 --nodes $nodes --data data/2 &
redis-cli -c -p 7001 set greeting hello
```

Tests: `pip install pytest`, then `python -m pytest tests`. Demo: `python build_wasm.py` (needs [Emscripten](https://emscripten.org)), then `npm install && npm run dev` in `web/`.

## Limits

- No passwords or encryption: run it only on a network you trust.
- The set of nodes is fixed at the start.
- All data is one Raft group, so adding nodes adds safety, not write speed.
- A write whose leader dies may answer `UNKNOWN`: it may or may not have happened. Repeating a `SET` is safe.
- Each level is a single file, so a large merge briefly needs as much free disk space as the data it merges.
- Values are limited to 1 MB.
