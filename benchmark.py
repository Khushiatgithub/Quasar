"""Measures a real three-node cluster on this computer: how long it stops when the leader is killed,
and how fast it writes. Every node syncs every write to disk before it is acknowledged."""
import statistics
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent / "tests"))
from cluster import Client, Cluster, Connection  # noqa: E402


def failover(folder, kills=10):
    """The longest time without a completed write around each kill, and the writes lost."""
    with Cluster(folder) as cluster:
        done, stop = [], threading.Event()

        def write():
            client, n = Client(cluster), 0
            while not stop.is_set():
                n += 1
                client.ask("SET", f"key{n}", n)
                done.append((time.perf_counter(), n))

        cluster.leader()
        thread = threading.Thread(target=write)
        thread.start()
        gaps = []
        for _ in range(kills):
            time.sleep(1)
            leader = cluster.leader()
            killed = time.perf_counter()
            cluster.kill(leader)
            time.sleep(2.5)
            times = [t for t, _ in done]
            after = next(i for i, t in enumerate(times) if t > killed + 0.02)
            gaps.append(times[after] - times[after - 1])
            cluster.start(leader)
        stop.set()
        thread.join()
        client = Client(cluster)
        lost = sum(client.ask("GET", f"key{n}") != str(n).encode() for _, n in done)
        return gaps, len(done), lost


def throughput(folder, connections=4, batch=250, seconds=5):
    with Cluster(folder) as cluster:
        port = cluster.ports[cluster.leader()]
        one, latencies = Connection(port), []
        end = time.perf_counter() + 3
        while time.perf_counter() < end:
            start = time.perf_counter()
            one.ask("SET", f"a{len(latencies)}", "v" * 100)
            latencies.append((time.perf_counter() - start) * 1000)

        counts = [0] * connections

        def load(w):
            c, n = Connection(port, 10), 0
            end = time.perf_counter() + seconds
            while time.perf_counter() < end:
                c.send(*[("SET", f"b{w}-{n + i}", "v" * 100) for i in range(batch)])
                for _ in range(batch):
                    c.read()
                n += batch
            counts[w] = n

        threads = [threading.Thread(target=load, args=(w,)) for w in range(connections)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        latencies.sort()
        return latencies, sum(counts) / seconds


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
        gaps, writes, lost = failover(Path(a))
        print(f"leader killed {len(gaps)} times: writes stopped for {statistics.median(gaps):.2f} s (median), "
              f"{max(gaps):.2f} s (longest); {writes} acknowledged writes, {lost} lost")
        latencies, rate = throughput(Path(b))
        print(f"one client, one write at a time: {statistics.median(latencies):.1f} ms (median), "
              f"{latencies[int(len(latencies) * 0.99)]:.1f} ms (99th percentile)")
        print(f"4 clients sending batches of 250: {rate:,.0f} writes per second")
