import socket
import threading
import time

import pytest

from cluster import Client, Cluster, Connection, Lost


@pytest.fixture
def cluster(tmp_path):
    with Cluster(tmp_path, extra=["--memory", "1"]) as c:
        yield c


def test_commands(cluster):
    c = Client(cluster)
    assert c.ask("GET", "a") is None
    assert c.ask("SET", "a", "1") == "OK"
    assert c.ask("GET", "a") == b"1"
    odd = b"\r\n\x00$5\xff" * 100
    assert c.ask("SET", b"odd \r\n key", odd) == "OK"
    assert c.ask("GET", b"odd \r\n key") == odd
    assert c.ask("SET", "empty", "") == "OK"
    assert c.ask("GET", "empty") == b""
    assert c.ask("DEL", "a") == 1
    assert c.ask("GET", "a") is None
    for i in range(5):
        c.ask("SET", f"r{i}", i)
    assert c.ask("RANGE", "r1", 3) == [b"r1", b"1", b"r2", b"2", b"r3", b"3"]


def test_only_the_leader_answers(cluster):
    leader = cluster.leader()
    other = (leader + 1) % 3
    with pytest.raises(Lost, match=f"MOVED 0 127.0.0.1:{cluster.ports[leader]}"):
        Connection(cluster.ports[other]).ask("GET", "a")


def test_answers_keep_their_order(cluster):
    c = Connection(cluster.ports[cluster.leader()])
    commands, expected = [], []
    for i in range(500):
        commands += [("SET", "k", i), ("PING",), ("GET", "k")]
        expected += ["OK", "PONG", str(i).encode()]
    c.send(*commands)
    assert [c.read() for _ in commands] == expected


@pytest.mark.parametrize("junk", [b"*1\r\n$99999999999\r\n", b"*-1\r\n", b"*2\r\n+x\r\n", b"*999999\r\n",
                                  b"QUASAR\x01\x01\xff\xff\xff\xff", b"QUASAR\x01\x01\x05\x00\x00\x00hello", b"x" * 200000],
                         ids=["huge", "negative", "type", "count", "huge-message", "bad-message", "endless"])
def test_junk_does_no_harm(cluster, junk):
    leader = cluster.leader()
    s = socket.create_connection(("127.0.0.1", cluster.ports[leader]), 2)
    try:
        s.sendall(junk)
        while s.recv(4096):
            pass
    except (ConnectionError, TimeoutError):
        pass
    s.close()
    assert Client(cluster).ask("SET", "still", "fine") == "OK"
    assert cluster.processes[leader].poll() is None


def test_everything_survives_killing_all_nodes(cluster):
    c = Client(cluster)
    for i in range(300):
        c.ask("SET", f"k{i}", "v" * 1000 + str(i))
    for i in range(3):
        cluster.kill(i)
    for i in range(3):
        cluster.start(i)
    c = Client(cluster)
    assert all(c.ask("GET", f"k{i}") == b"v" * 1000 + str(i).encode() for i in range(300))


def test_a_node_that_was_away_catches_up(cluster):
    away = (cluster.leader() + 1) % 3
    cluster.kill(away)
    c = Connection(cluster.ports[cluster.leader()], 20)
    for start in range(0, 20000, 500):
        c.send(*[("SET", f"k{i}", "v" * 100) for i in range(start, start + 500)])
        assert all(c.read() == "OK" for _ in range(500))
    cluster.start(away)
    target = int(cluster.info(cluster.leader())["committed"])
    end = time.monotonic() + 15
    while time.monotonic() < end:
        try:
            if int(cluster.info(away)["applied"]) >= target:
                break
        except Lost:
            pass
        time.sleep(0.05)
    else:
        pytest.fail("it did not catch up")
    # It holds the data itself: it can now form a majority without the node that had it.
    cluster.kill(cluster.leader())
    assert Client(cluster).ask("GET", "k19999") == b"v" * 100


def test_no_acknowledged_write_is_lost_when_leaders_die(cluster):
    acknowledged, stop = [{} for _ in range(8)], threading.Event()

    def write(w):
        c, n = Client(cluster), 0
        while not stop.is_set():
            n += 1
            if c.ask("SET", f"w{w}-{n}", n) == "OK":
                acknowledged[w][n] = True

    threads = [threading.Thread(target=write, args=(w,)) for w in range(8)]
    for t in threads:
        t.start()
    for _ in range(4):
        time.sleep(0.5)
        leader = cluster.leader()
        cluster.kill(leader)
        cluster.leader()
        cluster.start(leader)
    stop.set()
    for t in threads:
        t.join()
    c = Client(cluster)
    assert sum(map(len, acknowledged)) > 200
    for w, mine in enumerate(acknowledged):
        for n in mine:
            assert c.ask("GET", f"w{w}-{n}") == str(n).encode()
