import os, sys, signal, random, hashlib, threading, time, array
import subprocess
import multiprocessing as mp
import shmipc

def fresh(name, cap=1 << 16):
    shmipc.unlink(name); assert shmipc.create(name, cap)
    return name

def expect(exc, fn):
    try: fn()
    except exc: return
    raise AssertionError(f"expected {exc.__name__}")

def stress_producer(name, n):
    rnd = random.Random(7)
    with shmipc.Channel(name, "producer") as tx:
        for i in range(n):
            size = rnd.choice([0, 1, 15, 16, 17, rnd.randrange(5000), rnd.randrange(65000)])
            data = rnd.randbytes(size)
            if i % 2: tx.send(data, tag=i, timeout=10)
            else:
                with tx.reserve(size, tag=i, timeout=10) as f: memoryview(f)[:] = data

def test_stress():
    name = fresh("t.stress"); n = 20000
    rx = shmipc.Channel(name, "consumer")
    p = mp.Process(target=stress_producer, args=(name, n)); p.start()
    rnd = random.Random(7)
    for i in range(n):
        size = rnd.choice([0, 1, 15, 16, 17, rnd.randrange(5000), rnd.randrange(65000)])
        data = rnd.randbytes(size)
        with rx.recv(timeout=10) as f:
            assert f.tag == i and bytes(f) == data, i
    p.join(); assert p.exitcode == 0
    expect(shmipc.PeerClosed, lambda: rx.recv(timeout=1))

def test_safety():
    name = fresh("t.safe")
    tx = shmipc.Channel(name, "producer"); rx = shmipc.Channel(name, "consumer")
    expect(RuntimeError, lambda: shmipc.Channel(name, "producer"))
    expect(TimeoutError, lambda: rx.recv(timeout=0.05))
    expect(ValueError, lambda: tx.reserve(1 << 20))
    tx.send(b"abc")
    f = rx.recv(); v = memoryview(f); assert v.readonly and v.tobytes() == b"abc"
    expect(BufferError, f.release); expect(BufferError, rx.close)
    del v; f.release(); expect(BufferError, lambda: memoryview(f))
    # exception inside the block -> nothing gets committed
    try:
        with tx.reserve(10): raise KeyError
    except KeyError: pass
    expect(TimeoutError, lambda: rx.recv(timeout=0))
    # backpressure
    big = bytes(40000); tx.send(big)
    expect(TimeoutError, lambda: tx.send(big, timeout=0.05))
    tx.close(); rx.close()
    expect(RuntimeError, lambda: rx.recv())

def doomed(name):
    tx = shmipc.Channel(name, "producer")
    tx.send(b"committed")
    f = tx.reserve(100)          # reserved, never committed
    os.kill(os.getpid(), signal.SIGKILL)

def test_crash():
    name = fresh("t.crash"); rx = shmipc.Channel(name, "consumer")
    p = mp.Process(target=doomed, args=(name,)); p.start(); p.join()
    with rx.recv(timeout=2) as f: assert bytes(f) == b"committed"
    t = time.time(); expect(shmipc.PeerClosed, lambda: rx.recv(timeout=5)); assert time.time() - t < 1
    tx = shmipc.Channel(name, "producer"); tx.send(b"restarted")  # a new producer can take over
    with rx.recv(timeout=1) as f: assert bytes(f) == b"restarted"

def test_reopen():
    name = fresh("t.re")
    with shmipc.Channel(name, "producer") as tx: tx.send(b"old")
    with shmipc.Channel(name, "consumer") as rx:
        with rx.recv(timeout=1) as f: assert bytes(f) == b"old"
        # old producer is long gone: wait for a new one, don't report closed
        expect(TimeoutError, lambda: rx.recv(timeout=0.2))
        tx = shmipc.Channel(name, "producer"); tx.close()
        expect(shmipc.PeerClosed, lambda: rx.recv(timeout=1))
    shmipc.unlink(name)

def mp_producer(name, pid, n):
    with shmipc.Channel(name, "shared_producer") as tx:
        for i in range(n):
            body = bytes([pid]) * (1 + (i * 131 + pid) % 9000)
            tx.send(i.to_bytes(4, "little") + body, tag=pid, timeout=20)

def test_multi_producer():
    name = fresh("t.mp", 1 << 14)          # tiny ring on purpose: lots of backpressure and wraparound
    rx = shmipc.Channel(name, "consumer"); n, k = 1500, 4
    ps = [mp.Process(target=mp_producer, args=(name, p, n)) for p in range(k)]
    for p in ps: p.start()
    nxt = [0] * k
    for _ in range(n * k):
        with rx.recv(timeout=20) as f: d, pid = bytes(f), f.tag
        i = int.from_bytes(d[:4], "little")
        assert i == nxt[pid] and d[4:] == bytes([pid]) * (1 + (i * 131 + pid) % 9000)
        nxt[pid] += 1
    for p in ps: p.join(); assert p.exitcode == 0
    expect(shmipc.PeerClosed, lambda: rx.recv(timeout=2))
    rx.close(); shmipc.unlink(name)

def die_holding_lock(name):
    tx = shmipc.Channel(name, "shared_producer")
    f = tx.reserve(100)
    os.kill(os.getpid(), signal.SIGKILL)

def test_multi_producer_crash():
    name = fresh("t.mpc"); rx = shmipc.Channel(name, "consumer")
    with shmipc.Channel(name, "shared_producer") as tx:
        p = mp.Process(target=die_holding_lock, args=(name,)); p.start(); p.join()
        tx.send(b"survivor", timeout=2)          # the dead process must have let go of the write lock
        with rx.recv(timeout=2) as f: assert bytes(f) == b"survivor"
        other = shmipc.Channel(name, "shared_producer")
        held = tx.reserve(8)
        expect(TimeoutError, lambda: other.send(b"x", timeout=0.05))
        held.commit(0); other.send(b"x", timeout=1)
        expect(RuntimeError, lambda: shmipc.Channel(name, "producer"))
        del held; other.close()
    rx.close(); shmipc.unlink(name)

def test_fork_guard():
    name = fresh("t.fork"); tx = shmipc.Channel(name, "producer")
    pid = os.fork()
    if pid == 0:
        try: tx.send(b"bad")
        except RuntimeError: tx.close(); os._exit(0)
        os._exit(1)
    assert os.waitpid(pid, 0)[1] == 0
    assert shmipc.stat(name)["producer_alive"]    # child's close() must not affect the parent
    tx.close(); shmipc.unlink(name)

def test_numpy():
    try: import numpy as np
    except ImportError: print("SKIP numpy"); return
    name = fresh("t.np", 1 << 20)
    with shmipc.Channel(name, "producer") as tx, shmipc.Channel(name, "consumer") as rx:
        for a in (np.arange(1000, dtype="<f4").reshape(10, 100), np.zeros((0, 3)),
                  np.array(5), np.arange(24).reshape(2, 3, 4).T):
            shmipc.send_array(tx, a, tag=3)
            with shmipc.recv_array(rx, timeout=1) as (b, tag):
                assert tag == 3 and b.dtype == a.dtype and np.array_equal(a, b)
                assert not b.flags.writeable
                del b
    shmipc.unlink(name)

def test_c_api():
    exe = os.environ.get("SHMIPC_C_TEST")
    if not exe: return
    name = fresh("t.c"); rx = shmipc.Channel(name, "consumer")
    assert subprocess.call([exe, name]) == 0
    for i in range(1000):
        with rx.recv(timeout=2) as f: assert f.tag == i and bytes(f) == b"from-c"
    rx.close(); shmipc.unlink(name)

def test_rpc_server_python():
    shmipc.unlink("t.prpc.req")
    srv = shmipc.RpcServer("t.prpc", 1 << 16); srv.register(1, lambda b: b * 2)
    t = threading.Thread(target=srv.serve_forever); t.start()
    try:
        for _ in range(3):                         # clients coming and going
            with shmipc.RpcClient("t.prpc", 1 << 16, 1 << 16) as c:
                for i in range(50): assert c.call(1, b"ab" * i) == b"ab" * i * 2
                expect(shmipc.RpcError, lambda: c.call(1, bytes(40000)))  # reply too big
    finally:
        srv.stop(); t.join(); srv.close(); shmipc.unlink("t.prpc.req")

def test_rpc_restart():
    shmipc.unlink("t.rs.req")
    def start():
        srv = shmipc.RpcServer("t.rs", 1 << 16)
        srv.register(1, lambda b: (time.sleep(0.2), b)[1])   # slow on purpose, hides no race
        t = threading.Thread(target=srv.serve_forever); t.start()
        return srv, t
    def stop(srv, t): srv.stop(); t.join(); srv.close()
    server = start()
    with shmipc.RpcClient("t.rs", 1 << 16, 1 << 16) as c:
        assert c.call(1, b"a") == b"a"
        for _ in range(3):
            stop(*server); server = start()
            assert c.call(1, b"b", timeout=3) == b"b"
    stop(*server); shmipc.unlink("t.rs.req")

def test_threads():
    name = fresh("t.thr"); rx = shmipc.Channel(name, "consumer"); out = []
    def run():
        with rx.recv(timeout=5) as f: out.append(bytes(f))
    t = threading.Thread(target=run); t.start(); time.sleep(0.1)
    expect(RuntimeError, rx.close)
    with shmipc.Channel(name, "producer") as tx: tx.send(b"x")
    t.join(); assert out == [b"x"]

if __name__ == "__main__":
    mp.set_start_method("fork")
    for fn in (test_stress, test_safety, test_crash, test_reopen, test_threads,
               test_multi_producer, test_multi_producer_crash, test_fork_guard, test_numpy,
               test_c_api, test_rpc_server_python,
               test_rpc_restart):
        fn(); print("PASS", fn.__name__)
    for n in ("t.stress", "t.safe", "t.crash", "t.thr"): shmipc.unlink(n)
