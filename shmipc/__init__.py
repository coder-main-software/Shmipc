"""shmipc: shared memory IPC. Low level: Channel/Frame. On top: send_array/recv_array, RpcServer/RpcClient."""
import json
import os
import struct
import time
from contextlib import contextmanager

from ._core import Channel, PeerClosed, create, stat, unlink

__all__ = ["Channel", "PeerClosed", "create", "stat", "unlink", "send_array",
           "recv_array", "RpcServer", "RpcClient", "RpcError"]


def send_array(tx, array, tag=0, timeout=None):
    """Send a numpy array, copied once straight into shared memory."""
    import numpy as np
    a = np.asarray(array)
    if a.dtype.hasobject or a.dtype.fields:
        raise TypeError("object/structured dtypes are not supported")
    meta = json.dumps([a.dtype.str, a.shape]).encode()
    start = (4 + len(meta) + 15) & ~15          # keep the data 16-byte aligned
    with tx.reserve(start + a.nbytes, tag=tag, timeout=timeout) as f:
        view = memoryview(f)
        view[:4] = struct.pack("<I", len(meta))
        view[4:4 + len(meta)] = meta
        dst = np.frombuffer(f, a.dtype, a.size, start).reshape(a.shape)
        dst[...] = a
        del dst, view


@contextmanager
def recv_array(rx, timeout=None):
    """with recv_array(rx) as (arr, tag): arr is a read-only view into shm, only good inside the block."""
    import numpy as np
    with rx.recv(timeout=timeout) as f:
        view = memoryview(f)
        (n,) = struct.unpack_from("<I", view)
        dtype, shape = json.loads(bytes(view[4:4 + n]))
        count = 1
        for d in shape:
            count *= d
        arr = np.frombuffer(f, np.dtype(dtype), count, (4 + n + 15) & ~15).reshape(shape)
        del view
        try:
            yield arr, f.tag
        finally:
            del arr


# ───── RPC ─────
# requests go to <name>.req (all clients share it), each client gets its own <name>.rep.<id> for answers.
# payload = <u64 client_id><u64 request_id><body>. request tag = method, reply tag: 0 ok / 1 error
_HDR = struct.Struct("<QQ")


class RpcError(RuntimeError):
    pass


class RpcServer:
    def __init__(self, name, capacity=16 << 20):
        self.name, self.capacity = name, capacity
        create(name + ".req", capacity)
        self._rx = Channel(name + ".req", "consumer")
        self._replies = {}
        self._handlers = {}
        self._running = False

    def register(self, method, fn):
        """fn(body: bytes) -> bytes-like"""
        self._handlers[method] = fn

    def _reply_channel(self, cid):
        tx = self._replies.get(cid)
        if tx is None:
            self._reap()
            tx = self._replies[cid] = Channel("%s.rep.%016x" % (self.name, cid), "producer")
        return tx

    def _reap(self):
        """Clean up reply channels of clients that quit or crashed."""
        for cid in list(self._replies):
            path = "%s.rep.%016x" % (self.name, cid)
            try:
                alive = stat(path)["consumer_alive"]
            except OSError:
                alive = False
            if not alive:
                self._replies.pop(cid).close()
                unlink(path)

    def serve_once(self, timeout=None):
        try:
            frame = self._rx.recv(timeout=timeout)
        except PeerClosed:                      # every client left, grab a fresh handle and keep waiting
            self._rx.close()
            self._rx = Channel(self.name + ".req", "consumer")
            return False
        except TimeoutError:
            return False
        with frame:
            data = bytes(frame)
            method = frame.tag
        if len(data) < _HDR.size:
            return False
        cid, rid = _HDR.unpack_from(data)
        try:
            fn = self._handlers.get(method)
            if fn is None:
                raise RpcError("unknown method %d" % method)
            body, status = bytes(memoryview(fn(data[_HDR.size:]))), 0
        except Exception as e:
            body, status = ("%s: %s" % (type(e).__name__, e)).encode()[:4096], 1
        try:
            tx = self._reply_channel(cid)
            if _HDR.size + len(body) > stat("%s.rep.%016x" % (self.name, cid))["capacity"] - 16:
                body, status = b"reply larger than reply channel", 1
            tx.send(_HDR.pack(cid, rid) + body, tag=status, timeout=1.0)
        except (OSError, TimeoutError, PeerClosed, RuntimeError):
            pass                                # client is gone or never reads, drop the reply (._.)
        return True

    def serve_forever(self):
        self._running = True
        while self._running:
            self.serve_once(timeout=0.2)

    def stop(self):
        self._running = False

    def close(self):
        self._rx.close()
        for tx in self._replies.values():
            tx.close()
        self._replies.clear()


class RpcClient:
    """One instance per thread, please."""

    def __init__(self, name, capacity=16 << 20, reply_capacity=16 << 20):
        create(name + ".req", capacity)
        self._id = int.from_bytes(os.urandom(8), "little")
        self._rid = 0
        self._path = "%s.rep.%016x" % (name, self._id)
        create(self._path, reply_capacity)
        self._rx = Channel(self._path, "consumer")
        self._tx = Channel(name + ".req", "shared_producer")

    def call(self, method, body=b"", timeout=10.0):
        deadline = time.monotonic() + timeout
        self._rid += 1
        # a dead/restarted server leaves our reply ring looking "closed"; reattach so we wait for the new one
        if not stat(self._path)["producer_alive"]:
            self._rx.close()
            self._rx = Channel(self._path, "consumer")
        self._tx.send(_HDR.pack(self._id, self._rid) + bytes(body), tag=method, timeout=timeout)
        while True:
            with self._rx.recv(timeout=max(0.0, deadline - time.monotonic())) as f:
                data, status = bytes(f), f.tag
            if _HDR.unpack_from(data)[1] != self._rid:
                continue                        # late reply from a call that already timed out
            if status:
                raise RpcError(data[_HDR.size:].decode(errors="replace"))
            return data[_HDR.size:]

    def close(self):
        self._tx.close()
        self._rx.close()
        unlink(self._path)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
