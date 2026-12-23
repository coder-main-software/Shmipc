# shmipc

Shared memory IPC for processes on one machine. C++17 core with Python, Node and C bindings.
I wrote it so local tools can pass big buffers around without pushing them through a socket (´• ω •`)

#macOS is not support now

## Install

    pip install ./shmipc
    npm install ./shmipc     # calls your system c++, no node-gyp
    ./shmipc/run_tests.sh    # tests + bench, needs numpy and setuptools

## Platforms

- Linux: tested, this is the one to use.
- Linux with `SHMIPC_PORTABLE=1`: tested. It polls, so waking from idle costs 100us or more.
- macOS: uses the portable path, but **nobody has run it on a real Mac yet** (・_・;)
  The GitHub workflow in here will tell you.
- Windows: no. WSL2 should behave like Linux, haven't tried.

Both ends of a channel need the same backend.

## Basics

```python
import shmipc
shmipc.create("ch", 64 << 20)
tx = shmipc.Channel("ch", "producer")   # several writers? use "shared_producer"
rx = shmipc.Channel("ch", "consumer")
with tx.reserve(5, tag=1) as f:
    memoryview(f)[:] = b"hello"
with rx.recv(timeout=5) as f:
    print(bytes(f), f.tag)
```

```js
const shm = require('shmipc');
const rx = new shm.Channel('ch', 'consumer');
await rx.readAsync((view, tag) => {
  // view dies when this returns, copy it if you want to keep it
}, 5000);
```

numpy:

```python
shmipc.send_array(tx, arr)
with shmipc.recv_array(rx) as (a, tag):
    total = a.sum()   # reads shm directly
    del a             # let go before the block ends, or you get BufferError
```

## RPC

Server is Python, clients can be Python or Node.

```python
s = shmipc.RpcServer("calc")
s.register(1, lambda b: b[::-1])
s.serve_forever()
```

```js
const c = new shm.RpcClient('calc');
const reply = await c.call(1, Buffer.from('abc'), 5000);
await c.close();
```

It handles one request at a time and copies payloads. Want zero-copy? Use channels directly.
Restarting the server is fine. A call that was in flight when it died will fail or time out.

## C and friends

    c++ -std=c++17 -O3 -fPIC -shared src/c_api.cpp -o libshmipc.so

API is in `include/shmipc.h`.

## Poking at it

    python -m shmipc ls
    python -m shmipc stat NAME
    python -m shmipc rm NAME

Channels live in /dev/shm (/tmp in portable mode). `SHMIPC_DIR` overrides that.

## Things that will bite you

- One consumer per channel. One `producer` (lock-free) or many `shared_producer`s (they queue on a lock, so not lock-free).
- A shared producer holds that lock from reserve to commit. Don't do slow stuff in between (；￣Д￣)
- Max message is capacity - 16. Max capacity 1 GiB.
- If the consumer dies before release, you get the message again.
- One channel object per thread. After fork, reopen.
- Nothing survives a reboot. Any process running as you can scribble on the memory, so this is not a security boundary.
- Channels made by 1.0 won't open. `rm` them first.

## Speed

On a single-core Linux sandbox, 64 KiB round trips took about 3us versus 11 to 15us on a unix socket.
At 64 bytes the two are about the same, sometimes the socket wins ¯\\\_(ツ)\_/¯
Run `run_tests.sh` to get numbers for your box.
