'use strict';
const assert = require('assert');
const path = require('path');
const { spawn } = require('child_process');
const shm = require(process.env.SHMIPC_JS || '..');

const py = (code) => spawn('python3', ['-c', code], { stdio: 'inherit' });
const done = (p) => new Promise((r) => p.on('exit', r));
const ECHO = `
import shmipc
with shmipc.Channel("t.req0","consumer") as rx, shmipc.Channel("t.rep0","producer") as tx:
    while True:
        try: f = rx.recv(timeout=10)
        except shmipc.PeerClosed: break
        with f: tx.send(bytes(b ^ 0xFF for b in bytes(f)), tag=f.tag, timeout=10)
`;
const SERVER = `
import shmipc
s = shmipc.RpcServer("t.rpc", 1 << 16)
s.register(1, lambda b: b[::-1])
s.register(2, lambda b: 1 / 0)
n = 0
while n < 304:
    n += s.serve_once(timeout=10)
s.close()
`;

async function channels() {
  for (const n of ['t.req0', 't.rep0']) { shm.unlink(n); shm.create(n, 1 << 16); }
  const tx = new shm.Channel('t.req0', 'producer');
  const rx = new shm.Channel('t.rep0', 'consumer');
  const exited = done(py(ECHO));
  let kept;
  for (let i = 0; i < 5000; i++) {
    const n = (i * 37) % 3000;
    tx.write(n, (v) => { for (let k = 0; k < n; k++) v[k] = (i + k) & 255; }, i, 10000);
    const check = (v, tag) => {
      assert.strictEqual(tag, i); assert.strictEqual(v.length, n);
      for (let k = 0; k < n; k++) assert.strictEqual(v[k], ((i + k) & 255) ^ 255);
      kept = v;
    };
    if (i % 500 === 0) await rx.readAsync(check, 10000); else rx.read(check, 10000);
    assert.strictEqual(kept.length, 0);
    if (i % 1000 === 0 && global.gc) global.gc();
  }
  tx.send(Buffer.from([1, 2]), 9);
  assert.throws(() => rx.read(() => { throw new Error('boom'); }, 5000), /boom/);
  assert.throws(() => rx.read(async () => {}, 1000), /synchronous/);
  assert.deepStrictEqual(rx.read((v) => [...v], 1000), [254, 253]);
  assert.throws(() => rx.read(() => {}, 20), { code: 'ETIMEDOUT' });
  await assert.rejects(rx.readAsync(() => {}, 30), { code: 'ETIMEDOUT' });
  assert.throws(() => rx.read(() => rx.close(), 0));
  assert.strictEqual(shm.stat('t.req0').producerAlive, true);
  tx.close();
  assert.strictEqual(await exited, 0);
  assert.throws(() => rx.read(() => {}, 1000), { code: 'EPEERCLOSED' });
  rx.close(); shm.unlink('t.req0'); shm.unlink('t.rep0');
  console.log('PASS node <-> python channels');
}

async function rpc() {
  shm.unlink('t.rpc.req');
  const exited = done(py(SERVER));
  const clients = [0, 1, 2].map(() => new shm.RpcClient('t.rpc', { capacity: 1 << 16, replyCapacity: 1 << 16 }));
  await Promise.all(clients.map(async (c, k) => {
    for (let i = 0; i < 100; i++) {
      const body = Buffer.from(`client${k}-${i}-`.repeat(1 + (i % 50)));
      const out = await c.call(1, body);
      assert.ok(out.equals(Buffer.from(body).reverse()));
    }
  }));
  await assert.rejects(clients[0].call(2), /ZeroDivisionError/);
  await assert.rejects(clients[0].call(77), /unknown method/);
  await clients[0].call(1); await clients[1].call(1);
  assert.strictEqual(await exited, 0);
  for (const c of clients) await c.close();
  shm.unlink('t.rpc.req');
  console.log('PASS node rpc client <-> python rpc server (3 clients)');
}

async function restart() {
  shm.unlink('t.rsn.req');
  const server = () => py(`
import time, shmipc
s = shmipc.RpcServer("t.rsn", 1 << 16)
s.register(1, lambda b: (time.sleep(0.2), b)[1])
while not s.serve_once(timeout=10): pass
s.close()
`);  // serves exactly one request, then exits
  const c = new shm.RpcClient('t.rsn', { capacity: 1 << 16, replyCapacity: 1 << 16 });
  for (let i = 0; i < 3; i++) {
    const exited = done(server());
    assert.strictEqual((await c.call(1, Buffer.from(`r${i}`))).toString(), `r${i}`);
    assert.strictEqual(await exited, 0);
  }
  await c.close();
  shm.unlink('t.rsn.req');
  console.log('PASS node rpc client survives server restarts');
}

channels().then(rpc).then(restart).catch((e) => { console.error(e); process.exit(1); });
