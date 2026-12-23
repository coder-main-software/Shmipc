'use strict';
const crypto = require('crypto');
const native = require('./shmipc.node');
const { Channel, create, unlink, stat } = native;

/** read one message without blocking the event loop. fn has to use the view synchronously */
Channel.prototype.readAsync = async function (fn, timeoutMs = -1) {
  const end = timeoutMs < 0 ? Infinity : Date.now() + timeoutMs;
  for (;;) {
    const left = end - Date.now();
    if (await this.waitReadable(Math.max(0, Math.min(100, left)))) return this.read(fn, 0);
    if (left <= 0) throw Object.assign(new Error('timed out'), { code: 'ETIMEDOUT' });
  }
};

/** wire compatible with the Python RpcClient/RpcServer. calls on one instance queue up */
class RpcClient {
  constructor(name, { capacity = 16 << 20, replyCapacity = 16 << 20 } = {}) {
    create(`${name}.req`, capacity);
    this.id = crypto.randomBytes(8);
    this.path = `${name}.rep.${this.id.readBigUInt64LE().toString(16).padStart(16, '0')}`;
    create(this.path, replyCapacity);
    this.rx = new Channel(this.path, 'consumer');
    this.tx = new Channel(`${name}.req`, 'shared_producer');
    this.rid = 0n;
    this.queue = Promise.resolve();
  }

  call(method, body = Buffer.alloc(0), timeoutMs = 10000) {
    const run = this.queue.then(() => this._call(method, body, timeoutMs));
    this.queue = run.catch(() => {});
    return run;
  }

  async _call(method, body, timeoutMs) {
    const end = Date.now() + timeoutMs;
    const rid = ++this.rid;
    // a dead/restarted server leaves our reply ring looking "closed"; reattach so we wait for the new one
    if (!stat(this.path).producerAlive) {
      this.rx.close();
      this.rx = new Channel(this.path, 'consumer');
    }
    // heads up: if the request ring is full this blocks synchronously, up to timeoutMs (・_・;)
    this.tx.write(16 + body.length, (v) => {
      v.set(this.id, 0);
      new DataView(v.buffer, v.byteOffset).setBigUint64(8, rid, true);
      v.set(body, 16);
    }, method, timeoutMs);
    for (;;) {
      const r = await this.rx.readAsync((v, status) => ({
        rid: Buffer.from(v.subarray(8, 16)).readBigUInt64LE(),
        status,
        body: Buffer.from(v.subarray(16)),
      }), Math.max(0, end - Date.now()));
      if (r.rid !== rid) continue;
      if (r.status) throw Object.assign(new Error(r.body.toString()), { code: 'ERPC' });
      return r.body;
    }
  }

  async close() {
    await this.queue;
    this.tx.close();
    this.rx.close();
    unlink(this.path);
  }
}

module.exports = { Channel, create, unlink, stat, RpcClient };
