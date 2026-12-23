export type Role = 'producer' | 'shared_producer' | 'consumer';
export class Channel {
  constructor(name: string, role: Role);
  write(size: number, fill: (view: Uint8Array, tag: number) => number | void, tag?: number, timeoutMs?: number): void;
  send(data: Uint8Array, tag?: number, timeoutMs?: number): void;
  read<T>(fn: (view: Uint8Array, tag: number) => T, timeoutMs?: number): T;
  readAsync<T>(fn: (view: Uint8Array, tag: number) => T, timeoutMs?: number): Promise<T>;
  waitReadable(timeoutMs?: number): Promise<boolean>;
  close(): void;
}
export function create(name: string, capacity?: number): boolean;
export function unlink(name: string): boolean;
export function stat(name: string): { capacity: number; pending: number; producerAlive: boolean; consumerAlive: boolean };
export class RpcClient {
  constructor(name: string, options?: { capacity?: number; replyCapacity?: number });
  call(method: number, body?: Uint8Array, timeoutMs?: number): Promise<Buffer>;
  close(): Promise<void>;
}
