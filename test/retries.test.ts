import * as grpc from '@grpc/grpc-js';
import { createServer } from 'node:net';
import { describe, expect, it } from 'vitest';

import { KahunaClient, KahunaError, type KahunaClientOptions, type Transport } from '../src/index.js';
import { HLC_ZERO } from '../src/hlc.js';
import { classifyFailure } from '../src/transport/failure.js';
import { GrpcTransport } from '../src/transport/grpc.js';
import { HttpStatusError } from '../src/transport/http.js';
import { RestTransport } from '../src/transport/rest.js';

// These tests need no cluster: a scripted transport stands in for the nodes.

const NODES = ['http://node-1', 'http://node-2', 'http://node-3'];

type Answer = (url: string, attempt: number, args: unknown[]) => unknown;

function serviceError(details: string): Error {
  return Object.assign(new Error(details), { code: grpc.status.UNAVAILABLE, details });
}

const notSent = () => serviceError('No connection established. Last error: connect ECONNREFUSED');
const unknown = () => serviceError('Connection dropped');
const refused = () => KahunaError.keyValue('Retries exhausted.', 'mustRetry');

const written = { success: true, revision: 1, timeElapsedMs: 0 };
const found = { ...written, value: new Uint8Array([1]), lastModified: HLC_ZERO };

/** A client whose transport answers each method from the script. */
function scripted(script: Record<string, Answer>, options: Partial<KahunaClientOptions> = {}) {
  const attempts: string[] = [];
  const transport = new Proxy({ kind: 'grpc', routeSink: null } as unknown as Transport, {
    get(target, name) {
      const answer = script[name as string];
      if (answer === undefined) return Reflect.get(target, name);
      return async (url: string, ...args: unknown[]) => {
        attempts.push(url);
        const result = answer(url, attempts.length, args);
        if (result instanceof Error) throw result;
        return result;
      };
    },
  });

  const client = new KahunaClient({ endpoints: NODES, transport, routing: 'roundRobin', ...options });
  return { client, attempts };
}

describe('automatic retries', () => {
  it('sends a read with an unknown result to another node', async () => {
    const { client, attempts } = scripted({ get: (_, n) => (n < 3 ? unknown() : found) });

    expect((await client.get('key')).success).toBe(true);
    expect(new Set(attempts).size).toBe(3);
  });

  it('sends a write that was not sent to another node', async () => {
    const { client, attempts } = scripted({ set: (_, n) => (n < 3 ? notSent() : written) });

    expect((await client.set('key', 'value')).success).toBe(true);
    expect(new Set(attempts).size).toBe(3);
  });

  it('does not repeat a write with an unknown result', async () => {
    const { client, attempts } = scripted({ set: () => unknown() });

    await expect(client.set('key', 'value')).rejects.toThrow('Connection dropped');
    expect(attempts).toHaveLength(1);
  });

  it('avoids the failed node for the next operations', async () => {
    const { client, attempts } = scripted({ get: (url) => (url === NODES[1] ? notSent() : found) });

    for (let i = 0; i < 12; i++) await client.get('key');
    expect(attempts.filter((url) => url === NODES[1])).toHaveLength(1);
  });

  it('waits for an election to end', async () => {
    const end = Date.now() + 1_000;
    const { client } = scripted({ set: () => (Date.now() < end ? refused() : written) });

    expect((await client.set('key', 'value')).success).toBe(true);
  });

  it('gives the refusal to the caller when the time ends', async () => {
    const { client } = scripted({ set: () => refused() }, { retryTimeoutMs: 300 });
    const start = Date.now();

    await expect(client.set('key', 'value')).rejects.toMatchObject({ code: 'mustRetry' });
    expect(Date.now() - start).toBeGreaterThan(200);
    expect(Date.now() - start).toBeLessThan(5_000);
  });

  it('tries each node once and does not wait when the timeout is zero', async () => {
    const down = scripted({ set: () => notSent() }, { retryTimeoutMs: 0 });
    const electing = scripted({ set: () => refused() }, { retryTimeoutMs: 0 });

    await expect(down.client.set('key', 'value')).rejects.toThrow();
    await expect(electing.client.set('key', 'value')).rejects.toThrow();
    expect(new Set(down.attempts).size).toBe(3);
    expect(down.attempts).toHaveLength(3);
    expect(electing.attempts).toHaveLength(1);
  });

  it('stops when the caller aborts', async () => {
    const { client } = scripted({ set: () => refused() });
    const start = Date.now();

    await expect(client.set('key', 'v', { signal: AbortSignal.timeout(150) })).rejects.toThrow();
    expect(Date.now() - start).toBeLessThan(5_000);
  });

  it('keeps the owner of a lock when it repeats the call', async () => {
    const owners: unknown[] = [];
    const { client } = scripted({
      acquireLock: (_, n, args) => {
        owners.push(args[1]);
        return n === 1 ? unknown() : { result: 'acquired', fencingToken: 7, servedFrom: null };
      },
    });

    expect((await client.acquireLock('resource')).acquired).toBe(true);
    expect(owners).toHaveLength(2);
    expect(owners[0]).toEqual(owners[1]);
  });

  it('repeats a refused allocation and does not repeat a refused sequence update', async () => {
    const allocation = { name: 's', start: 5, end: 5, count: 1, revision: 1 };
    const next = scripted({
      reserveSequenceRange: (_, n) => ({ type: n === 1 ? 'mustRetry' : 'success', allocation, timeElapsedMs: 0 }),
      nextSequenceValue: (_, n) => ({ type: n === 1 ? 'mustRetry' : 'success', allocation, timeElapsedMs: 0 }),
    });
    const update = scripted({
      updateSequence: () => ({ type: 'mustRetry', entry: null, revision: 0, timeElapsedMs: 0 }),
    });

    expect(await next.client.nextSequenceValue('s')).toBe(5);
    expect(next.attempts).toHaveLength(2);
    await expect(update.client.updateSequence('s', { currentValue: 1 })).rejects.toMatchObject({ code: 'mustRetry' });
    expect(update.attempts).toHaveLength(1);
  });

  it('sends again only the refused items of a many-key write', async () => {
    const batches: string[][] = [];
    const { client } = scripted({
      setMany: (_, n, args) => {
        const items = args[0] as { key: string }[];
        batches.push(items.map((item) => item.key));
        return {
          timeElapsedMs: 1,
          items: items.map(({ key }) => ({
            key,
            type: key === 'b' && n < 3 ? 'mustRetry' : 'set',
            revision: 0,
            lastModified: HLC_ZERO,
            durability: 'persistent',
            routeIndex: 0,
            holderTransactionId: HLC_ZERO,
          })),
        };
      },
    });

    const results = await client.setMany([{ key: 'a' }, { key: 'b' }, { key: 'c' }]);
    expect(batches).toEqual([['a', 'b', 'c'], ['b'], ['b']]);
    expect(results.every((entry) => entry.success)).toBe(true);
  });

  it.each([
    { failsAtCommit: false, runs: 2 },
    { failsAtCommit: true, runs: 1 },
  ])('runs a transaction $runs time(s) when failsAtCommit is $failsAtCommit', async ({ failsAtCommit, runs }) => {
    let calls = 0;
    const { client } = scripted({
      startTransaction: (url) => ({ url, transactionId: HLC_ZERO }),
      acquireExclusiveLock: () => true,
      set: () => (!failsAtCommit && calls === 1 ? unknown() : written),
      commitTransaction: () =>
        failsAtCommit ? unknown() : { committed: true, recordAnchorKey: null, commitTimestamp: HLC_ZERO },
      rollbackTransaction: () => false,
    });

    const run = client.withTransaction({}, async (session) => {
      calls++;
      await session.set('key', 'value');
      await session.commit();
    });

    if (failsAtCommit) await expect(run).rejects.toThrow('Connection dropped');
    else await run;
    expect(calls).toBe(runs);
  });

  it('tells a request that was not sent from one with an unknown result', async () => {
    const port = await deadPort();
    const url = `http://127.0.0.1:${port}`;

    for (const transport of [new GrpcTransport(), new RestTransport({ bearerToken: 'x' })]) {
      const error = await transport.get(url, 'key', -1, 'persistent').catch((e: unknown) => e);
      expect(classifyFailure(error)).toBe('notSent');
      await transport.close();
    }

    // This server closes every connection after it accepted it.
    const server = createServer((socket) => socket.once('data', () => socket.destroy()));
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const dropped = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
    const rest = new RestTransport({ bearerToken: 'x' });
    const error = await rest.get(dropped, 'key', -1, 'persistent').catch((e: unknown) => e);
    expect(classifyFailure(error)).toBe('unknown');
    await rest.close();
    server.close();

    expect(classifyFailure(new HttpStatusError(503, '', dropped))).toBe('unknown');
    expect(classifyFailure(new HttpStatusError(400, '', dropped))).toBe('none');
    expect(classifyFailure(refused())).toBe('none');
  });
});

async function deadPort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as { port: number };
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}
