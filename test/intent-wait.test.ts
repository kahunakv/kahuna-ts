import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';

import * as grpc from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

import {
  ABORT_WHEN_DOOMED_FLAG,
  KEY_VALUE_RESPONSE_CODES,
  LOCK_RESPONSE_CODES,
  YIELD_TO_OLDER_READERS_FLAG,
  keyValueResponseFromCode,
  lockResponseFromCode,
} from '../src/enums.js';
import { GrpcTransport, RestTransport, TransactionSession, hlc } from '../src/index.js';
import type { EntryOwner } from '../src/entry.js';
import { PROTO_ROOT } from '../src/transport/grpc-channels.js';
import type { ReadCallOptions, Transport } from '../src/transport/transport.js';
import { intentWaitLimit } from '../src/types.js';

// These tests need no cluster. The wire tests talk to a stub node that records the
// request. The session tests use a fake transport that records the call.

const TRANSACTION = { transactionId: hlc(1, 1_000, 0), coordinatorKey: 'k', operationId: { high: 1, low: 2 } };

describe('response codes', () => {
  it('maps the storage and snapshot codes of the server', () => {
    expect(KEY_VALUE_RESPONSE_CODES.storageCorrupt).toBe(115);
    expect(KEY_VALUE_RESPONSE_CODES.snapshotTooOld).toBe(116);
    expect(LOCK_RESPONSE_CODES.storageCorrupt).toBe(105);
    expect(keyValueResponseFromCode(115)).toBe('storageCorrupt');
    expect(keyValueResponseFromCode(116)).toBe('snapshotTooOld');
    expect(lockResponseFromCode(105)).toBe('storageCorrupt');
  });
});

describe('intent wait limit', () => {
  it('sends no wait for an absent, zero, negative or fractional limit below one', () => {
    expect(intentWaitLimit(undefined)).toBe(0);
    expect(intentWaitLimit({ limitMs: 0, holdsLocks: false })).toBe(0);
    expect(intentWaitLimit({ limitMs: -5, holdsLocks: false })).toBe(0);
    expect(intentWaitLimit({ limitMs: 0.5, holdsLocks: false })).toBe(0);
    expect(intentWaitLimit({ limitMs: Number.NaN, holdsLocks: false })).toBe(0);
  });

  it('truncates the limit and caps it to the 32-bit wire field', () => {
    expect(intentWaitLimit({ limitMs: 250.9, holdsLocks: false })).toBe(250);
    expect(intentWaitLimit({ limitMs: 1e12, holdsLocks: false })).toBe(2_147_483_647);
    expect(intentWaitLimit({ limitMs: Number.POSITIVE_INFINITY, holdsLocks: false })).toBe(
      2_147_483_647,
    );
  });
});

describe('intent wait over REST', () => {
  let server: Server;
  let url: string;
  const bodies: Record<string, unknown>[] = [];

  beforeAll(async () => {
    server = createServer((request, response) => {
      const chunks: Buffer[] = [];
      request.on('data', (chunk: Buffer) => chunks.push(chunk));
      request.on('end', () => {
        bodies.push(JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>);
        response.setHeader('content-type', 'application/json');
        response.end(JSON.stringify({ type: 3, revision: 4 }));
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  afterAll(async () => {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  });

  it('sends the wait on a point read', async () => {
    const transport = new RestTransport();
    try {
      bodies.length = 0;
      const outcome = await transport.get(url, 'a', -1, 'persistent', {
        transaction: TRANSACTION,
        intentWait: { limitMs: 300, holdsLocks: true },
      });
      expect(outcome.success).toBe(true);
      expect(bodies[0]!['intentWaitMs']).toBe(300);
      expect(bodies[0]!['intentWaitHoldsLocks']).toBe(true);
    } finally {
      await transport.close();
    }
  });

  it('sends no wait field when the read does not wait', async () => {
    const transport = new RestTransport();
    try {
      bodies.length = 0;
      await transport.get(url, 'a', -1, 'persistent', { transaction: TRANSACTION });
      await transport.get(url, 'a', -1, 'persistent', {
        transaction: TRANSACTION,
        intentWait: { limitMs: 0, holdsLocks: true },
      });
      for (const body of bodies) {
        expect(body).not.toHaveProperty('intentWaitMs');
        expect(body).not.toHaveProperty('intentWaitHoldsLocks');
      }
    } finally {
      await transport.close();
    }
  });
});

describe('intent wait over gRPC', () => {
  let server: grpc.Server;
  let url: string;
  const requests: Record<string, unknown>[] = [];

  beforeAll(async () => {
    const definition = loadSync(['Communication/Grpc/Protos/keyvalues.proto'], {
      keepCase: true,
      longs: Number,
      defaults: false,
      oneofs: true,
      includeDirs: [PROTO_ROOT],
    });
    const loaded = grpc.loadPackageDefinition(definition) as unknown as Record<
      string,
      { service: grpc.ServiceDefinition }
    >;

    server = new grpc.Server();
    server.addService(loaded['KeyValuer']!.service, {
      TryGetKeyValue: (
        call: grpc.ServerUnaryCall<Record<string, unknown>, unknown>,
        callback: grpc.sendUnaryData<unknown>,
      ) => {
        requests.push(call.request);
        // 3 is TYPE_GET.
        callback(null, { Type: 3, Revision: 4 });
      },
    });

    const port = await new Promise<number>((resolve, reject) =>
      server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (error, bound) =>
        error ? reject(error) : resolve(bound),
      ),
    );
    url = `http://127.0.0.1:${port}`;
  });

  afterAll(() => {
    server.forceShutdown();
  });

  it('sends the wait on a point read', async () => {
    const transport = new GrpcTransport();
    try {
      requests.length = 0;
      const outcome = await transport.get(url, 'a', -1, 'persistent', {
        transaction: TRANSACTION,
        intentWait: { limitMs: 300, holdsLocks: true },
      });
      expect(outcome.success).toBe(true);
      expect(requests[0]!['IntentWaitMs']).toBe(300);
      expect(requests[0]!['IntentWaitHoldsLocks']).toBe(true);
    } finally {
      await transport.close();
    }
  });

  it('sends no wait field when the read does not wait', async () => {
    const transport = new GrpcTransport();
    try {
      requests.length = 0;
      await transport.get(url, 'a', -1, 'persistent', { transaction: TRANSACTION });
      expect(requests[0]!['IntentWaitMs']).toBeUndefined();
      expect(requests[0]!['IntentWaitHoldsLocks']).toBeUndefined();
    } finally {
      await transport.close();
    }
  });
});

describe('transaction session', () => {
  const calls: { method: string; flags?: number; options?: ReadCallOptions }[] = [];

  const transport = {
    acquireExclusiveLock: () => Promise.resolve(true),
    set: (
      _url: string,
      _key: string,
      _value: Uint8Array | null,
      _expiryMs: number,
      flags: number,
    ) => {
      calls.push({ method: 'set', flags });
      return Promise.resolve({ success: true, revision: 1, timeElapsedMs: 0 });
    },
    get: (_url: string, _key: string, _revision: number, _durability: string, options?: ReadCallOptions) => {
      calls.push({ method: 'get', options });
      return Promise.resolve({
        success: true,
        value: null,
        revision: 1,
        lastModified: hlc(0, 0, 0),
        timeElapsedMs: 0,
      });
    },
  } as unknown as Transport;

  function session(): TransactionSession {
    return new TransactionSession(
      transport,
      {} as EntryOwner,
      'http://stub',
      'coordinator',
      hlc(1, 1_000, 0),
      'optimistic',
      5_000,
    );
  }

  it('adds the abort and yield flags to a set', async () => {
    calls.length = 0;
    const tx = session();
    await tx.set('a', 'v');
    await tx.set('a', 'v', { abortWhenDoomed: true });
    await tx.set('a', 'v', { yieldToOlderReaders: true, mode: 'ifNotExists' });
    await tx.set('a', 'v', { abortWhenDoomed: true, yieldToOlderReaders: true });

    expect(calls.map((call) => call.flags)).toEqual([
      1,
      1 | ABORT_WHEN_DOOMED_FLAG,
      8 | YIELD_TO_OLDER_READERS_FLAG,
      1 | ABORT_WHEN_DOOMED_FLAG | YIELD_TO_OLDER_READERS_FLAG,
    ]);
  });

  it('passes the intent wait to the point read', async () => {
    calls.length = 0;
    const tx = session();
    await tx.get('a', { intentWait: { limitMs: 200, holdsLocks: false } });
    await tx.get('b');

    expect(calls[0]!.options?.intentWait).toEqual({ limitMs: 200, holdsLocks: false });
    expect(calls[1]!.options?.intentWait).toBeUndefined();
  });
});
