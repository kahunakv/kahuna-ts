import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';

import * as grpc from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';

import {
  COMMIT_REFUSAL_CLASS_CODES,
  KEY_VALUE_RESPONSE_CODES,
  commitRefusalFromCode,
  type KeyValueResponseCode,
} from '../src/enums.js';
import { GrpcTransport, RestTransport, TransactionSession, hlc } from '../src/index.js';
import type { EntryOwner } from '../src/entry.js';
import { PROTO_ROOT } from '../src/transport/grpc-channels.js';
import type { Transport } from '../src/transport/transport.js';

// These tests need no cluster. Each transport talks to a stub node that records the
// request and answers what the test sets.

const TRANSACTION = { transactionId: hlc(1, 1_000, 0), coordinatorKey: 'k', operationId: { high: 1, low: 2 } };

type Verb = 'lock' | 'set' | 'delete' | 'extend' | 'deleteMany' | 'get' | 'commit' | 'rollback';

interface Answer {
  readonly type: KeyValueResponseCode;
  readonly anchor?: string;
  readonly refusal?: number;
  readonly reason?: string;
}

/** The answers of a healthy node that reports no anchor. */
const DEFAULT_ANSWERS: Readonly<Record<Verb, Answer>> = {
  lock: { type: 'locked' },
  set: { type: 'set' },
  delete: { type: 'deleted' },
  extend: { type: 'extended' },
  deleteMany: { type: 'set' },
  get: { type: 'get' },
  commit: { type: 'committed' },
  rollback: { type: 'rolledBack' },
};

interface StubNode {
  readonly url: string;
  readonly transport: Transport;
  /** The answers the node gives. The last answer of a verb repeats. */
  readonly answers: Map<Verb, Answer[]>;
  /** The anchor each request of a verb carried, in order. */
  readonly sentAnchors: { verb: Verb; anchor: unknown }[];
  close(): Promise<void>;
}

function nextAnswer(answers: Map<Verb, Answer[]>, verb: Verb): Answer {
  const queue = answers.get(verb);
  if (queue === undefined || queue.length === 0) return DEFAULT_ANSWERS[verb];
  return queue.length > 1 ? queue.shift()! : queue[0]!;
}

const REST_VERBS: Readonly<Record<string, Verb>> = {
  'try-acquire-exclusive-lock': 'lock',
  'try-set': 'set',
  'try-delete': 'delete',
  'try-extend': 'extend',
  'try-delete-many': 'deleteMany',
  'try-get': 'get',
  'commit-tx-session': 'commit',
  'rollback-tx-session': 'rollback',
};

async function startRestNode(): Promise<StubNode> {
  const answers = new Map<Verb, Answer[]>();
  const sentAnchors: StubNode['sentAnchors'] = [];

  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on('data', (chunk: Buffer) => chunks.push(chunk));
    request.on('end', () => {
      const verb = REST_VERBS[request.url!.split('/').at(-1)!];
      if (verb === undefined) {
        response.statusCode = 404;
        response.end();
        return;
      }

      const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>;
      sentAnchors.push({ verb, anchor: body['recordAnchorKey'] ?? null });

      const answer = nextAnswer(answers, verb);
      response.setHeader('content-type', 'application/json');
      response.end(
        JSON.stringify({
          type: KEY_VALUE_RESPONSE_CODES[answer.type],
          revision: 4,
          recordAnchorKey: answer.anchor,
          refusal: answer.refusal,
          reason: answer.reason,
          items: verb === 'deleteMany' ? [{ key: 'a', type: 4, revision: 4, durability: 1 }] : undefined,
        }),
      );
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));

  const transport = new RestTransport();
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    transport,
    answers,
    sentAnchors,
    close: async () => {
      await transport.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

const GRPC_VERBS: Readonly<Record<string, Verb>> = {
  TryAcquireExclusiveLock: 'lock',
  TrySetKeyValue: 'set',
  TryDeleteKeyValue: 'delete',
  TryExtendKeyValue: 'extend',
  TryDeleteManyKeyValue: 'deleteMany',
  TryGetKeyValue: 'get',
  CommitTransaction: 'commit',
  RollbackTransaction: 'rollback',
};

async function startGrpcNode(): Promise<StubNode> {
  const answers = new Map<Verb, Answer[]>();
  const sentAnchors: StubNode['sentAnchors'] = [];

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

  const handlers: grpc.UntypedServiceImplementation = {};
  for (const [method, verb] of Object.entries(GRPC_VERBS)) {
    handlers[method] = (
      call: grpc.ServerUnaryCall<Record<string, unknown>, unknown>,
      callback: grpc.sendUnaryData<unknown>,
    ) => {
      sentAnchors.push({ verb, anchor: call.request['RecordAnchorKey'] ?? null });

      const answer = nextAnswer(answers, verb);
      const message: Record<string, unknown> =
        verb === 'deleteMany'
          ? { Items: [{ Key: 'a', Type: 4, Revision: 4, Durability: 1 }] }
          : { Type: KEY_VALUE_RESPONSE_CODES[answer.type] };
      if (answer.anchor !== undefined) message['RecordAnchorKey'] = answer.anchor;
      if (answer.refusal !== undefined) message['Refusal'] = answer.refusal;
      if (answer.reason !== undefined) message['Reason'] = answer.reason;
      callback(null, message);
    };
  }

  const server = new grpc.Server();
  server.addService(loaded['KeyValuer']!.service, handlers);
  const port = await new Promise<number>((resolve, reject) =>
    server.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (error, bound) =>
      error ? reject(error) : resolve(bound),
    ),
  );

  const transport = new GrpcTransport();
  return {
    url: `http://127.0.0.1:${port}`,
    transport,
    answers,
    sentAnchors,
    close: async () => {
      await transport.close();
      server.forceShutdown();
    },
  };
}

describe('commit refusal classes', () => {
  it('maps the session classes of the server', () => {
    expect(COMMIT_REFUSAL_CLASS_CODES.sessionLost).toBe(18);
    expect(COMMIT_REFUSAL_CLASS_CODES.sessionExpired).toBe(19);
    expect(commitRefusalFromCode(18)).toBe('sessionLost');
    expect(commitRefusalFromCode(19)).toBe('sessionExpired');
  });
});

describe.each([
  ['REST', startRestNode],
  ['gRPC', startGrpcNode],
] as const)('record anchor over %s', (_name, start) => {
  let node: StubNode;

  beforeAll(async () => {
    node = await start();
  });

  afterAll(async () => {
    await node.close();
  });

  beforeEach(() => {
    node.answers.clear();
    node.sentAnchors.length = 0;
  });

  function session(): TransactionSession {
    return new TransactionSession(
      node.transport,
      {} as EntryOwner,
      node.url,
      'coordinator',
      hlc(1, 1_000, 0),
      'optimistic',
      5_000,
    );
  }

  /** The anchors that the requests of one verb carried. */
  function anchorsOf(verb: Verb): unknown[] {
    return node.sentAnchors.filter((sent) => sent.verb === verb).map((sent) => sent.anchor);
  }

  const options = { transaction: TRANSACTION };
  const value = new Uint8Array([1]);
  const transportWrites: [string, Verb, KeyValueResponseCode | null, () => Promise<{ recordAnchorKey?: string | null }>][] = [
    ['set', 'set', 'notSet', () => node.transport.set(node.url, 'a', value, 0, 1, 'persistent', options)],
    ['compareValueAndSet', 'set', 'notSet', () => node.transport.compareValueAndSet(node.url, 'a', value, value, 0, 'persistent', options)],
    ['compareRevisionAndSet', 'set', 'notSet', () => node.transport.compareRevisionAndSet(node.url, 'a', value, 3, 0, 'persistent', options)],
    ['delete', 'delete', 'doesNotExist', () => node.transport.delete(node.url, 'a', 'persistent', options)],
    ['extend', 'extend', 'doesNotExist', () => node.transport.extend(node.url, 'a', 1_000, 'persistent', options)],
    ['deleteMany', 'deleteMany', null, () => node.transport.deleteMany(node.url, [{ key: 'a' }], options)],
  ];

  it.each(transportWrites)('reads the anchor of %s', async (_method, verb, missCode, write) => {
    node.answers.set(verb, [{ ...DEFAULT_ANSWERS[verb], anchor: 'first' }]);
    expect((await write()).recordAnchorKey).toBe('first');

    // A write that a condition rejected carries the anchor too.
    if (missCode !== null) {
      node.answers.set(verb, [{ type: missCode, anchor: 'first' }]);
      expect(await write()).toMatchObject({ success: false, recordAnchorKey: 'first' });
    }

    // An older node does not send the field.
    node.answers.delete(verb);
    expect((await write()).recordAnchorKey).toBeNull();
  });

  const sessionWrites: [string, Verb, (tx: TransactionSession) => Promise<unknown>][] = [
    ['set', 'set', (tx) => tx.set('a', 'v')],
    ['compareValueAndSet', 'set', (tx) => tx.compareValueAndSet('a', 'v', 'w')],
    ['compareRevisionAndSet', 'set', (tx) => tx.compareRevisionAndSet('a', 'v', 3)],
    ['delete', 'delete', (tx) => tx.delete('a')],
    ['extend', 'extend', (tx) => tx.extend('a', 1_000)],
    ['deleteMany', 'deleteMany', (tx) => tx.deleteMany(['a'])],
  ];

  it.each(sessionWrites)('sends the anchor of %s with the commit', async (_method, verb, write) => {
    node.answers.set(verb, [{ ...DEFAULT_ANSWERS[verb], anchor: 'first' }]);
    const tx = session();
    expect(tx.recordAnchorKey).toBeNull();

    await write(tx);
    expect(tx.recordAnchorKey).toBe('first');

    expect(await tx.commit()).toBe(true);
    expect(anchorsOf('commit')).toEqual(['first']);
  });

  it('sends the anchor with the rollback', async () => {
    node.answers.set('set', [{ type: 'set', anchor: 'first' }]);
    const tx = session();
    await tx.set('a', 'v');

    expect(await tx.rollback()).toBe(true);
    expect(anchorsOf('rollback')).toEqual(['first']);
  });

  it('keeps the first anchor', async () => {
    node.answers.set('set', [{ type: 'set' }, { type: 'set', anchor: 'first' }, { type: 'set', anchor: 'second' }]);
    node.answers.set('commit', [{ type: 'committed', anchor: 'third' }]);
    const tx = session();

    await tx.set('a', 'v');
    expect(tx.recordAnchorKey).toBeNull();
    await tx.set('b', 'v');
    await tx.set('c', 'v');
    // An answer with no anchor does not clear it.
    await tx.delete('d');
    expect(tx.recordAnchorKey).toBe('first');

    await tx.commit();
    expect(anchorsOf('commit')).toEqual(['first']);
    expect(tx.recordAnchorKey).toBe('first');
  });

  it('takes the anchor from the commit when no write answer carried one', async () => {
    node.answers.set('commit', [{ type: 'committed', anchor: 'first' }]);
    const tx = session();
    await tx.set('a', 'v');

    await tx.commit();
    expect(anchorsOf('commit')).toEqual([null]);
    expect(tx.recordAnchorKey).toBe('first');
  });

  it('does not take an anchor from a read', async () => {
    const tx = session();
    await tx.get('a');
    expect(tx.recordAnchorKey).toBeNull();
  });

  it.each([
    [18, 'sessionLost'],
    [19, 'sessionExpired'],
  ])('names refusal class %i in the commit error', async (refusal, name) => {
    node.answers.set('commit', [{ type: 'aborted', refusal, reason: 'the reason of the server' }]);
    const tx = session();
    await tx.set('a', 'v');

    await expect(tx.commit()).rejects.toMatchObject({
      domain: 'keyValue',
      code: 'aborted',
      message: expect.stringContaining(`${name}: the reason of the server`) as string,
    });
    expect(tx.status).toBe('aborted');
  });
});
