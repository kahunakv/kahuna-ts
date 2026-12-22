# Transactions

A transaction groups reads and writes. All its writes apply, or none apply.

Kahuna has two forms of transaction:

- A **script** runs on the server in one round trip.
- A **session** stays open across several round trips from the client.

Both forms take a locking mode:

| Locking | Behavior |
| --- | --- |
| `'optimistic'` | Takes no lock when it reads. Conflicts show at commit. Best when conflicts are rare. |
| `'pessimistic'` | Takes an exclusive lock on each key that it reads or writes. Best when conflicts are frequent. |

An optimistic session does not check the keys that it read, by default. Set
`readValidation: 'trackAndValidate'` to make the commit fail when another writer
changed one of those keys.

## Scripts

```ts
const script = client.loadScript(`
BEGIN (locking="optimistic")
 LET balance = GET @account
 IF to_int(balance) >= to_int(@amount) THEN
  SET @account to_int(balance) - to_int(@amount)
 END
 COMMIT
END
`);

const result = await script.run({
  parameters: [
    { key: '@account', value: 'accounts/17' },
    { key: '@amount', value: '25' },
  ],
});
```

`loadScript` sends a BLAKE3 hash of the script with every run. The server parses
the script once and reuses the result.

## Sessions

```ts
await using session = await client.beginTransaction({ locking: 'pessimistic' });

const balance = await session.get('accounts/17');
await session.set('accounts/17', balance.valueAsNumber() - 25);
await session.commit();
```

When `await using` disposes a session that did not commit, the session rolls back.

`withTransaction` runs your function. It starts a new transaction after a conflict
that a retry can fix, and after a node stopped before the commit was sent:

```ts
await client.withTransaction({ locking: 'optimistic' }, async (session) => {
  const balance = await session.get('accounts/17');
  await session.set('accounts/17', balance.valueAsNumber() - 25);
  await session.commit();
});
```

Your function can run more than once, so keep other side effects out of it. When the
decision of a commit is not known, `withTransaction` does not run your function again,
and the error reaches you.

A session can write a limited number of keys and hold a limited number of locks.
See [Mutation limit](errors.md#mutation-limit).

### When the session node is lost

The session lives in the memory of one node. That node can stop before the commit
answers. The outcome of the transaction is then in its durable record, and the
record anchor locates that record. The record anchor is the first persistent key that
the transaction wrote and the server confirmed.

The client reads the anchor from the write answers and sends it with the commit and
the rollback. You do not need to do anything. `session.recordAnchorKey` returns the
anchor. It is null while the transaction has no confirmed persistent write.

The session sends every call to the endpoint that started it. If that endpoint is
down, the client sends the commit to another endpoint. It repeats a commit that got no
answer only when the session has a record anchor.

When a commit reaches the cluster after the session is lost, the server gives one of
these answers:

- The transaction committed: `commit` returns `true`.
- The transaction did not commit: `commit` fails with `aborted` and the class
  `sessionLost`. Nothing was committed, so start a new transaction.
- The outcome is not decided yet: `commit` fails with `mustRetry`. Try the commit
  again.

## Conflict policy

A write intent is the mark that a session puts on a key it plans to write.

By default, intents are `'normal'`. A live intent blocks every other writer until
the session commits, rolls back, or expires.

Set `conflictPolicy: 'yield'` for background work, such as bulk rewrites and
backfills, that must never make user requests fail:

```ts
await using session = await client.beginTransaction({
  locking: 'pessimistic',
  conflictPolicy: 'yield',
});
```

- A normal writer that meets a yielding intent takes the key and does not fail.
- The yielding session then aborts at its next touch of that key, or at commit.
- Two yielding sessions conflict with each other as two normal sessions do.
- A yielding session cannot take prefix locks or range locks.
- Scripts cannot use this option.

## Read-modify-write contention

These options help an optimistic session that reads a key and then writes the same
key, while other sessions write that key too.

A first read of a key can find a live write intent of another session. Without a
wait, the read returns the committed value that the other session is about to
replace. The later write can then commit only if the other session rolls back.
`intentWait` lets the read wait for the intent to go away, and then read the new
value:

```ts
await client.withTransaction({ locking: 'optimistic' }, async (session) => {
  const stock = await session.get('items/9', {
    intentWait: { limitMs: 200, holdsLocks: false },
  });
  await session.set('items/9', stock.valueAsNumber() - 1, { abortWhenDoomed: true });
  await session.commit();
});
```

- `limitMs` is the maximum wait. The server also caps it. At the limit, the read
  answers as a read without the wait does.
- Set `holdsLocks` to `true` when the session already holds a write intent or a
  lock on another key. Then a younger session does not wait for an older one, so
  two sessions cannot wait on each other.
- The wait applies only to the first read of a key in a session with no snapshot.
- A node that does not know the option does not wait.

Two options of `session.set` make a write that cannot commit fail at once with
`aborted`, instead of after a retry loop. `withTransaction` then starts a new
attempt.

- `abortWhenDoomed`: the set fails when a live intent of another session refuses
  it and this session already read the key.
- `yieldToOlderReaders`: the set fails when an older session read the key and is
  still running. The older session can then commit. This option is experimental.

Both options apply to `session.set` only, and the server ignores them outside a
transaction.

## Commit timestamp and origin

`commitWithTimestamp` commits and returns the commit timestamp. Every write of the
transaction carries this timestamp, and so do its [watch](watches.md) events. The
timestamp is `HLC_ZERO` when the commit wrote no persistent key. HLC means hybrid
logical clock: a timestamp that combines wall-clock time with a counter.

```ts
await using session = await client.beginTransaction({ origin: 'nightly-cleanup' });
await session.delete('orders/42');
const { committed, commitTimestamp } = await session.commitWithTimestamp();
```

`origin` is a label of up to 64 characters. Every watch event of the transaction
carries it, so a watch consumer can tell background writes from user writes. The
server keeps the label only when it runs with `--transaction-origin-tags`.

A refused commit throws a `KahunaError`. Its message names the reason class, such
as `lostLock`, `decisionDeadline`, `sessionLost` or `sessionExpired`, and the reason
from the server.
