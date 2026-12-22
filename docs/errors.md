# Errors, cancellation and numbers

## Errors

Every protocol failure is a `KahunaError`. Check its `domain` before its `code`,
because the three code families share several names.

```ts
import { KahunaError, isKeyValueCode } from 'kahuna-client';

try {
  await client.set('', 'value');
} catch (error) {
  if (error instanceof KahunaError) {
    console.log(error.domain, error.code); // 'keyValue' 'invalidInput'
  }
}

// The node is overloaded, and the client does not repeat this one. Wait before you try again.
if (isKeyValueCode(error, 'admissionRefused')) await backOff();
```

An answer from the server is not an error. A write that a condition rejected, and
a read of a key with no value, both return an entry with `success` false.

### Automatic retries

The client repeats an operation when a second run is safe, so you do not need a retry
loop for an election or for a node that is down:

- **A node does not answer.** The operation goes to the next endpoint at once. When no
  endpoint answers, the client keeps trying for 5 seconds. Give the client every node
  as an endpoint. With one endpoint it can only wait for that node.
- **A node answers `mustRetry`.** The client sends the operation again until
  `retryTimeoutMs` ends. An election is the usual cause.

A connection can break after a request left. The client then does not know if the
node ran it:

| Operation | Repeated when the result is unknown |
| --- | --- |
| Reads and scans | Yes. A scan stops being repeated when it returned its first item. |
| Lock acquire, extend and release | Yes. The owner token makes the second call safe. |
| Sequence allocations | Yes. Without an idempotency key, values can be skipped. No value is returned twice. |
| Commit and rollback | Yes, when the session has a [record anchor](transactions.md#when-the-session-node-is-lost). |
| Other writes, deletes and scripts | No. The connection error reaches you. |

A plain write is not repeated because the second run could overwrite a newer value of
another client. If you get a connection error from a write, read the key before you
write again, or write with `compareRevisionAndSet`.

`updateSequence` is never repeated after a `mustRetry` answer.

`setMany` and `deleteMany` send again only the items that a node refused.

Set `retryTimeoutMs` to `0` to turn the waits off. Each operation then makes at most
one attempt on each endpoint. An `AbortSignal` ends the repeats at any time.

### Mutation limit

A [transaction session](transactions.md#sessions) can write a limited number of
keys and hold a limited number of locks. Past the limit, the operation fails with
`transactionMutationLimitReached`.

- The session stays open. You can commit what it holds, or roll it back.
- Do not retry the operation. It fails again.
- Split the work into smaller transactions.

### Storage damage

The code `storageCorrupt` means that the store of the node found damage, such as a
checksum mismatch in a file it read. The node served nothing from the damaged store.
Key/value calls and lock calls can both fail with this code.

- Do not retry against the same node. A retry gets the same answer until an
  operator repairs or replaces the store.
- When the leadership of the partition moves to a healthy replica, calls succeed
  there.
- A partition with one replica stays unavailable until the repair.

### Snapshot too old

The code `snapshotTooOld` means that a snapshot read asked for a timestamp below
the history that the node still keeps. Revision retention deleted revisions that
the read can need, and no snapshot hold kept them.

- Do not retry at the same timestamp. That history is gone.
- Read again at a newer timestamp.
- For a long read, take a [snapshot hold](cluster.md) before the read, and keep it
  until the read ends.

## Cancellation

Every method takes an `AbortSignal`:

```ts
await client.get('key', { signal: AbortSignal.timeout(2_000) });
```

A call with no signal gets the `defaultOperationTimeoutMs` deadline (30 seconds by
default). An unresponsive node fails the call and does not hang it.

## Numbers

Revisions, fencing tokens and sequence values are 64-bit integers on the wire. The
client returns them as JavaScript numbers.

A JavaScript number is exact up to `Number.MAX_SAFE_INTEGER`
(9,007,199,254,740,991). A larger value loses precision. Kahuna counters do not
reach this range in practice. A sequence with a `maxValue` above it can.
