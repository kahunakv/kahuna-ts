import { isTransientKeyValueCode, type Durability } from '../enums.js';
import { isKahunaError } from '../errors.js';
import type { BatchOutcome, BatchWriteResult, ScanItem } from '../types.js';
import type { ClientEndpoints } from './endpoints.js';
import { classifyFailure } from './failure.js';
import { delay, monotonicNow } from './retry.js';
import type { CallOptions, RouteSink, TransactionalCallOptions, Transport } from './transport.js';

/** How long an operation keeps trying while no endpoint answers at all. */
const UNREACHABLE_GRACE_MS = 5_000;

const FIRST_DELAY_MS = 25;

const MAX_DELAY_MS = 500;

/**
 * When an operation may run again.
 *
 * - `notSent`: only when the request did not reach a node.
 * - `refusals`: also when a node answered that the operation must be retried.
 * - `always`: also after a transport failure with an unknown result.
 */
type Repeat = 'notSent' | 'refusals' | 'always';

/** A write in a transaction is repeated by the transaction loop, from its start. */
const forWrite = (options?: TransactionalCallOptions): Repeat =>
  options?.transaction === undefined ? 'refusals' : 'notSent';

const forRead = (options?: TransactionalCallOptions): Repeat =>
  options?.transaction === undefined ? 'always' : 'notSent';

/**
 * The record anchor names the durable decision of the transaction, so a second commit
 * or rollback that carries it reads that decision.
 */
const forFinalize = (recordAnchorKey: string | null): Repeat =>
  recordAnchorKey === null ? 'notSent' : 'always';

const isRefusedSequence = (outcome: { type: string }): boolean => outcome.type === 'mustRetry';

const hasRefusedItem = (outcome: BatchOutcome<{ type: BatchWriteResult['type'] }>): boolean =>
  outcome.items.some((item) => isTransientKeyValueCode(item.type));

const isRefusal = (error: unknown): boolean =>
  isKahunaError(error) && (error.code === 'mustRetry' || error.code === 'waitingForReplication');

/**
 * Repeats an operation that a node did not complete, so an application does not write
 * its own retry loop for a node that is down or for an election.
 *
 * - A node did not answer: the operation goes to the next endpoint at once. When no
 *   endpoint answers, the client keeps trying for a few seconds, which covers the
 *   restart of a node.
 * - A node answered that the operation must be retried, for example while the nodes
 *   elect a leader: the operation is sent again after a delay that grows, until the
 *   retry timeout ends.
 *
 * An operation is repeated only when a second run is safe:
 *
 * - A read can always run again.
 * - A lock call carries the token of its owner, so a node that already granted the lock
 *   answers with the same grant.
 * - A sequence allocation can always run again. Without an idempotency key, a second
 *   run can skip values and never returns a value twice. The values of a failed
 *   allocation are lost in any case.
 * - Any other write runs again after a transport failure only when the request did not
 *   reach a node. When its result is unknown the failure goes to the caller, because a
 *   second run could overwrite a newer value.
 * - The update of a sequence is not repeated after a refusal, because a second run
 *   could return the sequence to values it already issued.
 *
 * The calls that administer the cluster, its ranges and its backups pass through. A
 * watch opens and resumes with its own loop.
 */
export class RetryingTransport implements Transport {
  constructor(
    private readonly inner: Transport,
    private readonly endpoints: ClientEndpoints,
    /** Zero makes at most one attempt on each endpoint and never waits. */
    private readonly retryTimeoutMs: number,
  ) {}

  get kind(): Transport['kind'] {
    return this.inner.kind;
  }

  get routeSink(): RouteSink | null {
    return this.inner.routeSink;
  }

  set routeSink(sink: RouteSink | null) {
    this.inner.routeSink = sink;
  }

  close(): Promise<void> {
    return this.inner.close();
  }

  // ── Plumbing ───────────────────────────────────────────────────────────────

  /**
   * Runs one operation until it completes, fails for a reason a repeat cannot change,
   * or uses its time. `refused` reads a refusal out of a result, for the operations
   * that return it instead of throwing it.
   */
  private async run<T>(
    url: string,
    repeat: Repeat,
    signal: AbortSignal | undefined,
    call: (node: string) => Promise<T>,
    refused?: (result: T) => boolean,
  ): Promise<T> {
    const budget = new RetryBudget(this.retryTimeoutMs);
    let node = this.endpoints.prefer(url);

    for (;;) {
      let wait: number | null;

      try {
        const result = await call(node);
        if (repeat === 'notSent' || !refused?.(result)) return result;

        wait = budget.afterRefusal();
        if (wait === null) return result;
      } catch (error) {
        wait = this.waitAfter(error, node, repeat, budget, signal);
        if (wait === null) throw error;
      }

      if (wait > 0) await delay(wait, signal);
      node = this.endpoints.next(node);
    }
  }

  /** The wait before the next attempt, or null when the error goes to the caller. */
  private waitAfter(
    error: unknown,
    node: string,
    repeat: Repeat,
    budget: RetryBudget,
    signal: AbortSignal | undefined,
  ): number | null {
    if (signal?.aborted) return null;
    if (isRefusal(error)) return repeat === 'notSent' ? null : budget.afterRefusal();

    const failure = classifyFailure(error);
    if (failure === 'none') return null;

    this.endpoints.reportFailure(node);

    if (failure === 'unknown' && repeat !== 'always') return null;
    return budget.afterFailure(this.endpoints.count);
  }

  /**
   * Runs a many-key write, and sends again only the items that a node refused, because
   * the other items already have their result.
   *
   * An item that is still refused when the time ends keeps the refusal as its result. So
   * does an item whose repeat failed: its outcome is not known, and the results of the
   * other items must reach the caller.
   */
  private async runItems<I extends { key: string; durability?: Durability }, O extends BatchOutcome<BatchWriteResult>>(
    url: string,
    items: readonly I[],
    signal: AbortSignal | undefined,
    call: (node: string, items: readonly I[]) => Promise<O>,
  ): Promise<O> {
    const first = await this.run(url, 'notSent', signal, (node) => call(node, items));
    if (!hasRefusedItem(first)) return first;

    const budget = new RetryBudget(this.retryTimeoutMs);
    const settled: BatchWriteResult[] = [];
    let timeElapsedMs = 0;
    let refused: BatchWriteResult[] = [];
    let node = url;

    const collect = (outcome: BatchOutcome<BatchWriteResult>): void => {
      timeElapsedMs += outcome.timeElapsedMs;
      refused = [];
      for (const item of outcome.items) {
        (isTransientKeyValueCode(item.type) ? refused : settled).push(item);
      }
    };

    collect(first);

    while (refused.length > 0) {
      const keys = new Set(refused.map(itemId));
      const pending = items.filter((item) => keys.has(itemId(item)));

      // A batch can hold the same key twice, and then a refusal does not say which of
      // the two items it is for.
      if (pending.length !== refused.length) break;

      const wait = budget.afterRefusal();
      if (wait === null) break;

      await delay(wait, signal);
      node = this.endpoints.next(node);

      try {
        collect(await this.run(node, 'notSent', signal, (target) => call(target, pending)));
      } catch (error) {
        if (classifyFailure(error) === 'none') throw error;
        break;
      }
    }

    return { ...first, items: [...settled, ...refused], timeElapsedMs };
  }

  // ── Locks ──────────────────────────────────────────────────────────────────

  acquireLock: Transport['acquireLock'] = (url, ...args) =>
    this.run(url, 'always', args[4]?.signal, (node) => this.inner.acquireLock(node, ...args));

  releaseLock: Transport['releaseLock'] = (url, ...args) =>
    this.run(url, 'always', args[3]?.signal, (node) => this.inner.releaseLock(node, ...args));

  extendLock: Transport['extendLock'] = (url, ...args) =>
    this.run(url, 'always', args[4]?.signal, (node) => this.inner.extendLock(node, ...args));

  getLock: Transport['getLock'] = (url, ...args) =>
    this.run(url, 'always', args[2]?.signal, (node) => this.inner.getLock(node, ...args));

  // ── Key/value point operations ────────────────────────────────────────────

  set: Transport['set'] = (url, ...args) =>
    this.run(url, forWrite(args[5]), args[5]?.signal, (node) => this.inner.set(node, ...args));

  compareValueAndSet: Transport['compareValueAndSet'] = (url, ...args) =>
    this.run(url, forWrite(args[5]), args[5]?.signal, (node) =>
      this.inner.compareValueAndSet(node, ...args),
    );

  compareRevisionAndSet: Transport['compareRevisionAndSet'] = (url, ...args) =>
    this.run(url, forWrite(args[5]), args[5]?.signal, (node) =>
      this.inner.compareRevisionAndSet(node, ...args),
    );

  get: Transport['get'] = (url, ...args) =>
    this.run(url, forRead(args[3]), args[3]?.signal, (node) => this.inner.get(node, ...args));

  exists: Transport['exists'] = (url, ...args) =>
    this.run(url, forRead(args[3]), args[3]?.signal, (node) => this.inner.exists(node, ...args));

  delete: Transport['delete'] = (url, ...args) =>
    this.run(url, forWrite(args[2]), args[2]?.signal, (node) => this.inner.delete(node, ...args));

  extend: Transport['extend'] = (url, ...args) =>
    this.run(url, forWrite(args[3]), args[3]?.signal, (node) => this.inner.extend(node, ...args));

  // ── Key/value batches ──────────────────────────────────────────────────────

  setMany: Transport['setMany'] = (url, items, options) =>
    this.runItems(url, items, options?.signal, (node, pending) =>
      this.inner.setMany(node, pending, options),
    );

  deleteMany: Transport['deleteMany'] = (url, items, options) =>
    options?.transaction === undefined
      ? this.runItems(url, items, options?.signal, (node, pending) =>
          this.inner.deleteMany(node, pending, options),
        )
      : this.run(url, 'notSent', options.signal, (node) =>
          this.inner.deleteMany(node, items, options),
        );

  getMany: Transport['getMany'] = (url, ...args) =>
    this.run(
      url,
      forRead(args[1]),
      args[1]?.signal,
      (node) => this.inner.getMany(node, ...args),
      hasRefusedItem,
    );

  existsMany: Transport['existsMany'] = (url, ...args) =>
    this.run(
      url,
      forRead(args[1]),
      args[1]?.signal,
      (node) => this.inner.existsMany(node, ...args),
      hasRefusedItem,
    );

  // ── Scans ──────────────────────────────────────────────────────────────────

  getByBucket: Transport['getByBucket'] = (url, ...args) =>
    this.run(url, forRead(args[2]), args[2]?.signal, (node) =>
      this.inner.getByBucket(node, ...args),
    );

  scanAllByPrefix: Transport['scanAllByPrefix'] = (url, ...args) =>
    this.run(url, forRead(args[2]), args[2]?.signal, (node) =>
      this.inner.scanAllByPrefix(node, ...args),
    );

  getByRange: Transport['getByRange'] = (url, ...args) =>
    this.run(url, forRead(args[3]), args[3]?.signal, (node) =>
      this.inner.getByRange(node, ...args),
    );

  /**
   * Opens the scan on another endpoint when the first one fails before it returns an
   * item. A later failure goes to the caller, because a scan with no snapshot could then
   * return a key twice or skip one.
   */
  async *scanByRange(
    ...[url, ...args]: Parameters<Transport['scanByRange']>
  ): AsyncIterable<ScanItem> {
    const options = args[3];
    const budget = new RetryBudget(this.retryTimeoutMs);
    let node = this.endpoints.prefer(url);

    for (;;) {
      let returned = false;
      let wait: number | null;

      try {
        for await (const item of this.inner.scanByRange(node, ...args)) {
          returned = true;
          yield item;
        }
        return;
      } catch (error) {
        wait = returned
          ? null
          : this.waitAfter(error, node, forRead(options), budget, options?.signal);
        if (wait === null) throw error;
      }

      if (wait > 0) await delay(wait, options?.signal);
      node = this.endpoints.next(node);
    }
  }

  openWatch: Transport['openWatch'] = (...args) => this.inner.openWatch(...args);

  // ── Transaction locks ──────────────────────────────────────────────────────

  acquireExclusiveLock: Transport['acquireExclusiveLock'] = (url, ...args) =>
    this.run(url, 'notSent', args[3].signal, (node) =>
      this.inner.acquireExclusiveLock(node, ...args),
    );

  acquireExclusivePrefixLock: Transport['acquireExclusivePrefixLock'] = (url, ...args) =>
    this.run(url, 'notSent', args[3].signal, (node) =>
      this.inner.acquireExclusivePrefixLock(node, ...args),
    );

  releaseExclusivePrefixLock: Transport['releaseExclusivePrefixLock'] = (url, ...args) =>
    this.run(url, 'notSent', args[2].signal, (node) =>
      this.inner.releaseExclusivePrefixLock(node, ...args),
    );

  acquireRangeLock: Transport['acquireRangeLock'] = (url, ...args) =>
    this.run(url, 'notSent', args[4].signal, (node) => this.inner.acquireRangeLock(node, ...args));

  releaseRangeLock: Transport['releaseRangeLock'] = (url, ...args) =>
    this.run(url, 'notSent', args[2].signal, (node) => this.inner.releaseRangeLock(node, ...args));

  // ── Transactions ───────────────────────────────────────────────────────────

  executeScript: Transport['executeScript'] = (url, ...args) =>
    this.run(url, 'refusals', args[4]?.signal, (node) => this.inner.executeScript(node, ...args));

  startTransaction: Transport['startTransaction'] = (url, ...args) =>
    this.run(url, 'always', args[2]?.signal, (node) => this.inner.startTransaction(node, ...args));

  commitTransaction: Transport['commitTransaction'] = (url, ...args) =>
    this.run(url, forFinalize(args[2]), args[3]?.signal, (node) =>
      this.inner.commitTransaction(node, ...args),
    );

  rollbackTransaction: Transport['rollbackTransaction'] = (url, ...args) =>
    this.run(url, forFinalize(args[2]), args[3]?.signal, (node) =>
      this.inner.rollbackTransaction(node, ...args),
    );

  // ── Sequences ──────────────────────────────────────────────────────────────

  createSequence: Transport['createSequence'] = (url, ...args) =>
    this.run(
      url,
      'refusals',
      args[5]?.signal,
      (node) => this.inner.createSequence(node, ...args),
      isRefusedSequence,
    );

  updateSequence: Transport['updateSequence'] = (url, ...args) =>
    this.run(url, 'notSent', args[2]?.signal, (node) => this.inner.updateSequence(node, ...args));

  getSequence: Transport['getSequence'] = (url, ...args) =>
    this.run(
      url,
      'always',
      args[1]?.signal,
      (node) => this.inner.getSequence(node, ...args),
      isRefusedSequence,
    );

  nextSequenceValue: Transport['nextSequenceValue'] = (url, ...args) =>
    this.run(
      url,
      'always',
      args[2]?.signal,
      (node) => this.inner.nextSequenceValue(node, ...args),
      isRefusedSequence,
    );

  reserveSequenceRange: Transport['reserveSequenceRange'] = (url, ...args) =>
    this.run(
      url,
      'always',
      args[3]?.signal,
      (node) => this.inner.reserveSequenceRange(node, ...args),
      isRefusedSequence,
    );

  deleteSequence: Transport['deleteSequence'] = (url, ...args) =>
    this.run(
      url,
      'refusals',
      args[1]?.signal,
      (node) => this.inner.deleteSequence(node, ...args),
      isRefusedSequence,
    );

  // ── Key ranges and cluster ─────────────────────────────────────────────────

  registerKeyRange: Transport['registerKeyRange'] = (...args) =>
    this.inner.registerKeyRange(...args);

  removeKeyRange: Transport['removeKeyRange'] = (...args) => this.inner.removeKeyRange(...args);

  getRanges: Transport['getRanges'] = (...args) => this.inner.getRanges(...args);

  splitRange: Transport['splitRange'] = (...args) => this.inner.splitRange(...args);

  mergeRanges: Transport['mergeRanges'] = (...args) => this.inner.mergeRanges(...args);

  getRoutingMetadata: Transport['getRoutingMetadata'] = (...args) =>
    this.inner.getRoutingMetadata(...args);

  getClusterMembership: Transport['getClusterMembership'] = (url, options?: CallOptions) =>
    this.run(url, 'always', options?.signal, (node) =>
      this.inner.getClusterMembership(node, options),
    );

  getClusterPlacement: Transport['getClusterPlacement'] = (...args) =>
    this.inner.getClusterPlacement(...args);

  leaveCluster: Transport['leaveCluster'] = (...args) => this.inner.leaveCluster(...args);

  setReplicationFactor: Transport['setReplicationFactor'] = (...args) =>
    this.inner.setReplicationFactor(...args);

  // ── Snapshot and history holds ─────────────────────────────────────────────

  acquireSnapshotHold: Transport['acquireSnapshotHold'] = (url, ...args) =>
    this.run(url, 'notSent', args[3]?.signal, (node) =>
      this.inner.acquireSnapshotHold(node, ...args),
    );

  renewSnapshotHold: Transport['renewSnapshotHold'] = (url, ...args) =>
    this.run(url, 'notSent', args[2]?.signal, (node) =>
      this.inner.renewSnapshotHold(node, ...args),
    );

  releaseSnapshotHold: Transport['releaseSnapshotHold'] = (url, ...args) =>
    this.run(url, 'notSent', args[1]?.signal, (node) =>
      this.inner.releaseSnapshotHold(node, ...args),
    );

  getSnapshotFloor: Transport['getSnapshotFloor'] = (url, options) =>
    this.run(url, 'always', options?.signal, (node) => this.inner.getSnapshotFloor(node, options));

  historyHold: Transport['historyHold'] = (url, ...args) =>
    this.run(url, 'notSent', args[1]?.signal, (node) => this.inner.historyHold(node, ...args));

  // ── Backups ────────────────────────────────────────────────────────────────

  takeFullBackup: Transport['takeFullBackup'] = (...args) => this.inner.takeFullBackup(...args);

  takeIncrementalBackup: Transport['takeIncrementalBackup'] = (...args) =>
    this.inner.takeIncrementalBackup(...args);

  takeCoordinatedBackup: Transport['takeCoordinatedBackup'] = (...args) =>
    this.inner.takeCoordinatedBackup(...args);

  listBackups: Transport['listBackups'] = (...args) => this.inner.listBackups(...args);

  getBackupChain: Transport['getBackupChain'] = (...args) => this.inner.getBackupChain(...args);

  restore: Transport['restore'] = (...args) => this.inner.restore(...args);

  collectBackupGarbage: Transport['collectBackupGarbage'] = (...args) =>
    this.inner.collectBackupGarbage(...args);
}

function itemId(item: { key: string; durability?: Durability }): string {
  return `${item.durability ?? 'persistent'} ${item.key}`;
}

/**
 * The time and the attempts one operation used. It starts at the first failure, so an
 * operation that succeeds reads no clock.
 */
class RetryBudget {
  private started: number | null = null;

  private unreachableSince = 0;

  /** Endpoints in a row that did not answer. */
  private unanswered = 0;

  private waits = 0;

  constructor(private readonly timeoutMs: number) {}

  /** The wait before the next attempt, or null when the time is used. */
  afterRefusal(): number | null {
    this.unanswered = 0;
    return this.takeWait();
  }

  /** Like {@link afterRefusal}. Zero while there is an endpoint that was not tried. */
  afterFailure(endpointCount: number): number | null {
    this.unanswered++;
    if (this.unanswered === 1) this.unreachableSince = monotonicNow();
    if (this.unanswered < endpointCount) return 0;
    if (monotonicNow() - this.unreachableSince >= UNREACHABLE_GRACE_MS) return null;
    return this.takeWait();
  }

  private takeWait(): number | null {
    this.started ??= monotonicNow();

    const left = this.timeoutMs - (monotonicNow() - this.started);
    if (left <= 0) return null;

    const ceiling = Math.min(MAX_DELAY_MS, FIRST_DELAY_MS * 2 ** Math.min(this.waits++, 5));
    // A random part keeps the callers that failed together from coming back together.
    return Math.max(1, Math.min(ceiling * (0.5 + Math.random() * 0.5), left));
  }
}
