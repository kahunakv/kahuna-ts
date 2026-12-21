import type {
  Durability,
  HistoryHoldOperation,
  KeyValueResponseCode,
  RangeLockMode,
  RouteProvenance,
  SequenceResponseCode,
  TransactionPriority,
  WatchEventKind,
  WatchFrameType,
  WatchLagReason,
  WatchScopeKind,
} from './enums.js';
import type { HlcTimestamp } from './hlc.js';

/** A value the caller may hand to a write. `null` means "the key holds no value". */
export type ValueInput = string | Uint8Array | null;

/**
 * Lets the first transactional read of a key wait for a live write intent of another
 * transaction. A write intent is the provisional write a transaction stages on a key
 * before it commits.
 *
 * Without the wait, such a read pins the revision that the other transaction is
 * about to replace. A later write of the key by the reading transaction can then
 * commit only if the other transaction rolls back. With the wait, the read stops on
 * the server and runs again when the intent goes away: the holder commits, rolls
 * back, or its lease ends. The client does not poll.
 *
 * The wait applies only to a read in a transaction with no read timestamp, of a key
 * the transaction did not read or write before. In each of these cases the read
 * answers as a read without the wait does:
 *
 * - The wait reaches `limitMs`. The server also caps the wait.
 * - Too many reads already wait on the key or on the node.
 * - `holdsLocks` is true and the reading transaction is younger than the holder.
 *
 * Use the wait for a read that the transaction follows with a write of the same key.
 */
export interface KeyValueIntentWait {
  /** The maximum milliseconds the read waits. Zero or less turns the wait off. */
  readonly limitMs: number;
  /**
   * Whether the reading transaction already holds a write intent or a lock on any
   * key. The server cannot see the other keys of the transaction, so the caller
   * states it. A wrong value costs performance only. `true` when the correct value
   * is `false` gives up a wait the read could take. `false` when the correct value
   * is `true` can make two transactions wait on each other until the limit.
   */
  readonly holdsLocks: boolean;
}

/**
 * Advisory routing hint a response carries.
 *
 * A hint never changes an outcome. The node that receives a request resolves the
 * resource itself, so a stale hint costs one inter-node forward and nothing else.
 */
export interface RouteHint {
  readonly partitionId: number;
  readonly endpoint: string;
  readonly provenance: RouteProvenance;
  readonly generation: number;
}

/** What a lock currently holds, as the server reports it. */
export interface LockInfo {
  readonly owner: Uint8Array | null;
  readonly expires: HlcTimestamp;
  readonly fencingToken: number;
}

/** Result of an attempt to take a lock. */
export type LockAcquireResult = 'acquired' | 'conflicted' | 'error';

/** One row of a bucket or range scan. */
export interface ScanItem {
  readonly key: string;
  readonly value: Uint8Array | null;
  readonly revision: number;
  readonly lastModified: HlcTimestamp;
}

/** One page of a range scan. */
export interface RangePage {
  readonly items: ScanItem[];
  readonly nextCursor: string | null;
  readonly hasMore: boolean;
}

/** One entry of a batched write. */
export interface SetManyItem {
  readonly key: string;
  readonly value?: ValueInput;
  readonly compareValue?: ValueInput;
  readonly compareRevision?: number;
  readonly expiry?: number;
  readonly flags?: number;
  readonly durability?: Durability;
}

/** One entry of a batched delete. */
export interface DeleteManyItem {
  readonly key: string;
  readonly durability?: Durability;
}

/** One entry of a batched read. */
export interface GetManyItem {
  readonly key: string;
  readonly revision?: number;
  readonly durability?: Durability;
}

/** The server's answer for one key of a batched write or delete. */
export interface BatchWriteResult {
  readonly key: string;
  readonly type: KeyValueResponseCode;
  readonly revision: number;
  readonly lastModified: HlcTimestamp;
  readonly durability: Durability;
  readonly routeIndex: number;
  /**
   * The transaction whose write intent or lock a `mustRetry` item ran into.
   * Advisory: a caller can use it to abort a younger transaction at once instead
   * of retrying until its deadline. `HLC_ZERO` when the answer names no
   * holder, and always for a batched delete.
   */
  readonly holderTransactionId: HlcTimestamp;
}

/** The server's answer for one key of a batched read. */
export interface BatchReadResult extends Omit<BatchWriteResult, 'holderTransactionId'> {
  readonly value: Uint8Array | null;
}

/** A named parameter substituted into a transaction script. */
export interface ScriptParameter {
  readonly key: string;
  readonly value: string | null;
}

/** One value a transaction script produced. */
export interface ScriptResultValue {
  readonly key: string;
  readonly value: Uint8Array | null;
  readonly revision: number;
  readonly expires: HlcTimestamp;
  readonly lastModified: HlcTimestamp;
}

/** What running a transaction script produced. */
export interface ScriptResult {
  readonly type: KeyValueResponseCode;
  readonly servedFrom: string | null;
  readonly values: ScriptResultValue[];
  readonly timeElapsedMs: number;
}

/** The identity and lifetime settings of a transaction session. */
export interface TransactionOptions {
  /** Milliseconds the transaction may live once started. */
  timeout?: number;
  /**
   * Milliseconds this caller will queue for an admission slot when the server is at
   * its session ceiling. Zero asks for the server default. Kept apart from
   * {@link TransactionOptions.timeout}: a long-running transaction is not thereby
   * willing to wait a long time to begin.
   */
  admissionWaitMs?: number;
  locking?: import('./enums.js').TransactionLocking;
  asyncRelease?: boolean;
  autoCommit?: boolean;
  readValidation?: import('./enums.js').ReadValidation;
  decisionDurability?: import('./enums.js').DecisionDurability;
  /** Transaction-wide snapshot for reads. Zero reads the latest committed value. */
  readTimestamp?: HlcTimestamp;
  priority?: TransactionPriority;
  /**
   * Whether this transaction yields its point-key write intents to foreground
   * writers. Defaults to `'normal'`. Use `'yield'` for maintenance work that must
   * never make a foreground transaction fail. A yielding transaction may not hold
   * prefix or range locks, and the option applies to interactive sessions only.
   */
  conflictPolicy?: import('./enums.js').TransactionConflictPolicy;
  /**
   * A short label that names what produced this transaction's writes, such as a
   * schema rewrite or a cleanup sweep. Every prepared intent and every watch event of
   * the transaction carries it, so a change-feed consumer can tell maintenance writes
   * from user writes. At most 64 characters. The server keeps it only when the
   * cluster enables the setting `TransactionOriginTags`.
   */
  origin?: string;
}

/** Identity of one operation inside a transaction, for idempotent replay. */
export interface OperationId {
  readonly high: number;
  readonly low: number;
}

/** The operation id that carries no identity. */
export const NO_OPERATION_ID: OperationId = Object.freeze({ high: 0, low: 0 });

/**
 * Mints a fresh operation id.
 *
 * Both halves stay inside the safe integer range so the id survives JSON without a
 * `BigInt`. Two 53-bit halves give 106 bits of entropy, far past what a collision
 * inside one transaction would need.
 */
export function newOperationId(): OperationId {
  return { high: randomSafeInteger(), low: randomSafeInteger() };
}

function randomSafeInteger(): number {
  return Math.floor(Math.random() * Number.MAX_SAFE_INTEGER);
}

export function isOperationIdEmpty(id: OperationId | undefined): boolean {
  return id === undefined || (id.high === 0 && id.low === 0);
}

const MAX_INT32 = 2_147_483_647;

/**
 * The wire limit of an intent wait, in whole milliseconds. Zero means "no wait".
 * The wire field is a 32-bit integer, so a larger limit is capped. The server caps
 * the wait again with its own maximum.
 */
export function intentWaitLimit(wait: KeyValueIntentWait | undefined): number {
  const limitMs = wait?.limitMs ?? 0;
  if (!Number.isFinite(limitMs)) return limitMs > 0 ? MAX_INT32 : 0;
  if (limitMs < 1) return 0;
  return Math.min(Math.trunc(limitMs), MAX_INT32);
}

/** Everything a transactional call needs beyond its own arguments. */
export interface TransactionContext {
  readonly transactionId: HlcTimestamp;
  readonly coordinatorKey: string;
  readonly operationId: OperationId;
}

/** A sequence as the server holds it. */
export interface SequenceEntry {
  readonly name: string;
  readonly currentValue: number;
  readonly initialValue: number;
  readonly increment: number;
  readonly maxValue: number | null;
  /** Values this sequence reserves per commit, or null when the server-wide setting applies. */
  readonly blockSize: number | null;
  /**
   * How many times an update has deliberately broken this sequence's value stream.
   * Values that carry different incarnations come from separate streams, so the
   * sequence does not guarantee that they do not overlap.
   */
  readonly incarnation: number;
  readonly revision: number;
  readonly durability: 'persistent';
  readonly createdAt: HlcTimestamp;
  readonly updatedAt: HlcTimestamp;
}

/**
 * The change `updateSequence` applies to a sequence. Every field is optional: an
 * omitted field leaves that parameter as the sequence already has it.
 *
 * `maxValue` and `blockSize` are optional on the sequence too, so omitting one
 * cannot also mean "remove it". Each has a companion `remove*` flag that does.
 * The server rejects a value together with its own `remove*` flag.
 */
export interface SequenceUpdate {
  /** New reserved high-water mark. The next value issued is this plus the increment. */
  readonly currentValue?: number;
  /** New step between values. Must be positive. */
  readonly increment?: number;
  /** New recorded starting value. Descriptive only; it does not move the counter. */
  readonly initialValue?: number;
  /** New maximum. Must not be below the current value. */
  readonly maxValue?: number;
  /** Removes the maximum. */
  readonly removeMaxValue?: boolean;
  /** New per-sequence block size. Must be at least 1; `1` is gap-free at one commit per value. */
  readonly blockSize?: number;
  /** Removes the per-sequence block size, which returns the sequence to the server-wide setting. */
  readonly removeBlockSize?: boolean;
}

/** A block of sequence values reserved for the caller. */
export interface SequenceRange {
  readonly name: string;
  readonly start: number;
  readonly end: number;
  readonly count: number;
  readonly revision: number;
}

/** Arguments shared by the range read and the range lock. */
export interface RangeBounds {
  readonly prefix: string;
  readonly startKey?: string | null;
  readonly startInclusive?: boolean;
  readonly endKey?: string | null;
  readonly endInclusive?: boolean;
}

/** Arguments of a range lock. */
export interface RangeLockRequest extends RangeBounds {
  readonly mode?: RangeLockMode;
}

// ── Cluster and administration ───────────────────────────────────────────────

export interface ClusterMember {
  readonly endpoint: string;
  readonly nodeId: number;
  readonly role: string;
  readonly joinedVersion: number;
}

export interface ClusterMembership {
  readonly membershipVersion: number;
  readonly members: ClusterMember[];
  readonly localRole: string;
  readonly initialized: boolean;
}

export interface PartitionReplica {
  readonly endpoint: string;
  readonly role: string;
}

export interface PartitionPlacement {
  readonly partitionId: number;
  readonly state: string;
  readonly generation: number;
  readonly effectiveReplicationFactor: number;
  readonly hostedLocally: boolean;
  readonly replicas: PartitionReplica[];
}

export interface ClusterPlacement {
  readonly replicationFactor: number;
  readonly rebalancerEnabled: boolean;
  readonly initialized: boolean;
  readonly localEndpoint: string;
  readonly hostedPartitionCount: number;
  readonly partitions: PartitionPlacement[];
}

export interface ClusterLeaveResult {
  readonly left: boolean;
  readonly drained: boolean;
  /**
   * `Committed`, `NotAMember`, `RefusedInsufficientVoters`, `RefusedDrainInProgress`,
   * `DrainTimedOut`, `Evicted`, `NotInitialized`, `NoLeader` or `Timeout`.
   *
   * `Evicted` means that the cluster removed the node as a dead member while the
   * request was in flight. Nothing was evacuated, and auto-rejoin brings the node
   * back. Retry when the node is a member again.
   */
  readonly outcome: string;
  readonly membershipVersion: number;
  readonly retryable: boolean;
  readonly reason: string;
}

export interface SetReplicationFactorResult {
  readonly success: boolean;
  readonly status: string;
  readonly generation: number;
  readonly reason: string | null;
}

export interface RangeDescriptor {
  readonly startKey: string | null;
  readonly endKey: string | null;
  readonly partitionId: number;
  readonly generation: number;
}

export interface KeySpaceRanges {
  readonly keySpace: string;
  readonly routingMode: string;
  readonly descriptors: RangeDescriptor[];
}

export interface RangeMap {
  readonly initialized: boolean;
  readonly localEndpoint: string;
  readonly keySpaces: KeySpaceRanges[];
}

export interface RegisterKeyRangeResult {
  readonly success: boolean;
  readonly status: string;
  readonly seeded: boolean;
  readonly routingMode: string;
  readonly descriptorCount: number;
  readonly reason: string | null;
}

export interface RemoveKeyRangeResult {
  readonly success: boolean;
  readonly status: string;
  readonly routingMode: string;
  readonly descriptorCount: number;
  readonly reason: string | null;
}

export interface SplitRangeResult {
  readonly success: boolean;
  readonly status: string;
  readonly determinate: boolean;
  readonly newPartitionId: number;
  readonly newGeneration: number;
  readonly leaderHint: string | null;
  readonly reason: string | null;
}

export interface MergeRangesResult {
  readonly success: boolean;
  readonly status: string;
  readonly determinate: boolean;
  readonly merges: number;
  readonly leaderHint: string | null;
  readonly reason: string | null;
}

// ── Routing metadata ─────────────────────────────────────────────────────────

export interface RoutingRange {
  readonly startKey: string | null;
  readonly endKey: string | null;
  readonly partitionId: number;
  readonly generation: number;
}

export interface RoutingKeySpace {
  readonly keySpace: string;
  readonly routingMode: string;
  readonly ranges: RoutingRange[];
}

export interface PartitionLeader {
  readonly partitionId: number;
  readonly endpoint: string;
}

export interface RoutingMetadata {
  readonly initialized: boolean;
  readonly schemaVersion: number;
  readonly hashAlgorithm: string;
  readonly prefixSeparator: string;
  readonly groupSeparator: string;
  readonly hashPoolSize: number;
  readonly hashPartitionOffset: number;
  readonly sequenceStorageKeyFormat: string;
  readonly reservedKeyPrefix: string;
  readonly localEndpoint: string;
  readonly snapshotVersion: number;
  readonly coherent: boolean;
  readonly keySpaces: RoutingKeySpace[];
  readonly leaders: PartitionLeader[];
}

// ── Snapshot holds ───────────────────────────────────────────────────────────

export interface SnapshotHold {
  /**
   * `set` when the hold is registered. `snapshotHoldLimitReached` when the holder,
   * or the cluster, already holds the maximum number of holds.
   */
  readonly type: KeyValueResponseCode;
  readonly holdId: string;
  readonly leaseExpiry: HlcTimestamp;
}

export interface SnapshotFloor {
  readonly effectiveFloor: HlcTimestamp;
  readonly liveHolds: number;
}

// ── History holds ────────────────────────────────────────────────────────────

/**
 * A request to the history hold registry.
 *
 * A history hold keeps the log of one data partition on every replica from a
 * timestamp on, so a watch can resume from that timestamp on any replica. A hold
 * makes a resume likely, not certain.
 */
export interface HistoryHoldRequest {
  readonly operation: HistoryHoldOperation;
  /** Acquire: the holder. List: limits the list to this holder. */
  readonly holderId?: string | null;
  /** Acquire: the data partitions to hold, one hold each. */
  readonly partitions?: readonly number[] | null;
  /**
   * Acquire: the timestamp to hold from. Renew: the timestamp to move the holds to,
   * never below their current one. Zero keeps it.
   */
  readonly timestamp?: HlcTimestamp;
  /** Acquire and renew: the lease, in milliseconds from now. */
  readonly leaseMs?: number;
  /** Renew and release: the holds. */
  readonly holdIds?: readonly string[] | null;
}

/** One registered history hold. */
export interface HistoryHoldInfo {
  readonly holdId: string;
  readonly holderId: string;
  readonly partitionId: number;
  readonly timestamp: HlcTimestamp;
  readonly leaseExpiry: HlcTimestamp;
}

/**
 * The registry's answer.
 *
 * On success the type is `set` (acquire, renew), `deleted` (release) or `get`
 * (list), and `holds` lists the holds the request touched or found. A refusal is
 * `invalidInput`, `doesNotExist` (a named hold was released or purged, so its
 * history must be presumed reclaimed), `historyHoldLimitReached` or `mustRetry`.
 */
export interface HistoryHoldAnswer {
  readonly type: KeyValueResponseCode;
  readonly holds: HistoryHoldInfo[];
}

// ── Watches ──────────────────────────────────────────────────────────────────

/**
 * The keys a watch covers: one exact key, a prefix, or a half-open key interval
 * inside one key space. Build one with `watchKey`, `watchPrefix` or `watchRange`.
 */
export interface WatchScope {
  readonly kind: WatchScopeKind;
  /** The exact key, the prefix, or the key space of a range. */
  readonly value: string;
  /** Inclusive lower bound of a range. Null is unbounded. */
  readonly startKey: string | null;
  /** Exclusive upper bound of a range. Null is unbounded. */
  readonly endKey: string | null;
}

/**
 * A request to watch a scope.
 *
 * To resume, give `resumeFrom` or `resumePartitions`: the node replays every
 * retained event above the cursor before the live events. The cursor is the last
 * progress watermark the consumer received for the partition, not the timestamp of
 * its last event. The node delivers no event and no watermark at or below the cursor
 * on that partition. A resume needs the commit admission window on every node.
 */
export interface WatchRequest {
  readonly scope: WatchScope;
  /** Must be `persistent`: an ephemeral write is never replicated. */
  readonly durability?: Durability;
  /** Drops the value from every event. The key, kind, revision and timestamps stay. */
  readonly keysOnly?: boolean;
  /** Frames the node buffers for a slow reader. Zero takes the node's default. */
  readonly capacity?: number;
  /** Limits the watch to these partitions of the scope. Null watches every one. */
  readonly partitions?: readonly number[] | null;
  /** Replays from here on every partition `resumePartitions` does not name. Zero is live only. */
  readonly resumeFrom?: HlcTimestamp;
  /** A cursor per partition. It overrides `resumeFrom` for the partitions it names. */
  readonly resumePartitions?: ReadonlyMap<number, HlcTimestamp> | null;
}

/**
 * One committed mutation of a key, as a watch reports it.
 *
 * Delivery is at-least-once. For one key, the first delivery of each mutation
 * arrives in commit order: each mutation of a key has a later commit timestamp than
 * the one before it, an extend included. A repeat of an older mutation can arrive
 * later, for example after a resume. A consumer keeps the last event it applied for
 * each key, and drops an event that `watchEventSupersedes` does not report as later.
 * The revision alone does not identify a mutation: an extend keeps it, and so does a
 * set with no revision.
 */
export interface WatchEvent {
  readonly key: string;
  readonly kind: WatchEventKind;
  /** Null for a delete, an extend and a keys-only watch. */
  readonly value: Uint8Array | null;
  readonly revision: number;
  readonly expires: HlcTimestamp;
  /** The transaction's commit timestamp, or the write's last-modified timestamp outside one. */
  readonly commitTimestamp: HlcTimestamp;
  /** `HLC_ZERO` for a write outside a transaction. */
  readonly transactionId: HlcTimestamp;
  /** The data partition whose log carried the mutation. */
  readonly partitionId: number;
  /** What produced the transaction that wrote the key. Null for an ordinary write. */
  readonly origin: string | null;
}

/** The replicas of one partition, as a node that refused a watch names them. */
export interface WatchRoute {
  readonly partitionId: number;
  /** True when the node that answered hosts the partition. */
  readonly hostedHere: boolean;
  /** Advertised client endpoints, the believed leader first. */
  readonly endpoints: string[];
}

/** One frame of a watch. `type` says which of the other fields carry data. */
export interface WatchFrame {
  readonly type: WatchFrameType;
  /** The partition the frame is about, or -1 for the whole watch. */
  readonly partitionId: number;
  /** Set for an `event` frame. */
  readonly event: WatchEvent | null;
  /**
   * The watermark of a `progress` frame, or the last watermark a `lagged` frame can
   * vouch for (`HLC_ZERO` when none was sent).
   */
  readonly timestamp: HlcTimestamp;
  /** Set for a `transactionEnd` frame. */
  readonly transactionId: HlcTimestamp;
  /** Set for a `lagged` frame. */
  readonly lagReason: WatchLagReason;
  /** Set for a `refused` frame. */
  readonly refusal: KeyValueResponseCode;
  /** For an `opened` frame: the partitions the watch is registered on. */
  readonly partitions: number[];
  /** For a `refused` frame with `doesNotExist`: where each partition is hosted. */
  readonly routes: WatchRoute[];
}

// ── Backups ──────────────────────────────────────────────────────────────────

export interface BackupInfo {
  readonly backupId: string;
  readonly formatVersion: number;
  readonly type: string;
  readonly createdAtUtc: string;
  readonly parentBackupId: string | null;
  readonly partitionCount: number;
  readonly clusterId: string | null;
  readonly coordinatorNode: string | null;
  readonly requestedKind: string | null;
  readonly actualKind: string | null;
  readonly substitutionReason: string | null;
  readonly isInvalid: boolean;
  readonly isIncomplete: boolean;
  readonly invalidReason: string | null;
  readonly minRecoverablePhysicalMs: number | null;
  readonly maxRecoverablePhysicalMs: number | null;
}

export interface RestoreResult {
  readonly targetDir: string;
  readonly partitionsRestored: number;
  readonly entriesApplied: number;
  readonly lastAppliedPhysicalMs: number;
  readonly chain: BackupInfo[];
  readonly outcome: string;
  readonly minRecoverablePhysicalMs: number;
  readonly maxRecoverablePhysicalMs: number;
}

export interface BackupGcDeletion {
  readonly backupId: string;
  readonly type: string;
  readonly createdAtUtc: string;
  readonly bytes: number;
  readonly reason: string;
}

export interface BackupGcOrphan {
  readonly name: string;
  readonly isDirectory: boolean;
  readonly reason: string;
}

export interface BackupGcResult {
  readonly applied: boolean;
  readonly bytesReclaimed: number;
  readonly retentionDeletions: BackupGcDeletion[];
  readonly orphanReclamations: BackupGcOrphan[];
}

// ── Transport-level results ──────────────────────────────────────────────────

export interface LockAcquisition {
  readonly result: LockAcquireResult;
  readonly fencingToken: number;
  readonly servedFrom: string | null;
}

export interface WriteOutcome {
  readonly success: boolean;
  readonly revision: number;
  readonly timeElapsedMs: number;
  /**
   * The record anchor of the transaction that the write belongs to: the first
   * confirmed persistent key that the transaction modified. Absent or null when the
   * transaction has no anchor yet, for a call that is not a transactional write, and
   * from a node that predates the field.
   */
  readonly recordAnchorKey?: string | null;
}

export interface ReadOutcome extends WriteOutcome {
  readonly value: Uint8Array | null;
  readonly lastModified: HlcTimestamp;
}

export interface ExtendOutcome {
  readonly extended: boolean;
  readonly fencingToken: number;
}

export interface BatchOutcome<T> {
  readonly items: T[];
  readonly timeElapsedMs: number;
}

export interface DeleteManyOutcome extends BatchOutcome<BatchWriteResult> {
  /** One anchor for the whole batch. See {@link WriteOutcome.recordAnchorKey}. */
  readonly recordAnchorKey?: string | null;
}

export interface SequenceOutcome {
  readonly type: SequenceResponseCode;
  readonly entry: SequenceEntry | null;
  readonly revision: number;
  readonly timeElapsedMs: number;
}

export interface SequenceAllocationOutcome {
  readonly type: SequenceResponseCode;
  readonly allocation: SequenceRange;
  readonly timeElapsedMs: number;
}

export interface TransactionStart {
  readonly url: string;
  readonly transactionId: HlcTimestamp;
}

export interface TransactionCommit {
  readonly committed: boolean;
  readonly recordAnchorKey: string | null;
  /**
   * The transaction's commit timestamp. `HLC_ZERO` when the commit wrote no
   * persistent key through the durable path, or the node predates the field.
   */
  readonly commitTimestamp: HlcTimestamp;
}
