// Copyright 2025 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

import { randomUUID } from 'node:crypto';
import {
  type NativeClient,
  type GetResult as NativeGetResult,
  type Notification as NativeNotification,
  type Version as NativeVersion,
  connect as nativeConnect,
  TokenCache,
} from '../native/index.js';
import type { Authentication } from './auth.js';
import {
  InvalidOptionsError,
  KeyNotFoundError,
  OxiaError,
  SessionNotFoundError,
  UnexpectedVersionIdError,
} from './exceptions.js';
import { resolveHeartbeatIntervalMs } from './internal/sessions.js';
import {
  type CloseableAsyncIterable,
  type ComparisonType,
  type GetResult,
  type Notification,
  type NotificationType,
  type PutResult,
  Version,
} from './types.js';

export interface OxiaClientOptions {
  /** Oxia namespace. Defaults to `default`. */
  namespace?: string;
  /** Timeout for the initial shard-assignment fetch, in ms. Defaults to 30_000. */
  initTimeoutMs?: number;
  /**
   * Session timeout in milliseconds for ephemeral records. Must be at
   * least 2000ms when `heartbeatIntervalMs` is left unset. Default: 30_000.
   */
  sessionTimeoutMs?: number;
  /**
   * Heartbeat cadence for keeping sessions alive. Must be < `sessionTimeoutMs`.
   * If unset, defaults to `max(sessionTimeoutMs / 10, 2000ms)`, capped at
   * `sessionTimeoutMs - 1`. {@link OxiaClient.connect} rejects with a
   * `RangeError` when this, or `sessionTimeoutMs`, is out of range.
   */
  heartbeatIntervalMs?: number;
  /**
   * Client identity tag stored on every ephemeral record this client
   * creates. If unset, a random UUID hex is generated.
   */
  clientIdentifier?: string;
  /**
   * Deadline applied to every operation that completes (put, get, delete,
   * deleteRange, list, session management). Subscriptions (notifications,
   * sequence updates) and the records of a `rangeScan` are left unbounded.
   * Default: 30_000.
   */
  requestTimeoutMs?: number;
  /**
   * Optional {@link Authentication} implementation that supplies the bearer
   * token the client presents to the server. The credentials must be a
   * single `authorization: Bearer <token>` entry: see
   * {@link Authentication.generateCredentials}.
   */
  authentication?: Authentication;
}

/** Options for {@link OxiaClient.put}. */
export interface PutOptions {
  /**
   * Override shard routing: records sharing the same `partitionKey` are
   * co-located on the same shard regardless of their record keys.
   */
  partitionKey?: string;
  /**
   * Make the write conditional on the current server-side version.
   * Pass {@link EXPECTED_RECORD_DOES_NOT_EXIST} to assert the key is
   * new. If the server's version does not match, the put fails with
   * {@link UnexpectedVersionIdError}.
   */
  expectedVersionId?: number;
  /**
   * If true, the record is tied to this client's session on its shard
   * and is automatically removed when the session closes or expires.
   */
  ephemeral?: boolean;
  /**
   * Secondary index entries to attach to the record, as
   * `{ indexName: secondaryKey }`. The entries stay in sync with the
   * record: overwrites replace the old secondary keys, and deletes
   * remove them.
   */
  secondaryIndexes?: Record<string, string>;
  /**
   * Request server-assigned sequential suffixes for the key. Each
   * delta advances a server-maintained counter (one counter per level
   * of nesting) and produces zero-padded suffix(es) joined with `-`.
   * Requires `partitionKey` and is incompatible with `expectedVersionId`.
   *
   * @example
   * ```ts
   * // first put  -> key "a-00000000000000000001"
   * // second put -> key "a-00000000000000000002"
   * await client.put('a', 'v', { sequenceKeysDeltas: [1], partitionKey: 'p' });
   * ```
   */
  sequenceKeysDeltas?: number[];
}

/** Options for {@link OxiaClient.delete}. */
export interface DeleteOptions {
  /** Override shard routing (see {@link PutOptions.partitionKey}). */
  partitionKey?: string;
  /**
   * Make the delete conditional on the current server-side version.
   * Fails with {@link UnexpectedVersionIdError} on mismatch.
   */
  expectedVersionId?: number;
}

/** Options for {@link OxiaClient.deleteRange}. */
export interface DeleteRangeOptions {
  /**
   * If set, only the shard owning this partition key is affected.
   * Otherwise the delete is fanned out to every shard.
   */
  partitionKey?: string;
}

/** Options for {@link OxiaClient.get}. */
export interface GetOptions {
  /** Override shard routing (see {@link PutOptions.partitionKey}). */
  partitionKey?: string;
  /**
   * Comparison mode. Defaults to {@link ComparisonType.EQUAL}. Non-EQUAL
   * modes query every shard when no `partitionKey` is set.
   */
  comparisonType?: ComparisonType;
  /**
   * If `false`, the response's `value` is `undefined` (metadata-only
   * read). Defaults to `true`.
   */
  includeValue?: boolean;
  /**
   * Look up the record via this secondary index (the `key` argument
   * is interpreted as a secondary key). Without a `partitionKey`, the
   * lookup is fanned out to every shard.
   */
  useIndex?: string;
}

/** Options for {@link OxiaClient.list}. */
export interface ListOptions {
  /** If set, only the shard owning this partition key is queried. */
  partitionKey?: string;
  /**
   * Treat the range bounds as secondary keys on this index. The
   * returned primary keys are those whose indexed value falls in range.
   */
  useIndex?: string;
}

/** Options for {@link OxiaClient.rangeScan}. */
export interface RangeScanOptions {
  /** If set, only the shard owning this partition key is scanned. */
  partitionKey?: string;
  /**
   * Treat the range bounds as secondary keys on this index. The
   * yielded records are those whose indexed value falls in range.
   */
  useIndex?: string;
}

/** Options for {@link OxiaClient.getSequenceUpdates}. */
export interface SequenceUpdatesOptions {
  /**
   * Partition key used to route the subscription to the shard that
   * owns the sequence. Must match the `partitionKey` used on the puts
   * that created the sequence. Required.
   */
  partitionKey: string;
}

/**
 * Asynchronous client for the Oxia service.
 *
 * Build one with {@link OxiaClient.connect}. Call {@link OxiaClient.close}
 * when done to release the connections, stop the client's background
 * thread, and cleanly tear down any open sessions. Until then, the open
 * client keeps the Node.js process alive.
 *
 * The client is safe to use from multiple async contexts — every
 * method is non-blocking and internally dispatches to the appropriate
 * shard leader.
 *
 * @example
 * ```ts
 * const client = await OxiaClient.connect('localhost:6648');
 * try {
 *   await client.put('/users/alice', 'hello');
 *   const r = await client.get('/users/alice');
 *   console.log(new TextDecoder().decode(r.value));
 * } finally {
 *   await client.close();
 * }
 * ```
 */
export class OxiaClient {
  private readonly native: NativeClient;
  /**
   * Holds the event loop open while the client is: the native client's
   * connections live on a thread of their own, which Node.js does not
   * wait for.
   */
  private readonly keepAlive: ReturnType<typeof setInterval>;
  private closed = false;

  private constructor(native: NativeClient) {
    this.native = native;
    this.keepAlive = setInterval(() => {}, KEEP_ALIVE_INTERVAL_MS);
  }

  /**
   * Connect to an Oxia service and wait for the initial shard
   * assignments to arrive before returning.
   *
   * @param serviceAddress `host:port` of any Oxia server. The client
   *   uses this address only to discover shard assignments; subsequent
   *   requests go directly to each shard's leader.
   * @param options See {@link OxiaClientOptions}.
   * @throws If the initial shard-assignment fetch does not complete
   *   within `initTimeoutMs`.
   * @throws RangeError if `sessionTimeoutMs` or `heartbeatIntervalMs` is
   *   out of range.
   * @throws {@link InvalidOptionsError} if the credentials of
   *   `authentication` are not a single bearer token.
   */
  static async connect(
    serviceAddress: string,
    options: OxiaClientOptions = {},
  ): Promise<OxiaClient> {
    const sessionTimeoutMs = options.sessionTimeoutMs ?? 30_000;
    const heartbeatIntervalMs = resolveHeartbeatIntervalMs(
      sessionTimeoutMs,
      options.heartbeatIntervalMs,
    );
    const tokens =
      options.authentication !== undefined ? await tokenCache(options.authentication) : undefined;
    const native = await call(
      nativeConnect(
        {
          serviceAddress,
          namespace: options.namespace ?? 'default',
          initTimeoutMs: options.initTimeoutMs ?? 30_000,
          requestTimeoutMs: options.requestTimeoutMs ?? 30_000,
          sessionTimeoutMs,
          heartbeatIntervalMs,
          clientIdentifier: options.clientIdentifier ?? randomUUID().replace(/-/g, ''),
        },
        tokens,
      ),
    );
    return new OxiaClient(native);
  }

  /**
   * Associate a value with a key.
   *
   * @param key   The key to write. When {@link PutOptions.sequenceKeysDeltas}
   *   is used this is the prefix; the returned
   *   {@link PutResult.key} is the full server-assigned key.
   * @param value Bytes to store. Strings are encoded as UTF-8.
   * @param opts  See {@link PutOptions}.
   * @returns The final key and version metadata for the written record.
   * @throws {@link UnexpectedVersionIdError} if `expectedVersionId`
   *   mismatches the server's current version.
   * @throws {@link SessionNotFoundError} for an ephemeral put when the
   *   client's session on the target shard no longer exists server-side.
   * @throws {@link InvalidOptionsError} for incompatible option
   *   combinations (e.g. `sequenceKeysDeltas` without `partitionKey`).
   */
  async put(key: string, value: string | Uint8Array, opts: PutOptions = {}): Promise<PutResult> {
    this.ensureOpen();

    if (opts.sequenceKeysDeltas !== undefined) {
      if (opts.sequenceKeysDeltas.length === 0) {
        throw new InvalidOptionsError('sequenceKeysDeltas must not be empty');
      }
      if (opts.partitionKey === undefined) {
        throw new InvalidOptionsError('sequenceKeysDeltas requires partitionKey');
      }
      if (opts.expectedVersionId !== undefined) {
        throw new InvalidOptionsError('sequenceKeysDeltas is incompatible with expectedVersionId');
      }
    }

    const result = await call(this.native.put(key, value, opts));
    return { key: result.key, version: toVersion(result.version) };
  }

  /**
   * Delete the record stored at `key`.
   *
   * @param key  The key to delete.
   * @param opts See {@link DeleteOptions}.
   * @returns `true` if a record existed and was removed, `false` if no
   *   record was found at that key (or at that key within the target
   *   partition).
   * @throws {@link UnexpectedVersionIdError} if `expectedVersionId`
   *   mismatches the server's current version.
   */
  async delete(key: string, opts: DeleteOptions = {}): Promise<boolean> {
    this.ensureOpen();
    return await call(this.native.delete(key, opts));
  }

  /**
   * Delete every record whose key falls in `[minKeyInclusive, maxKeyExclusive)`.
   *
   * Without a `partitionKey` the operation is fanned out to every shard;
   * with one it targets a single shard.
   *
   * Bounds are interpreted in the key order of the namespace — see
   * https://oxia-db.github.io/docs/features/oxia-key-sorting
   *
   * @param minKeyInclusive Start of the range (inclusive).
   * @param maxKeyExclusive End of the range (exclusive).
   * @param opts            See {@link DeleteRangeOptions}.
   */
  async deleteRange(
    minKeyInclusive: string,
    maxKeyExclusive: string,
    opts: DeleteRangeOptions = {},
  ): Promise<void> {
    this.ensureOpen();
    await call(this.native.deleteRange(minKeyInclusive, maxKeyExclusive, opts.partitionKey));
  }

  /**
   * Retrieve the record for a key.
   *
   * With the default `EQUAL` comparison this is an exact-match lookup
   * on a single shard. With any other {@link ComparisonType} — or with
   * `useIndex` — the client fans out to every shard and picks the best
   * match in the key order of the namespace.
   *
   * @param key  The key to look up. When `useIndex` is set, this is
   *   treated as a secondary key for that index.
   * @param opts See {@link GetOptions}.
   * @returns The matched record (primary key, value, and version).
   * @throws {@link KeyNotFoundError} if no record matches.
   */
  async get(key: string, opts: GetOptions = {}): Promise<GetResult> {
    this.ensureOpen();
    return toGetResult(await call(this.native.get(key, opts)));
  }

  /**
   * List every key in `[minKeyInclusive, maxKeyExclusive)`.
   *
   * Without a `partitionKey`, each shard is queried in parallel and the
   * results are merged. Keys are returned in the key order of the
   * namespace — see https://oxia-db.github.io/docs/features/oxia-key-sorting
   *
   * Use {@link OxiaClient.rangeScan} if you also need the values.
   *
   * @param minKeyInclusive Start of the range (inclusive).
   * @param maxKeyExclusive End of the range (exclusive).
   * @param opts            See {@link ListOptions}.
   * @returns Sorted keys in the range, or `[]` if none match.
   */
  async list(
    minKeyInclusive: string,
    maxKeyExclusive: string,
    opts: ListOptions = {},
  ): Promise<string[]> {
    this.ensureOpen();
    return await call(this.native.list(minKeyInclusive, maxKeyExclusive, opts));
  }

  /**
   * Stream records in `[minKeyInclusive, maxKeyExclusive)` as an
   * `AsyncIterable<GetResult>`.
   *
   * Without a `partitionKey`, every shard is scanned and the results are
   * merged in the key order of the namespace. The scan starts when the
   * iteration does; break out of the `for await (...)` loop to cancel it.
   *
   * Use {@link OxiaClient.list} if you only need the keys (cheaper).
   *
   * @param minKeyInclusive Start of the range (inclusive).
   * @param maxKeyExclusive End of the range (exclusive).
   * @param opts            See {@link RangeScanOptions}.
   */
  rangeScan(
    minKeyInclusive: string,
    maxKeyExclusive: string,
    opts: RangeScanOptions = {},
  ): AsyncIterable<GetResult> {
    this.ensureOpen();
    const native = this.native;
    return (async function* () {
      const records = new Subscription(
        native.rangeScan(minKeyInclusive, maxKeyExclusive, opts),
        toGetResult,
      );
      try {
        yield* records;
      } finally {
        records.close();
      }
    })();
  }

  /**
   * Subscribe to change notifications across every shard. Returns an
   * AsyncIterable that yields one {@link Notification} per change; the
   * returned object's `close()` method stops the subscription and ends
   * the iterator. Multiple subscriptions can run concurrently.
   *
   * The subscription is opened in the background. The operations issued
   * after this call wait until it is in place — at most `requestTimeoutMs`
   * — so the changes they make are notified.
   */
  getNotifications(): CloseableAsyncIterable<Notification> {
    this.ensureOpen();
    return new Subscription(this.native.notifications(), toNotification);
  }

  /**
   * Subscribe to updates on a sequential key. Yields the latest assigned
   * key each time the sequence advances; the returned object's `close()`
   * method ends the subscription.
   *
   * @param prefixKey The key prefix used with sequence-key puts.
   * @param options   Requires `partitionKey` to route to the owning shard.
   */
  getSequenceUpdates(
    prefixKey: string,
    options: SequenceUpdatesOptions,
  ): CloseableAsyncIterable<string> {
    this.ensureOpen();
    if (!options.partitionKey) {
      throw new InvalidOptionsError('getSequenceUpdates requires a partitionKey');
    }
    return new Subscription(
      this.native.sequenceUpdates(prefixKey, options.partitionKey),
      (key: string) => key,
    );
  }

  /**
   * Release all resources held by the client: flush pending writes,
   * close any open sessions (triggering server-side removal of this
   * client's ephemerals), end its subscriptions, and close every
   * connection.
   *
   * Idempotent. Any subsequent client call throws {@link OxiaError}.
   */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    try {
      await call(this.native.close());
    } finally {
      clearInterval(this.keepAlive);
    }
  }

  private ensureOpen(): void {
    if (this.closed) {
      throw new OxiaError('client is closed');
    }
  }
}

/** Any period does: the timer exists only to be pending. */
const KEEP_ALIVE_INTERVAL_MS = 2 ** 30;

/**
 * Awaits a native call, rethrowing its error as the class its `code`
 * names.
 */
async function call<T>(promise: Promise<T>): Promise<T> {
  try {
    return await promise;
  } catch (err) {
    throw fromNative(err);
  }
}

function fromNative(err: unknown): unknown {
  if (typeof err !== 'object' || err === null) return err;
  const { code, message } = err as { code?: unknown; message?: string };
  switch (code) {
    case 'KeyNotFound':
      return new KeyNotFoundError(message);
    case 'UnexpectedVersionId':
      return new UnexpectedVersionIdError(message);
    case 'SessionNotFound':
      return new SessionNotFoundError(message);
    case 'InvalidOptions':
      return new InvalidOptionsError(message);
    case 'Oxia':
      return new OxiaError(message);
    default:
      return err;
  }
}

function toVersion(version: NativeVersion): Version {
  return new Version({
    versionId: version.versionId,
    modificationsCount: version.modificationsCount,
    createdTimestamp: new Date(version.createdTimestamp),
    modifiedTimestamp: new Date(version.modifiedTimestamp),
    sessionId: version.sessionId,
    clientIdentity: version.clientIdentity,
  });
}

function toGetResult(record: NativeGetResult): GetResult {
  return { key: record.key, value: record.value, version: toVersion(record.version) };
}

function toNotification(notification: NativeNotification): Notification {
  return {
    key: notification.key,
    type: notification.type as NotificationType,
    versionId: notification.versionId,
    keyRangeEnd: notification.keyRangeEnd,
  };
}

/**
 * The bearer token in the credentials of `authentication`.
 *
 * @throws {@link InvalidOptionsError} if the credentials are anything but
 *   a single `authorization: Bearer <token>` entry: the only kind the
 *   client can send.
 */
async function bearerToken(authentication: Authentication): Promise<string> {
  const entries = Object.entries(await authentication.generateCredentials());
  const match =
    entries.length === 1 && entries[0][0].toLowerCase() === 'authorization'
      ? /^Bearer (.*)$/is.exec(entries[0][1])
      : null;
  if (match === null) {
    throw new InvalidOptionsError(
      'authentication credentials must be a single `authorization: Bearer <token>` entry',
    );
  }
  return match[1];
}

/**
 * Hands the native client the token of `authentication`, and a fresh one
 * whenever it asks for it.
 */
async function tokenCache(authentication: Authentication): Promise<TokenCache> {
  const tokens: TokenCache = new TokenCache(await bearerToken(authentication), () => {
    bearerToken(authentication).then(
      (token) => tokens.update(token),
      // The last token obtained stays in use until a refresh succeeds.
      () => tokens.update(),
    );
  });
  return tokens;
}

/** The native end of a stream: batches of items, then `null`. */
interface NativeStream<N> {
  next(): Promise<N[] | null>;
  close(): void;
}

/**
 * Iterates over a native stream, one batch of items at a time.
 *
 * Concurrent `next()` calls share a pull, and take the items it brings in
 * the order they were made.
 */
class Subscription<N, T> implements CloseableAsyncIterable<T> {
  private batch: T[] = [];
  private index = 0;
  private pull?: Promise<void>;
  private done = false;

  constructor(
    private readonly stream: NativeStream<N>,
    private readonly convert: (item: N) => T,
  ) {}

  [Symbol.asyncIterator](): AsyncIterator<T> {
    return {
      next: () => this.next(),
      return: async (): Promise<IteratorResult<T, void>> => {
        this.close();
        return { value: undefined, done: true };
      },
    };
  }

  close(): void {
    if (this.done) return;
    this.done = true;
    this.batch = [];
    this.index = 0;
    this.stream.close();
  }

  private async next(): Promise<IteratorResult<T, void>> {
    for (;;) {
      if (this.index < this.batch.length) {
        return { value: this.batch[this.index++], done: false };
      }
      if (this.done) {
        return { value: undefined, done: true };
      }
      this.pull ??= this.fetch().finally(() => {
        this.pull = undefined;
      });
      await this.pull;
    }
  }

  private async fetch(): Promise<void> {
    const batch = await call(this.stream.next());
    if (this.done) return;
    if (batch === null) {
      this.close();
      return;
    }
    this.batch = batch.map(this.convert);
    this.index = 0;
  }
}
