import * as grpc from '@grpc/grpc-js';

import { isAbortError, isKahunaError } from '../errors.js';
import { HttpStatusError, isRetriableStatus } from './http.js';

/**
 * What a failed call says about its request.
 *
 * - `none`: not a transport failure. The node answered, or the caller made an error.
 * - `notSent`: no connection to the node opened, so the request did not run.
 * - `unknown`: the connection failed after the request could have left. The node can
 *   have run it.
 */
export type TransportFailure = 'none' | 'notSent' | 'unknown';

/**
 * Codes of the system and of undici for a connection that did not open. A code that a
 * connection in use can give too, such as `EHOSTUNREACH`, is not here: its `syscall`
 * tells the two cases apart.
 */
const CONNECT_FAILURE_CODES = new Set([
  'ECONNREFUSED',
  'ENOTFOUND',
  'EAI_AGAIN',
  'UND_ERR_CONNECT_TIMEOUT',
]);

/** Codes of the system and of undici for a connection that broke while in use. */
const CONNECTION_LOST_CODES = new Set([
  'ECONNRESET',
  'ECONNABORTED',
  'EPIPE',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ETIMEDOUT',
  'UND_ERR_SOCKET',
  'UND_ERR_HEADERS_TIMEOUT',
  'UND_ERR_BODY_TIMEOUT',
  'UND_ERR_CLOSED',
  'UND_ERR_DESTROYED',
]);

/**
 * Tells whether the request of a failed call can have run.
 *
 * A failure is `notSent` only when the error proves it. Every other transport failure
 * is `unknown`, because a repeated write could run twice.
 */
export function classifyFailure(error: unknown): TransportFailure {
  if (isAbortError(error) || isKahunaError(error)) return 'none';
  if (error instanceof HttpStatusError) return isRetriableStatus(error.status) ? 'unknown' : 'none';
  if (typeof error !== 'object' || error === null) return 'none';

  const { code, details, syscall } = error as {
    code?: unknown;
    details?: unknown;
    syscall?: unknown;
  };

  if (typeof code === 'number') {
    const text = typeof details === 'string' ? details : '';

    if (code === grpc.status.UNAVAILABLE) {
      // The channel reports these two before it gives the request to a connection.
      return /^(No connection established|Name resolution failed)/.test(text)
        ? 'notSent'
        : 'unknown';
    }

    // A connection that breaks under a call can end it with a stream reset.
    if (code === grpc.status.INTERNAL && /RST_STREAM|ECONNRESET|socket/i.test(text)) return 'unknown';

    return 'none';
  }

  if (typeof code === 'string') {
    if (syscall === 'connect' || CONNECT_FAILURE_CODES.has(code)) return 'notSent';
    if (CONNECTION_LOST_CODES.has(code)) return 'unknown';
  }

  const { cause } = error as { cause?: unknown };
  return cause === undefined || cause === error ? 'none' : classifyFailure(cause);
}
