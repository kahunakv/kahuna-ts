import { monotonicNow } from './retry.js';

/**
 * The endpoints a client was given, and which of them failed a short time ago.
 *
 * A request avoids an endpoint in its cooldown while another endpoint is available.
 * When every endpoint failed, they are all used again.
 */
export class ClientEndpoints {
  /** The monotonic instant at which the cooldown of each failed endpoint ends. */
  private readonly cooldownEnds = new Map<string, number>();

  constructor(
    private readonly urls: readonly string[],
    private readonly cooldownMs: number,
  ) {}

  get count(): number {
    return this.urls.length;
  }

  /** Returns `url`, or another endpoint while `url` is in its cooldown. */
  prefer(url: string): string {
    return this.inCooldown(url) ? this.next(url) : url;
  }

  /** The endpoint after `url`, without the ones in their cooldown when that leaves any. */
  next(url: string): string {
    const index = this.urls.indexOf(url);

    for (let i = 1; i <= this.urls.length; i++) {
      const candidate = this.urls[(index + i) % this.urls.length]!;
      if (candidate !== url && !this.inCooldown(candidate)) return candidate;
    }

    return this.urls[(index + 1) % this.urls.length]!;
  }

  reportFailure(url: string): void {
    if (this.urls.includes(url)) this.cooldownEnds.set(url, monotonicNow() + this.cooldownMs);
  }

  private inCooldown(url: string): boolean {
    if (this.cooldownEnds.size === 0) return false;

    const end = this.cooldownEnds.get(url);
    if (end === undefined) return false;
    if (monotonicNow() < end) return true;

    this.cooldownEnds.delete(url);
    return false;
  }
}
