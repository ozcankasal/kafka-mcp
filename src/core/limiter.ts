import { GatewayError } from './errors.ts';

interface Bucket {
  tokens: number;
  refilledAt: number;
  running: number;
  warned: boolean;
}

/** Token bucket and concurrency cap per principal. */
export class Limiter {
  readonly #perMinute: number;
  readonly #concurrent: number;
  readonly #buckets = new Map<string, Bucket>();

  constructor(perMinute: number, concurrent: number) {
    this.#perMinute = perMinute;
    this.#concurrent = concurrent;
  }

  /** Takes a slot and returns the function that gives it back. */
  enter(id: string, now = Date.now()): () => void {
    let bucket = this.#buckets.get(id);
    if (!bucket) {
      bucket = { tokens: this.#perMinute, refilledAt: now, running: 0, warned: false };
      this.#buckets.set(id, bucket);
    }
    const rate = this.#perMinute / 60_000;
    bucket.tokens = Math.min(this.#perMinute, bucket.tokens + (now - bucket.refilledAt) * rate);
    bucket.refilledAt = now;
    if (bucket.tokens < 1 || bucket.running >= this.#concurrent) {
      const wait = bucket.tokens < 1 ? Math.ceil((1 - bucket.tokens) / rate) : 250;
      const first = !bucket.warned;
      bucket.warned = true;
      throw new GatewayError(
        'rate_limited',
        bucket.tokens < 1
          ? `More than ${this.#perMinute} requests in a minute. Slow down.`
          : `More than ${this.#concurrent} requests at the same time. Wait for one to finish.`,
        { retryable: true, retryAfterMs: wait, details: { first } },
      );
    }
    bucket.tokens -= 1;
    bucket.running += 1;
    bucket.warned = false;
    return () => {
      bucket.running -= 1;
    };
  }
}
