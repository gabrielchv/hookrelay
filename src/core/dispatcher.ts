/**
 * The dispatcher is the heart of the service: it turns one DeliveryJob into
 * zero or more HTTP attempts and records the outcome.
 *
 * Guarantees it provides:
 *  - at-least-once delivery (a crash after the HTTP call can duplicate a send)
 *  - per-delivery mutual exclusion via a short-lived Redis lease, so a Kafka
 *    rebalance or an SQS visibility timeout does not produce concurrent sends
 *  - exponential backoff with full jitter between attempts
 *  - a terminal `dead` state instead of infinite retries
 *
 * It intentionally does NOT provide exactly-once delivery. Receivers get a
 * stable X-Hookrelay-Delivery header and should deduplicate on it. See
 * docs/architecture.md for why exactly-once is not on the menu.
 */
import { randomUUID } from 'node:crypto';
import { nextDelayMs, type BackoffPolicy } from './backoff.js';
import type {
  DeliveryClient,
  DeliveryRepo,
  EndpointRepo,
  KeyValueStore,
  RateLimiter,
  RetryScheduler,
} from '../ports.js';
import type { DeliveryJob, Delivery } from '../types.js';

export type ProcessOutcome = 'delivered' | 'retried' | 'dead' | 'rate_limited' | 'skipped';

export interface DispatcherDeps {
  endpoints: EndpointRepo;
  deliveries: DeliveryRepo;
  locks: KeyValueStore;
  limiter: RateLimiter;
  scheduler: RetryScheduler;
  client: DeliveryClient;
  policy: BackoffPolicy;
  rateLimitPerSec: number;
  /** Per-request timeout handed to the delivery client. */
  deliveryTimeoutMs: number;
  now?: () => number;
  random?: () => number;
}

/**
 * Floor for the delivery lease. The lease has to outlive one attempt with
 * slack, otherwise a slow receiver outlives its own lock: the key expires, a
 * second worker acquires it, and the same delivery is sent twice concurrently.
 * `DELIVERY_TIMEOUT_MS` is configurable, so the TTL is derived from it rather
 * than pinned to a constant that only fits the default 5s timeout.
 */
const MIN_LOCK_TTL_SECONDS = 30;

export class Dispatcher {
  constructor(private readonly deps: DispatcherDeps) {}

  private now(): number {
    return this.deps.now ? this.deps.now() : Date.now();
  }

  private lockTtlSeconds(): number {
    const attemptSeconds = Math.ceil(this.deps.deliveryTimeoutMs / 1000);
    return Math.max(MIN_LOCK_TTL_SECONDS, attemptSeconds * 2);
  }

  async process(job: DeliveryJob): Promise<ProcessOutcome> {
    const { endpoints, deliveries, locks, limiter, scheduler, client } = this.deps;

    const delivery = await deliveries.get(job.deliveryId);
    if (!delivery) return 'skipped';
    if (delivery.status === 'delivered' || delivery.status === 'dead') return 'skipped';

    const lockKey = `lock:delivery:${delivery.id}`;
    // The token identifies *this* attempt. Only its holder may release the
    // key: by the time the handler finishes, the TTL may have expired and a
    // second worker may own the lease. Deleting unconditionally would then
    // strip that worker's lock and let a third send the delivery too.
    const lockToken = randomUUID();
    const acquired = await locks.setIfAbsent(lockKey, lockToken, this.lockTtlSeconds());
    if (!acquired) return 'skipped';

    // Idempotent: called before scheduling a retry so the retry is immediately
    // claimable, and again in the finally for every other exit.
    const releaseLock = () => locks.delIfValue(lockKey, lockToken);

    try {
      const endpoint = await endpoints.get(delivery.endpointId);
      if (!endpoint || !endpoint.active) {
        await this.finish(delivery, 'dead', {
          lastError: endpoint ? 'endpoint is inactive' : 'endpoint no longer exists',
        });
        return 'dead';
      }

      const allowed = await limiter.allow(
        `rl:endpoint:${endpoint.id}`,
        this.deps.rateLimitPerSec,
        1000,
      );
      if (!allowed) {
        // Rate limiting must not consume an attempt: the endpoint is healthy,
        // we are simply protecting it. Re-queue shortly after the window.
        const at = this.now() + 1000;
        await this.finish(delivery, 'queued', { nextAttemptAt: at });
        // Release the lease before scheduling. The retry can be due 1ms from now
        // while the lock has a 30s TTL; if the scheduler tick pops it first, the
        // new attempt finds the lock still held, is skipped, and its broker
        // message is acked — the delivery is left `queued` with a past
        // `nextAttemptAt` and no schedule entry, and is lost. Releasing first
        // makes the retry immediately claimable.
        await releaseLock();
        await scheduler.schedule(delivery.id, at);
        return 'rate_limited';
      }

      const attempt = delivery.attempts + 1;
      let result;
      try {
        result = await client.send({
          deliveryId: delivery.id,
          url: endpoint.url,
          secret: endpoint.secret,
          payload: delivery.payload,
          attempt,
          timeoutMs: this.deps.deliveryTimeoutMs,
        });
      } catch (error) {
        result = {
          ok: false,
          statusCode: null,
          error: error instanceof Error ? error.message : String(error),
          durationMs: 0,
        };
      }

      if (result.ok) {
        await this.finish(delivery, 'delivered', {
          attempts: attempt,
          lastStatusCode: result.statusCode,
          lastError: null,
          nextAttemptAt: null,
        });
        return 'delivered';
      }

      // `permanent` failures are known-bad targets (say, an endpoint the SSRF
      // guard refuses): retrying cannot change the answer, so dead-letter now
      // instead of spending the remaining attempts on it.
      if (attempt >= delivery.maxAttempts || result.permanent) {
        await this.finish(delivery, 'dead', {
          attempts: attempt,
          lastStatusCode: result.statusCode,
          lastError: result.error ?? `HTTP ${result.statusCode}`,
          nextAttemptAt: null,
        });
        return 'dead';
      }

      const delay = nextDelayMs(attempt, this.deps.policy, this.deps.random);
      const nextAttemptAt = this.now() + delay;
      await this.finish(delivery, 'queued', {
        attempts: attempt,
        lastStatusCode: result.statusCode,
        lastError: result.error ?? `HTTP ${result.statusCode}`,
        nextAttemptAt,
      });
      await releaseLock();
      await scheduler.schedule(delivery.id, nextAttemptAt);
      return 'retried';
    } finally {
      await releaseLock();
    }
  }

  private async finish(
    delivery: Delivery,
    status: Delivery['status'],
    patch: Partial<Delivery>,
  ): Promise<void> {
    const updated: Delivery = {
      ...delivery,
      ...patch,
      status,
      updatedAt: new Date(this.now()).toISOString(),
    };
    await this.deps.deliveries.update(updated);
  }
}
