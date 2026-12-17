import { createHash, randomBytes, randomUUID } from 'node:crypto';
import Fastify, { type FastifyError, type FastifyInstance } from 'fastify';
import { z, ZodError } from 'zod';
import type { Config } from '../config.js';
import type { Logger } from '../logger.js';
import type {
  Broker,
  DeliveryRepo,
  EndpointRepo,
  KeyValueStore,
} from '../ports.js';
import type { Delivery, Endpoint, EventEnvelope } from '../types.js';
import { assertDeliverableUrl } from '../core/url-guard.js';
import { apiKeyEquals, extractApiKey } from './auth.js';

/**
 * Registration is the cheap half of the SSRF guard: refuse an obviously
 * undeliverable URL at write time with a 400 the caller can act on. The
 * delivery path checks again, because a hostname can resolve differently
 * later.
 */
function endpointSchema(allowPrivate: boolean) {
  return z.object({
    url: z
      .string()
      .url()
      .superRefine((value, ctx) => {
        try {
          assertDeliverableUrl(value, { allowPrivate });
        } catch (error) {
          ctx.addIssue({
            code: z.ZodIssueCode.custom,
            message: error instanceof Error ? error.message : 'url is not deliverable',
          });
        }
      }),
    // Bounded and de-duplicated: one event fans out to every subscription, so
    // an unbounded list is an amplification knob a caller controls. A duplicate
    // entry would only make the stored record misleading, not the fan-out
    // wider (the filter is an `includes`), hence the transform.
    eventTypes: z
      .array(z.string().min(1).max(128))
      .min(1)
      .max(50)
      .default(['*'])
      .transform((types) => [...new Set(types)]),
    secret: z.string().min(16).max(256).optional(),
  });
}

const eventSchema = z.object({
  type: z.string().min(1).max(128),
  data: z.unknown(),
});

export interface ApiDeps {
  config: Config;
  endpoints: EndpointRepo;
  deliveries: DeliveryRepo;
  kv: KeyValueStore;
  broker: Broker;
  logger: Logger;
  /** Redis liveness probe. */
  ping: () => Promise<boolean>;
}

/**
 * How long an `in_progress` idempotency claim is honoured before a retry may
 * take over.
 *
 * The claim has to be a lease, not the full result window. If the process dies
 * between claiming the key and storing the result — a deploy, an OOM kill, a
 * DynamoDB timeout — the caller's retry would otherwise receive 409 for a full
 * day with no way to make progress. A minute is long enough to cover a slow
 * fan-out and short enough that a crashed attempt heals itself.
 */
const IDEMPOTENCY_LEASE_SECONDS = 60;

/**
 * Hash of the request body an Idempotency-Key was first used with.
 *
 * A key is a promise: "this key stands for this request". If the same key
 * arrives with a different body, one of the two is a bug in the caller, and
 * answering 200 with the first result would silently drop the second event.
 * The fingerprint is stored next to the claim so that mismatch is caught.
 */
function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  if (value && typeof value === 'object') {
    const record = value as Record<string, unknown>;
    const keys = Object.keys(record).sort();
    return `{${keys.map((key) => `${JSON.stringify(key)}:${canonicalJson(record[key])}`).join(',')}}`;
  }
  return JSON.stringify(value ?? null);
}

function fingerprintOf(input: { type: string; data?: unknown }): string {
  // Canonical JSON: key order in the payload object is not part of the request.
  // `JSON.stringify` preserved insertion order, so the same event with its keys
  // in a different order produced a different fingerprint and was refused as
  // `idempotency_key_reused` on a legitimate retry.
  return createHash('sha256')
    .update(canonicalJson({ type: input.type, data: input.data ?? null }))
    .digest('hex');
}

function publicEndpoint(endpoint: Endpoint) {
  const { secret: _secret, ...rest } = endpoint;
  return rest;
}

export function buildServer(deps: ApiDeps): FastifyInstance {
  const { config, endpoints, deliveries, kv, broker, logger } = deps;
  const app = Fastify({ logger: false, bodyLimit: 256 * 1024 });
  const inputSchema = endpointSchema(config.ALLOW_PRIVATE_ENDPOINTS);

  app.setErrorHandler((error: FastifyError, request, reply) => {
    if (error instanceof ZodError) {
      return reply.status(400).send({
        error: 'validation_error',
        issues: error.issues.map((issue) => ({
          path: issue.path.join('.'),
          message: issue.message,
        })),
      });
    }
    if (error.statusCode && error.statusCode < 500) {
      return reply.status(error.statusCode).send({ error: error.message });
    }
    logger.error({ err: error, url: request.url }, 'request failed');
    return reply.status(500).send({ error: 'internal_error' });
  });

  app.get('/healthz', async (_request, reply) => {
    let redis = false;
    try {
      redis = await deps.ping();
    } catch {
      redis = false;
    }
    if (!redis) {
      return reply.status(503).send({ status: 'degraded', redis });
    }
    return { status: 'ok', redis, broker: config.BROKER };
  });

  // Auth is scoped to this plugin, not matched against the request URL. A
  // string-prefix check has to stay in sync with the router's own URL handling
  // (encoding, duplicate slashes, trailing segments); an encapsulated hook is
  // applied by the router itself to exactly the routes registered below, and
  // nothing else. /healthz is outside the plugin, so probes need no credential.
  app.register(async (v1) => {
    if (config.API_KEY) {
      const expected = config.API_KEY;
      v1.addHook('onRequest', async (request, reply) => {
        const presented = extractApiKey(request.headers);
        if (!presented || !apiKeyEquals(presented, expected)) {
          logger.warn({ url: request.url, ip: request.ip }, 'rejected unauthenticated request');
          return reply
            .status(401)
            .header('www-authenticate', 'Bearer realm="hookrelay"')
            .send({ error: 'unauthorized' });
        }
      });
      logger.info('API key required for /v1 routes');
    } else {
      logger.warn('API_KEY is not set: /v1 routes are unauthenticated');
    }

    v1.post('/v1/endpoints', async (request, reply) => {
      const input = inputSchema.parse(request.body);
      const endpoint: Endpoint = {
        id: randomUUID(),
        url: input.url,
        secret: input.secret ?? randomBytes(32).toString('hex'),
        eventTypes: input.eventTypes,
        active: true,
        createdAt: new Date().toISOString(),
      };
      await endpoints.create(endpoint);
      logger.info({ endpointId: endpoint.id, url: endpoint.url }, 'endpoint registered');

      // The secret is returned exactly once. GET never exposes it again.
      return reply.status(201).send(endpoint);
    });

    v1.get<{ Params: { id: string } }>('/v1/endpoints/:id', async (request, reply) => {
      const endpoint = await endpoints.get(request.params.id);
      if (!endpoint) return reply.status(404).send({ error: 'endpoint_not_found' });
      return publicEndpoint(endpoint);
    });

    v1.get('/v1/endpoints', async () => {
      const all = await endpoints.listAll();
      return { endpoints: all.map(publicEndpoint) };
    });

    /**
     * Deactivates rather than deletes: deliveries already recorded keep their
     * endpoint id, and the dispatcher dead-letters anything still in flight for
     * an inactive endpoint instead of sending to a receiver that asked to stop.
     */
    v1.delete<{ Params: { id: string } }>('/v1/endpoints/:id', async (request, reply) => {
      const endpoint = await endpoints.get(request.params.id);
      if (!endpoint) return reply.status(404).send({ error: 'endpoint_not_found' });

      if (endpoint.active) {
        const deactivated: Endpoint = { ...endpoint, active: false };
        await endpoints.update(deactivated);
        logger.info({ endpointId: deactivated.id }, 'endpoint deactivated');
        return publicEndpoint(deactivated);
      }

      // Idempotent: asking twice is not an error.
      return publicEndpoint(endpoint);
    });

    v1.post('/v1/events', async (request, reply) => {
      const idempotencyKey = request.headers['idempotency-key'];
      if (typeof idempotencyKey !== 'string' || idempotencyKey.length === 0) {
        return reply.status(400).send({
          error: 'missing_idempotency_key',
          message: 'Send an Idempotency-Key header to make event ingestion safe to retry.',
        });
      }
      if (idempotencyKey.length > 200) {
        return reply.status(400).send({ error: 'idempotency_key_too_long' });
      }

      const input = eventSchema.parse(request.body);
      const idemKey = `idem:${idempotencyKey}`;
      const resultKey = `${idemKey}:result`;

      const fingerprint = fingerprintOf(input);
      const leaseSeconds = Math.min(IDEMPOTENCY_LEASE_SECONDS, config.IDEMPOTENCY_TTL_SEC);
      const acquired = await kv.setIfAbsent(
        idemKey,
        `in_progress:${fingerprint}`,
        leaseSeconds,
      );
      if (!acquired) {
        const claim = await kv.get(idemKey);
        if (claim && !claim.endsWith(`:${fingerprint}`)) {
          return reply.status(422).send({
            error: 'idempotency_key_reused',
            message:
              'This Idempotency-Key was already used with a different request body.',
          });
        }

        const cached = await kv.get(resultKey);
        if (cached) {
          return reply.status(200).send(JSON.parse(cached));
        }
        // A concurrent request holds the key but has not finished yet.
        return reply.status(409).send({
          error: 'idempotency_in_flight',
          message: 'A request with this Idempotency-Key is still being processed.',
        });
      }

      try {
        const event: EventEnvelope = {
          id: randomUUID(),
          type: input.type,
          data: input.data,
          createdAt: new Date().toISOString(),
        };

        const all = await endpoints.listAll();
        const targets = all.filter(
          (endpoint) =>
            endpoint.active &&
            (endpoint.eventTypes.includes('*') || endpoint.eventTypes.includes(event.type)),
        );

        const created: Delivery[] = [];
        for (const endpoint of targets) {
          const delivery: Delivery = {
            id: randomUUID(),
            eventId: event.id,
            endpointId: endpoint.id,
            url: endpoint.url,
            payload: event,
            status: 'queued',
            attempts: 0,
            maxAttempts: config.MAX_ATTEMPTS,
            lastStatusCode: null,
            lastError: null,
            nextAttemptAt: null,
            createdAt: new Date().toISOString(),
            updatedAt: new Date().toISOString(),
          };
          await deliveries.create(delivery);

          // Publish immediately after creating the row, and handle the failure
          // here rather than in a second loop.
          //
          // The previous shape created every row first and published afterwards,
          // so a publish that threw part-way through left two kinds of damage: the
          // rows already published still went out, and the rows not yet published
          // stayed `queued` with no broker message and no schedule entry — stranded
          // forever. Worse, the request then failed and the `catch` deleted the
          // idempotency key, so the caller's retry re-ran the whole fan-out and
          // created a *second* set of deliveries. Every endpoint got the event
          // twice, under two different delivery ids.
          //
          // A delivery that cannot be enqueued is now recorded as `dead` with the
          // reason, visible in the API and replayable with
          // `POST /v1/deliveries/:id/replay`. The rest of the fan-out proceeds, and
          // the idempotency result is still stored, so a retry is a no-op instead
          // of a duplicate.
          try {
            await broker.publish({
              deliveryId: delivery.id,
              eventId: delivery.eventId,
              endpointId: delivery.endpointId,
              enqueuedAt: Date.now(),
            });
          } catch (error) {
            const reason = error instanceof Error ? error.message : String(error);
            const dead: Delivery = {
              ...delivery,
              status: 'dead',
              lastError: `could not enqueue: ${reason}`,
              updatedAt: new Date().toISOString(),
            };
            await deliveries.update(dead);
            logger.error(
              { deliveryId: delivery.id, endpointId: endpoint.id, err: error },
              'could not enqueue delivery; recorded as dead',
            );
            created.push(dead);
            continue;
          }

          created.push(delivery);
        }

        const response = {
          eventId: event.id,
          type: event.type,
          deliveries: created.map((delivery) => ({
            id: delivery.id,
            endpointId: delivery.endpointId,
            url: delivery.url,
          })),
        };

        await kv.set(resultKey, JSON.stringify(response), config.IDEMPOTENCY_TTL_SEC);
        // Promote the lease to a completed claim with the full window, so a retry
        // after the lease lapses replays the stored result instead of creating a
        // second event.
        //
        // Guarded by the same ownership check: if the lease lapsed mid-fan-out and
        // another request took the key, promoting it here would mark *its*
        // in-progress work as complete with a result built from this request's
        // deliveries. A stale `in_progress:` claim is recoverable — the lease
        // expires and a retry re-runs — whereas a wrong `done:` claim is replayed
        // as if it were the answer.
        //
        // Composed from two atomic primitives rather than a single compare-and-set,
        // because the store exports none: release the claim only if it is still
        // ours, then re-take it as `done` only if nobody else has. If a competing
        // request acquired the key in the gap, `setIfAbsent` refuses and its own
        // `in_progress` claim survives; if nobody did, the `done` claim lands. Both
        // interleavings are safe, which a plain `set` would not be.
        const released = await kv.delIfValue(idemKey, `in_progress:${fingerprint}`);
        if (released) {
          await kv.setIfAbsent(idemKey, `done:${fingerprint}`, config.IDEMPOTENCY_TTL_SEC);
        }
        logger.info(
          { eventId: event.id, type: event.type, deliveries: created.length },
          'event accepted',
        );
        return reply.status(202).send(response);
      } catch (error) {
        // Do not poison the idempotency key: the caller must be able to retry.
        //
        // Released only if this request still holds the claim. The claim is a
        // short lease, and a fan-out can outlast it — a cold start that waits on
        // `createTopics` plus a sequential create-and-publish per target is
        // enough. If the lease lapsed and a second request acquired the same key,
        // an unconditional DEL from this one would delete *that* request's claim
        // and let a third fan-out start. Three sets of deliveries, one event.
        //
        // `delIfValue` is the primitive the dispatcher already uses for its own
        // lock, for exactly this reason; the API path never adopted it.
        await kv.delIfValue(idemKey, `in_progress:${fingerprint}`);
        throw error;
      }
    });

    v1.get<{ Params: { id: string } }>('/v1/deliveries/:id', async (request, reply) => {
      const delivery = await deliveries.get(request.params.id);
      if (!delivery) return reply.status(404).send({ error: 'delivery_not_found' });
      return delivery;
    });

    v1.post<{ Params: { id: string } }>(
      '/v1/deliveries/:id/replay',
      async (request, reply) => {
        const delivery = await deliveries.get(request.params.id);
        if (!delivery) return reply.status(404).send({ error: 'delivery_not_found' });
        if (delivery.status === 'delivered') {
          return reply.status(409).send({ error: 'delivery_already_delivered' });
        }
        // A `queued` row is either waiting in the broker or being attempted right
        // now. Resetting it to `queued` with `attempts: 0` races the dispatcher's
        // own write and can resurrect a row it is about to finish, so an
        // in-flight delivery is refused rather than restarted underneath it.
        if (delivery.status === 'queued') {
          return reply.status(409).send({
            error: 'delivery_in_flight',
            message: 'This delivery is already queued or being attempted.',
          });
        }

        // Ordering matters, for the same reason it does in the fan-out above:
        // reset the row only once the broker has accepted the message.
        //
        // The previous shape cleared the row to `queued` first — wiping
        // `lastError` and `lastStatusCode` — and then published with no error
        // handling at all. A broker rejection on replay therefore returned 500
        // and left a row that was `queued` with no message behind it and its
        // original failure reason erased. Nothing re-scans `queued` rows: the
        // only scheduler is the Redis due-set, so the delivery was stranded
        // forever, and it now *looked* healthy — the operator had lost the only
        // evidence that it was dead.
        //
        // Publishing first means a rejection leaves the row exactly as it was:
        // still `dead`, still carrying the reason, still replayable.
        try {
          await broker.publish({
            deliveryId: delivery.id,
            eventId: delivery.eventId,
            endpointId: delivery.endpointId,
            enqueuedAt: Date.now(),
          });
        } catch (error) {
          const reason = error instanceof Error ? error.message : String(error);
          logger.error({ deliveryId: delivery.id, err: error }, 'could not enqueue replay');
          return reply.status(503).send({
            error: 'broker_unavailable',
            message: `Could not enqueue the replay: ${reason}. The delivery is unchanged; retry later.`,
          });
        }

        const replay: Delivery = {
          ...delivery,
          status: 'queued',
          attempts: 0,
          lastError: null,
          lastStatusCode: null,
          nextAttemptAt: null,
          updatedAt: new Date().toISOString(),
        };
        await deliveries.update(replay);

        logger.info({ deliveryId: replay.id }, 'delivery replay requested');
        return reply.status(202).send({ deliveryId: replay.id, status: replay.status });
      },
    );
  });

  return app;
}
