import type { FastifyInstance } from 'fastify';
import { afterEach, describe, expect, it } from 'vitest';
import { buildServer } from '../src/api/server.js';
import { loadConfig } from '../src/config.js';
import { createLogger } from '../src/logger.js';
import {
  MemoryDeliveryRepo,
  MemoryEndpointRepo,
  MemoryKeyValueStore,
  RecordingBroker,
} from './support/fakes.js';

const logger = createLogger({ LOG_LEVEL: 'silent' });

interface Harness {
  app: FastifyInstance;
  endpoints: MemoryEndpointRepo;
  deliveries: MemoryDeliveryRepo;
  kv: MemoryKeyValueStore;
  broker: RecordingBroker;
}

function harness(env: NodeJS.ProcessEnv = {}): Harness {
  const endpoints = new MemoryEndpointRepo();
  const deliveries = new MemoryDeliveryRepo();
  const broker = new RecordingBroker();
  const kv = new MemoryKeyValueStore();
  const app = buildServer({
    config: loadConfig(env),
    endpoints,
    deliveries,
    kv,
    broker,
    logger,
    ping: async () => true,
  });
  return { app, endpoints, deliveries, kv, broker };
}

let current: Harness | null = null;

afterEach(async () => {
  await current?.app.close();
  current = null;
});

async function withApp(env: NodeJS.ProcessEnv = {}): Promise<Harness> {
  current = harness(env);
  return current;
}

async function registerEndpoint(
  h: Harness,
  payload: Record<string, unknown> = {
    url: 'https://example.test/hook',
    eventTypes: ['order.created'],
  },
) {
  const response = await h.app.inject({
    method: 'POST',
    url: '/v1/endpoints',
    payload,
  });
  return response;
}

describe('POST /v1/endpoints', () => {
  it('registers an endpoint, returns the secret once, then hides it', async () => {
    const h = await withApp();
    const created = await registerEndpoint(h);

    expect(created.statusCode).toBe(201);
    const body = created.json();
    expect(body.id).toBeTruthy();
    expect(body.secret).toHaveLength(64);
    expect(body.active).toBe(true);

    const fetched = await h.app.inject({ method: 'GET', url: `/v1/endpoints/${body.id}` });
    expect(fetched.statusCode).toBe(200);
    expect(fetched.json().secret).toBeUndefined();
  });

  it('rejects non-http urls', async () => {
    const h = await withApp();
    const response = await registerEndpoint(h, { url: 'ftp://example.test/hook' });
    expect(response.statusCode).toBe(400);
    expect(response.json().error).toBe('validation_error');
  });

  it('refuses targets inside the private network', async () => {
    const h = await withApp();

    for (const url of [
      'http://169.254.169.254/latest/meta-data/iam/security-credentials/',
      'http://127.0.0.1:6379/',
      'http://localhost/hook',
      'http://10.0.0.5/hook',
      'http://[::1]:8080/hook',
    ]) {
      const response = await registerEndpoint(h, { url, eventTypes: ['*'] });
      expect(response.statusCode, url).toBe(400);
      expect(response.json().error).toBe('validation_error');
    }

    expect(h.endpoints.items.size).toBe(0);
  });

  it('rejects urls that smuggle credentials', async () => {
    const h = await withApp();
    const response = await registerEndpoint(h, {
      url: 'https://good.example@evil.example/hook',
      eventTypes: ['*'],
    });
    expect(response.statusCode).toBe(400);
    expect(response.json().issues[0].message).toMatch(/credentials/);
  });

  it('accepts private targets only when explicitly allowed', async () => {
    const h = await withApp({ ALLOW_PRIVATE_ENDPOINTS: 'true' });
    const response = await registerEndpoint(h, {
      url: 'http://localhost:3100/hook',
      eventTypes: ['*'],
    });
    expect(response.statusCode).toBe(201);
  });

  it('lists endpoints without ever exposing their secrets', async () => {
    const h = await withApp();
    await registerEndpoint(h, { url: 'https://a.test/hook', eventTypes: ['*'] });
    await registerEndpoint(h, { url: 'https://b.test/hook', eventTypes: ['*'] });

    const response = await h.app.inject({ method: 'GET', url: '/v1/endpoints' });

    expect(response.statusCode).toBe(200);
    const { endpoints } = response.json();
    expect(endpoints).toHaveLength(2);
    expect(endpoints.map((endpoint: { url: string }) => endpoint.url).sort()).toEqual([
      'https://a.test/hook',
      'https://b.test/hook',
    ]);
    for (const endpoint of endpoints) expect(endpoint.secret).toBeUndefined();
  });

  it('bounds and de-duplicates the subscription list', async () => {
    const h = await withApp();

    const tooMany = await registerEndpoint(h, {
      url: 'https://a.test/hook',
      eventTypes: Array.from({ length: 51 }, (_, index) => `event.${index}`),
    });
    expect(tooMany.statusCode).toBe(400);

    const deduped = await registerEndpoint(h, {
      url: 'https://b.test/hook',
      eventTypes: ['order.created', 'order.created', '*'],
    });
    expect(deduped.statusCode).toBe(201);
    expect(deduped.json().eventTypes).toEqual(['order.created', '*']);
  });

  it('deactivates an endpoint, idempotently, and keeps it listed', async () => {
    const h = await withApp();
    const created = await registerEndpoint(h);
    const id = created.json().id;

    const first = await h.app.inject({ method: 'DELETE', url: `/v1/endpoints/${id}` });
    expect(first.statusCode).toBe(200);
    expect(first.json().active).toBe(false);
    expect(first.json().secret).toBeUndefined();

    const again = await h.app.inject({ method: 'DELETE', url: `/v1/endpoints/${id}` });
    expect(again.statusCode).toBe(200);
    expect(again.json().active).toBe(false);

    expect((await h.endpoints.get(id))?.active).toBe(false);
    const fetched = await h.app.inject({ method: 'GET', url: `/v1/endpoints/${id}` });
    expect(fetched.statusCode).toBe(200);
    expect(fetched.json().active).toBe(false);
  });

  it('404s a deactivation for an unknown endpoint', async () => {
    const h = await withApp();
    const response = await h.app.inject({ method: 'DELETE', url: '/v1/endpoints/missing' });
    expect(response.statusCode).toBe(404);
  });

  it('404s an unknown endpoint', async () => {
    const h = await withApp();
    const response = await h.app.inject({ method: 'GET', url: '/v1/endpoints/missing' });
    expect(response.statusCode).toBe(404);
  });
});

describe('POST /v1/events', () => {
  it('requires an Idempotency-Key', async () => {
    const h = await withApp();
    const response = await h.app.inject({
      method: 'POST',
      url: '/v1/events',
      payload: { type: 'order.created', data: {} },
    });
    expect(response.statusCode).toBe(400);
    expect(response.json().error).toBe('missing_idempotency_key');
  });

  it('fans out only to subscribed endpoints and publishes one job each', async () => {
    const h = await withApp();
    await registerEndpoint(h, {
      url: 'https://a.test/hook',
      eventTypes: ['order.created'],
    });
    await registerEndpoint(h, {
      url: 'https://b.test/hook',
      eventTypes: ['invoice.paid'],
    });

    const response = await h.app.inject({
      method: 'POST',
      url: '/v1/events',
      headers: { 'idempotency-key': 'evt-key-1' },
      payload: { type: 'order.created', data: { orderId: 'ord_1' } },
    });

    expect(response.statusCode).toBe(202);
    expect(response.json().deliveries).toHaveLength(1);
    expect(h.broker.published).toHaveLength(1);
    expect(h.deliveries.items.size).toBe(1);
  });

  it('is idempotent across retries: same key returns the same deliveries', async () => {
    const h = await withApp();
    await registerEndpoint(h);

    const request = {
      method: 'POST' as const,
      url: '/v1/events',
      headers: { 'idempotency-key': 'same-key' },
      payload: { type: 'order.created', data: { orderId: 'ord_1' } },
    };

    const first = await h.app.inject(request);
    const second = await h.app.inject(request);

    expect(first.statusCode).toBe(202);
    expect(second.statusCode).toBe(200);
    expect(second.json().eventId).toBe(first.json().eventId);
    expect(second.json().deliveries).toEqual(first.json().deliveries);
    expect(h.broker.published).toHaveLength(1);
    expect(h.deliveries.items.size).toBe(1);
  });

  it('refuses to reuse an idempotency key for a different payload', async () => {
    const h = await withApp();
    await registerEndpoint(h);

    const first = await h.app.inject({
      method: 'POST',
      url: '/v1/events',
      headers: { 'idempotency-key': 'confused-key' },
      payload: { type: 'order.created', data: { orderId: 'ord_1' } },
    });
    expect(first.statusCode).toBe(202);

    const second = await h.app.inject({
      method: 'POST',
      url: '/v1/events',
      headers: { 'idempotency-key': 'confused-key' },
      payload: { type: 'order.created', data: { orderId: 'ord_2' } },
    });

    expect(second.statusCode).toBe(422);
    expect(second.json().error).toBe('idempotency_key_reused');
    // The second event must not have been accepted silently.
    expect(h.deliveries.items.size).toBe(1);
    expect(h.broker.published).toHaveLength(1);
  });

  it('treats the same payload with different key order as the same request', async () => {
    const h = await withApp();
    await registerEndpoint(h);

    const first = await h.app.inject({
      method: 'POST',
      url: '/v1/events',
      headers: { 'idempotency-key': 'key-order' },
      payload: { type: 'order.created', data: { a: 1, b: 2 } },
    });
    expect(first.statusCode).toBe(202);

    const second = await h.app.inject({
      method: 'POST',
      url: '/v1/events',
      headers: { 'idempotency-key': 'key-order' },
      payload: { type: 'order.created', data: { b: 2, a: 1 } },
    });

    // Same event, retried with the JSON keys in a different order: replay, not 422.
    expect(second.statusCode).toBe(200);
    expect(second.json().eventId).toBe(first.json().eventId);
  });

  it('claims an idempotency key on a short lease, then extends it on success', async () => {
    const h = await withApp();
    await registerEndpoint(h);

    const response = await h.app.inject({
      method: 'POST',
      url: '/v1/events',
      headers: { 'idempotency-key': 'lease-key' },
      payload: { type: 'order.created', data: {} },
    });
    expect(response.statusCode).toBe(202);

    const writes = h.kv.ttlHistory.filter((write) => write.key === 'idem:lease-key');
    // The claim must be a lease, so a crashed request does not block retries
    // for the whole result window.
    expect(writes[0]!.ttl).toBeLessThanOrEqual(60);
    // Once the event exists, the claim has to survive as long as its result.
    expect(writes.at(-1)!.ttl).toBe(86_400);
  });

  it('accepts an event with no matching subscribers', async () => {
    const h = await withApp();
    await registerEndpoint(h, {
      url: 'https://b.test/hook',
      eventTypes: ['invoice.paid'],
    });

    const response = await h.app.inject({
      method: 'POST',
      url: '/v1/events',
      headers: { 'idempotency-key': 'no-subscribers' },
      payload: { type: 'order.created', data: {} },
    });

    expect(response.statusCode).toBe(202);
    expect(response.json().deliveries).toEqual([]);
    expect(h.broker.published).toHaveLength(0);
  });

  it('validates the event type', async () => {
    const h = await withApp();
    const response = await h.app.inject({
      method: 'POST',
      url: '/v1/events',
      headers: { 'idempotency-key': 'k' },
      payload: { type: '', data: {} },
    });
    expect(response.statusCode).toBe(400);
  });
});

describe('deliveries', () => {
  it('returns delivery state and supports replay', async () => {
    const h = await withApp();
    await registerEndpoint(h);

    const created = await h.app.inject({
      method: 'POST',
      url: '/v1/events',
      headers: { 'idempotency-key': 'replay-key' },
      payload: { type: 'order.created', data: {} },
    });
    const deliveryId = created.json().deliveries[0].id;

    const fetched = await h.app.inject({ method: 'GET', url: `/v1/deliveries/${deliveryId}` });
    expect(fetched.statusCode).toBe(200);
    expect(fetched.json().status).toBe('queued');

    const stored = h.deliveries.items.get(deliveryId);
    if (!stored) throw new Error('delivery missing');
    h.deliveries.items.set(deliveryId, { ...stored, status: 'dead', attempts: 3 });

    const replay = await h.app.inject({
      method: 'POST',
      url: `/v1/deliveries/${deliveryId}/replay`,
    });
    expect(replay.statusCode).toBe(202);
    expect(h.deliveries.items.get(deliveryId)?.status).toBe('queued');
    expect(h.deliveries.items.get(deliveryId)?.attempts).toBe(0);
    expect(h.broker.published).toHaveLength(2);
  });

  it('leaves a dead delivery unchanged when the replay cannot be enqueued', async () => {
    // The regression: replay cleared the row to `queued` (wiping `lastError`)
    // and then published with no error handling. A broker rejection returned 500
    // and left a row that was `queued` with no message behind it and no record of
    // why it had failed — stranded forever, and looking healthy.
    const h = await withApp();
    await registerEndpoint(h);

    const created = await h.app.inject({
      method: 'POST',
      url: '/v1/events',
      headers: { 'idempotency-key': 'replay-broker-down' },
      payload: { type: 'order.created', data: {} },
    });
    const deliveryId = created.json().deliveries[0].id;

    const stored = h.deliveries.items.get(deliveryId);
    if (!stored) throw new Error('delivery missing');
    h.deliveries.items.set(deliveryId, {
      ...stored,
      status: 'dead',
      attempts: 3,
      lastError: 'connect ECONNREFUSED',
    });

    h.broker.failNextPublish = new Error('kafka producer unavailable');
    const replay = await h.app.inject({
      method: 'POST',
      url: `/v1/deliveries/${deliveryId}/replay`,
    });

    expect(replay.statusCode).toBe(503);
    expect(replay.json().error).toBe('broker_unavailable');

    const after = h.deliveries.items.get(deliveryId);
    expect(after?.status).toBe('dead');
    expect(after?.attempts).toBe(3);
    expect(after?.lastError).toBe('connect ECONNREFUSED');
  });

  it('refuses to replay a delivery that is already queued', async () => {
    // Resetting a `queued` row to `queued` with `attempts: 0` races the
    // dispatcher's own write and can resurrect a delivery it is finishing.
    const h = await withApp();
    await registerEndpoint(h);

    const created = await h.app.inject({
      method: 'POST',
      url: '/v1/events',
      headers: { 'idempotency-key': 'replay-in-flight' },
      payload: { type: 'order.created', data: {} },
    });
    const deliveryId = created.json().deliveries[0].id;

    const replay = await h.app.inject({
      method: 'POST',
      url: `/v1/deliveries/${deliveryId}/replay`,
    });

    expect(replay.statusCode).toBe(409);
    expect(replay.json().error).toBe('delivery_in_flight');
    expect(h.deliveries.items.get(deliveryId)?.status).toBe('queued');
  });

  it('404s an unknown delivery', async () => {
    const h = await withApp();
    const response = await h.app.inject({ method: 'GET', url: '/v1/deliveries/missing' });
    expect(response.statusCode).toBe(404);
  });
});

describe('idempotency claim ownership', () => {
  /**
   * Force the request down the outer `catch` rather than the per-delivery one.
   * A broker failure is handled per delivery and the request still succeeds, so
   * failing the *row creation* is what exercises the release path.
   */
  function failDeliveryCreate(h: Harness): void {
    h.deliveries.create = async () => {
      throw new Error('dynamo unavailable');
    };
  }

  it('releases its own claim after a failed fan-out', async () => {
    const h = await withApp();
    await registerEndpoint(h);
    failDeliveryCreate(h);

    await h.app.inject({
      method: 'POST',
      url: '/v1/events',
      headers: { 'idempotency-key': 'own-claim' },
      payload: { type: 'order.created', data: {} },
    });

    expect(await h.kv.get('idem:own-claim')).toBeNull();
  });

  it('does not delete a claim another request took while this one ran', async () => {
    // The claim is a short lease and a fan-out can outlast it. If the lease
    // lapses and a second request acquires the same key, an unconditional DEL
    // from the first request would delete *that* claim and let a third fan-out
    // start — three sets of deliveries for one event.
    const h = await withApp();
    await registerEndpoint(h);

    h.deliveries.create = async () => {
      // A competing request acquired the key after this request's lease lapsed,
      // and this request then fails.
      await h.kv.set('idem:takeover', 'in_progress:someone-else');
      throw new Error('dynamo unavailable');
    };

    await h.app.inject({
      method: 'POST',
      url: '/v1/events',
      headers: { 'idempotency-key': 'takeover' },
      payload: { type: 'order.created', data: {} },
    });

    expect(await h.kv.get('idem:takeover')).toBe('in_progress:someone-else');
  });

  it('does not promote a claim it no longer holds to done', async () => {
    // The success path promoted the claim with a plain `set`. If the lease had
    // lapsed and another request held the key, that marked its in-progress work
    // complete with a result built from this request's deliveries — and a wrong
    // `done:` claim is replayed as if it were the answer, whereas a stale
    // `in_progress:` one merely expires.
    const h = await withApp();
    await registerEndpoint(h);

    const key = 'idem:promote';
    const originalPublish = h.broker.publish.bind(h.broker);
    let swapped = false;
    h.broker.publish = async (job) => {
      if (!swapped) {
        swapped = true;
        await h.kv.set(key, 'in_progress:someone-else');
      }
      return originalPublish(job);
    };

    const response = await h.app.inject({
      method: 'POST',
      url: '/v1/events',
      headers: { 'idempotency-key': 'promote' },
      payload: { type: 'order.created', data: {} },
    });

    expect(response.statusCode).toBe(202);
    expect(await h.kv.get(key)).toBe('in_progress:someone-else');
  });
});

describe('GET /healthz', () => {
  it('reports ok when redis answers', async () => {
    const h = await withApp();
    const response = await h.app.inject({ method: 'GET', url: '/healthz' });
    expect(response.statusCode).toBe(200);
    expect(response.json()).toMatchObject({ status: 'ok', redis: true });
  });
});
