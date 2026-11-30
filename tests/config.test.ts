import { describe, expect, it } from 'vitest';
import { loadConfig } from '../src/config.js';

describe('loadConfig', () => {
  it('applies the documented defaults', () => {
    const config = loadConfig({});
    expect(config.BROKER).toBe('kafka');
    expect(config.MAX_ATTEMPTS).toBe(5);
    expect(config.ALLOW_PRIVATE_ENDPOINTS).toBe(false);
  });

  it('rejects a backoff range that is inverted', () => {
    expect(() =>
      loadConfig({ BASE_BACKOFF_MS: '5000', MAX_BACKOFF_MS: '1000' }),
    ).toThrow(/BASE_BACKOFF_MS must not exceed MAX_BACKOFF_MS/);
  });

  it('rejects a delivery timeout that would pin a worker for minutes', () => {
    expect(() => loadConfig({ DELIVERY_TIMEOUT_MS: '600000' })).toThrow(
      /DELIVERY_TIMEOUT_MS above 120000/,
    );
  });

  it('rejects an absurd attempt ceiling', () => {
    expect(() => loadConfig({ MAX_ATTEMPTS: '100' })).toThrow(/MAX_ATTEMPTS above 25/);
  });

  it('requires a queue url when the sqs broker is selected', () => {
    expect(() => loadConfig({ BROKER: 'sqs' })).toThrow(/SQS_QUEUE_URL is required/);
    expect(loadConfig({ BROKER: 'sqs', SQS_QUEUE_URL: 'http://localhost:4566/q' }).BROKER).toBe(
      'sqs',
    );
  });

  it('still enforces the API key length', () => {
    expect(() => loadConfig({ API_KEY: 'short' })).toThrow(/at least 16 characters/);
  });
});
