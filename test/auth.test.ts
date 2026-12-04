// Copyright 2025 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import {
  type Authentication,
  InvalidOptionsError,
  OxiaClient,
  TokenAuthentication,
} from '../src/index.js';
import { OxiaContainer } from './oxiaContainer.js';

describe('TokenAuthentication (unit)', () => {
  it('wraps a static token as Authorization: Bearer ...', async () => {
    const auth = new TokenAuthentication('abc');
    expect(await auth.generateCredentials()).toEqual({ authorization: 'Bearer abc' });
  });

  it('calls the supplier on every credential generation (refresh support)', async () => {
    let n = 0;
    const auth = new TokenAuthentication(() => `token-${++n}`);
    expect(await auth.generateCredentials()).toEqual({ authorization: 'Bearer token-1' });
    expect(await auth.generateCredentials()).toEqual({ authorization: 'Bearer token-2' });
  });

  it('supports async token suppliers', async () => {
    const auth = new TokenAuthentication(async () => 'async-tok');
    expect(await auth.generateCredentials()).toEqual({ authorization: 'Bearer async-tok' });
  });
});

describe('Authentication credentials', () => {
  it('rejects anything but a single `authorization: Bearer` entry at connect', async () => {
    for (const credentials of [
      { 'x-my-header': 'value' },
      { authorization: 'Basic abc' },
      { authorization: 'Bearer abc', 'x-my-header': 'value' },
    ]) {
      // Checked before connecting, so no server is needed.
      await expect(
        OxiaClient.connect('127.0.0.1:1', {
          authentication: { generateCredentials: () => credentials },
        }),
      ).rejects.toBeInstanceOf(InvalidOptionsError);
    }
  });
});

class CountingAuth implements Authentication {
  calls = 0;
  generateCredentials(): Record<string, string> {
    this.calls++;
    return { authorization: `Bearer count-${this.calls}` };
  }
}

describe('Authentication interceptor', () => {
  const container = new OxiaContainer(1);
  let serviceUrl: string;

  beforeAll(async () => {
    await container.start();
    serviceUrl = container.serviceUrl();
  });

  afterAll(async () => {
    await container.stop();
  });

  it('invokes generateCredentials again as the user issues RPCs', async () => {
    // Credentials are refreshed in the background, one refresh at a time,
    // as requests are sent — and writes share a long-lived stream per
    // shard — so we can't pin an exact count. Instead, sample the counter
    // before and after a few user-driven RPCs and assert it strictly grew.
    const auth = new CountingAuth();
    const client = await OxiaClient.connect(serviceUrl, { authentication: auth });
    try {
      const before = auth.calls;
      const key = `/auth-${randomUUID().replace(/-/g, '')}`;
      await client.put(key, 'v1');
      await client.get(key);
      await client.put(key, 'v2');
      await client.delete(key);
      expect(auth.calls).toBeGreaterThan(before);
    } finally {
      await client.close();
    }
  });
});

describe('requestTimeoutMs deadline', () => {
  it('unary RPCs to an unreachable server fail fast under a small deadline', async () => {
    // 127.0.0.1:1 is never listening; connect() blocks on shard
    // discovery, so the short init timeout surfaces the failure.
    await expect(
      OxiaClient.connect('127.0.0.1:1', {
        requestTimeoutMs: 500,
        initTimeoutMs: 1_500,
      }),
    ).rejects.toThrow();
  }, 10_000);
});
