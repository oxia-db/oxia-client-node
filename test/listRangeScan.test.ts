// Copyright 2025 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { OxiaClient } from '../src/index.js';
import { OxiaContainer } from './oxiaContainer.js';

const newKey = () => `/test-${randomUUID().replace(/-/g, '')}`;
const decode = (v: Uint8Array | undefined) => new TextDecoder().decode(v);

describe('OxiaClient — list / rangeScan / deleteRange (multi-shard)', () => {
  const container = new OxiaContainer(5);
  let client: OxiaClient;

  beforeAll(async () => {
    await container.start();
    client = await OxiaClient.connect(container.serviceUrl());
  });

  afterAll(async () => {
    await client?.close();
    await container.stop();
  });

  it('list returns keys in hierarchical order across shards', async () => {
    const prefix = newKey();
    const suffixes = ['/a', '/b', '/c', '/d'];
    for (const s of suffixes) await client.put(prefix + s, 'v');

    const keys = await client.list(`${prefix}/a`, `${prefix}/e`);
    expect(keys).toEqual(suffixes.map((s) => prefix + s));
  });

  it('list on an empty range returns []', async () => {
    const prefix = newKey();
    await client.put(`${prefix}/a`, '0');
    expect(await client.list(`${prefix}/y`, `${prefix}/z`)).toEqual([]);
    expect(await client.list('ZZZ_nonexistent_a', 'ZZZ_nonexistent_z')).toEqual([]);
  });

  it('rangeScan yields keys and values in hierarchical order', async () => {
    const prefix = newKey();
    const pairs: [string, string][] = [
      ['/b', '1'],
      ['/a', '0'],
      ['/d', '3'],
      ['/c', '2'],
      ['/e', '4'],
    ];
    for (const [s, v] of pairs) await client.put(prefix + s, v);

    const seen: [string, string][] = [];
    for await (const r of client.rangeScan(`${prefix}/b`, `${prefix}/e`)) {
      seen.push([r.key, decode(r.value)]);
    }
    expect(seen).toEqual([
      [`${prefix}/b`, '1'],
      [`${prefix}/c`, '2'],
      [`${prefix}/d`, '3'],
    ]);
  });

  it('deleteRange removes only keys in [min, max)', async () => {
    const prefix = newKey();
    for (const s of ['/a', '/b', '/c', '/d']) await client.put(prefix + s, 'v');

    await client.deleteRange(`${prefix}/b`, `${prefix}/d`);

    expect(await client.list(`${prefix}/a`, `${prefix}/e`)).toEqual([`${prefix}/a`, `${prefix}/d`]);
  });
});

describe('OxiaClient — key order consistency across shards', () => {
  // Isolated containers: a range spanning different slash-counts can bleed
  // across unrelated prefixes under hierarchical key sorting, so keys from
  // other tests would skew the comparison. The single-shard server is the
  // reference: it returns its keys in the namespace's own order, with no
  // merge on the client.
  const single = new OxiaContainer(1);
  const sharded = new OxiaContainer(3);
  let reference: OxiaClient;
  let client: OxiaClient;

  beforeAll(async () => {
    await Promise.all([single.start(), sharded.start()]);
    reference = await OxiaClient.connect(single.serviceUrl());
    client = await OxiaClient.connect(sharded.serviceUrl());
  });

  afterAll(async () => {
    await reference?.close();
    await client?.close();
    await Promise.all([single.stop(), sharded.stop()]);
  });

  it('list and rangeScan merge shards in the order a single shard keeps', async () => {
    const prefix = newKey();
    // Hierarchical and natural order disagree on these, so a merge in the
    // wrong order would show.
    const suffixes = ['/a', '/aa', '/a/b', '/a/b/c', '/aa/a', '/b', '/b/a', '/b/ab'];
    for (const s of suffixes) {
      await reference.put(prefix + s, 'v');
      await client.put(prefix + s, 'v');
    }

    const lo = `${prefix}/`;
    const hi = `${prefix}/~/~/~/~`;
    const expected = await reference.list(lo, hi);
    expect(expected).toHaveLength(suffixes.length);
    // Guard: this test would silently pass if the server's order were the
    // natural one.
    expect([...expected].sort()).not.toEqual(expected);
    expect(await client.list(lo, hi)).toEqual(expected);

    const scanned: string[] = [];
    for await (const r of client.rangeScan(lo, hi)) scanned.push(r.key);
    expect(scanned).toEqual(expected);
  });
});

describe('OxiaClient — partition routing (multi-shard)', () => {
  const container = new OxiaContainer(5);
  let client: OxiaClient;

  beforeAll(async () => {
    await container.start();
    client = await OxiaClient.connect(container.serviceUrl());
  });

  afterAll(async () => {
    await client?.close();
    await container.stop();
  });

  it('partitionKey co-locates records; list/delete/deleteRange are partition-scoped', async () => {
    const pk = 'pk-1';
    await client.put('item-a', '0', { partitionKey: pk });
    await client.put('item-b', '1', { partitionKey: pk });
    await client.put('item-c', '2', { partitionKey: pk });

    // Same-partition reads/lists work.
    const got = await client.get('item-a', { partitionKey: pk });
    expect(decode(got.value)).toBe('0');
    expect(await client.list('item-', 'item-~', { partitionKey: pk })).toEqual([
      'item-a',
      'item-b',
      'item-c',
    ]);

    // A wrong partition key routes to (with overwhelming probability) a
    // different shard — list returns nothing.
    expect(await client.list('item-', 'item-~', { partitionKey: 'pk-wrong' })).toEqual([]);

    // delete on the wrong partition: no-op.
    expect(await client.delete('item-c', { partitionKey: 'pk-wrong' })).toBe(false);
    expect(await client.delete('item-c', { partitionKey: pk })).toBe(true);

    // deleteRange with wrong partition: no-op; with right partition: clears.
    await client.deleteRange('item-', 'item-~', { partitionKey: 'pk-wrong' });
    expect(await client.list('item-', 'item-~', { partitionKey: pk })).toEqual([
      'item-a',
      'item-b',
    ]);

    await client.deleteRange('item-', 'item-~', { partitionKey: pk });
    expect(await client.list('item-', 'item-~', { partitionKey: pk })).toEqual([]);
  });
});
