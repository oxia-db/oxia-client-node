// Copyright 2025 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

import { type ChildProcess, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { type AddressInfo, createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { GenericContainer, type StartedTestContainer, Wait } from 'testcontainers';

/** The line a standalone server logs once it serves. */
const READY = /Serving Prometheus metrics/;

/**
 * A standalone Oxia server for a test: a container, or — where there are no
 * Linux containers, as on the Windows runners — the `oxia` binary that the
 * `OXIA_BIN` environment variable points to, run as a child process.
 */
export class OxiaContainer {
  private started?: StartedTestContainer;
  private local?: { child: ChildProcess; dir: string; address: string };
  constructor(private readonly shards: number = 1) {}

  async start(): Promise<void> {
    const bin = process.env.OXIA_BIN;
    if (bin) {
      this.local = await startLocal(bin, this.shards);
      return;
    }
    // Not `latest`: a client merges reads across shards in the key order
    // the server reports, which releases before v0.18.0 do not.
    this.started = await new GenericContainer('oxia/oxia:nightly-beta')
      .withExposedPorts(6648)
      .withCommand(['oxia', 'standalone', `--shards=${this.shards}`])
      .withWaitStrategy(Wait.forLogMessage(READY))
      .start();
  }

  async stop(): Promise<void> {
    if (this.started) {
      await this.started.stop();
      this.started = undefined;
    }
    if (this.local) {
      const { child, dir } = this.local;
      this.local = undefined;
      if (child.exitCode === null && child.signalCode === null) {
        const exited = once(child, 'exit');
        child.kill();
        await exited;
      }
      // Windows releases the files of a killed process a little after it
      // exits.
      await rm(dir, { recursive: true, force: true, maxRetries: 10 });
    }
  }

  serviceUrl(): string {
    if (this.local) return this.local.address;
    if (!this.started) throw new Error('container not started');
    return `${this.started.getHost()}:${this.started.getMappedPort(6648)}`;
  }
}

async function startLocal(
  bin: string,
  shards: number,
): Promise<{ child: ChildProcess; dir: string; address: string }> {
  const dir = await mkdtemp(join(tmpdir(), 'oxia-'));
  // Every server needs ports of its own: several run at once.
  const address = `127.0.0.1:${await freePort()}`;
  const child = spawn(
    bin,
    [
      'standalone',
      `--shards=${shards}`,
      `--public-addr=${address}`,
      `--metrics-addr=127.0.0.1:${await freePort()}`,
      `--data-dir=${join(dir, 'db')}`,
      `--wal-dir=${join(dir, 'wal')}`,
    ],
    { stdio: ['ignore', 'pipe', 'pipe'] },
  );
  try {
    await new Promise<void>((resolve, reject) => {
      let output = '';
      const onData = (data: Buffer) => {
        output += data.toString();
        if (READY.test(output)) resolve();
      };
      child.stdout?.on('data', onData);
      child.stderr?.on('data', onData);
      child.once('error', reject);
      child.once('exit', (code) =>
        reject(new Error(`oxia exited with ${code} before serving:\n${output}`)),
      );
    });
  } catch (err) {
    child.kill();
    await rm(dir, { recursive: true, force: true, maxRetries: 10 });
    throw err;
  }
  // Keep draining the output, so that the server never blocks on a full pipe.
  child.stdout?.resume();
  child.stderr?.resume();
  return { child, dir, address };
}

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address() as AddressInfo;
      server.close(() => resolve(port));
    });
  });
}
