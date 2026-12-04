// Copyright 2025 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

const DEFAULT_HEARTBEAT_FLOOR_MS = 2_000;

/**
 * The interval between session heartbeats for the given options.
 *
 * @throws RangeError if `heartbeatIntervalMs` is not in
 *   `(0, sessionTimeoutMs)`, or if it is unset and `sessionTimeoutMs` is
 *   below 2s.
 */
export function resolveHeartbeatIntervalMs(
  sessionTimeoutMs: number,
  heartbeatIntervalMs?: number,
): number {
  if (heartbeatIntervalMs !== undefined) {
    if (heartbeatIntervalMs <= 0) {
      throw new RangeError('heartbeatIntervalMs must be greater than zero');
    }
    if (heartbeatIntervalMs >= sessionTimeoutMs) {
      throw new RangeError('heartbeatIntervalMs must be smaller than sessionTimeoutMs');
    }
    return heartbeatIntervalMs;
  }
  if (sessionTimeoutMs < DEFAULT_HEARTBEAT_FLOOR_MS) {
    throw new RangeError(
      `sessionTimeoutMs must be at least ${DEFAULT_HEARTBEAT_FLOOR_MS}ms when heartbeatIntervalMs is not provided (got ${sessionTimeoutMs})`,
    );
  }
  // Aim for ~10 heartbeats per timeout window, floor at 2s, and cap one
  // millisecond below the timeout so we always have room to schedule a
  // heartbeat before the local expiry check fires.
  const target = Math.max(Math.floor(sessionTimeoutMs / 10), DEFAULT_HEARTBEAT_FLOOR_MS);
  return Math.min(target, sessionTimeoutMs - 1);
}
