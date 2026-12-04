// Copyright 2025 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

/**
 * Pluggable authentication for the Oxia client. Implementations return
 * the bearer token to present to the server, as a single `authorization`
 * entry: `{ authorization: 'Bearer <token>' }`.
 *
 * {@link Authentication.generateCredentials} is invoked when the client
 * connects, and then again in the background as the client sends
 * requests, one invocation at a time, so dynamic token-refresh schemes
 * work by returning a fresh value on each call. Requests carry the latest
 * token obtained when they are sent; writes go over a long-lived stream
 * per shard, which carries the token current when it opens.
 */
export interface Authentication {
  /**
   * Return the credentials to present to the server: a single
   * `authorization` entry (the key is case-insensitive) whose value is
   * `Bearer <token>`.
   *
   * May return a plain object or a Promise for async refresh. If the
   * invocation at connect time throws, rejects or returns anything else,
   * `OxiaClient.connect` rejects; if a later one does, the client keeps
   * presenting the last token it obtained.
   */
  generateCredentials(): Promise<Record<string, string>> | Record<string, string>;
}

/**
 * Bearer-token authentication. Emits an `authorization: Bearer <token>`
 * entry. The token can be a static string or a (sync or async) callable
 * invoked each time the client refreshes its credentials — useful for
 * rotating credentials without reconnecting.
 *
 * @example
 * ```ts
 * new TokenAuthentication('my-static-token');
 * new TokenAuthentication(async () => await fetchTokenFromIdp());
 * ```
 */
export class TokenAuthentication implements Authentication {
  private readonly supplier: () => string | Promise<string>;

  /**
   * @param token A static bearer token, or a zero-argument callable
   *   (sync or async) that returns the current bearer token. The
   *   callable is invoked each time the client refreshes its
   *   credentials (see {@link Authentication}).
   */
  constructor(token: string | (() => string | Promise<string>)) {
    this.supplier = typeof token === 'function' ? token : () => token;
  }

  /**
   * Produce the `authorization` entry by resolving the token supplier.
   */
  async generateCredentials(): Promise<Record<string, string>> {
    const token = await this.supplier();
    return { authorization: `Bearer ${token}` };
  }
}
