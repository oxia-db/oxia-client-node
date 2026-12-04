// Copyright 2025 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The native half of `@oxia-db/client`.
//!
//! This module is deliberately thin. It owns the client thread and the
//! conversions to and from the native types, and nothing else: the public
//! API, its documentation, its option checks, and its `Version` and error
//! classes all live in the TypeScript layer in `src/`, which is what users
//! import. Everything here is passed as plain objects, which that layer
//! turns into those classes.

mod auth;
mod errors;
mod runtime;
mod streams;

use std::collections::HashMap;
use std::time::Duration;

use napi::Env;
use napi::bindgen_prelude::{Either, PromiseRaw, Uint8Array};
use napi_derive::napi;
use oxia::{ComparisonType, OxiaClientBuilder, OxiaError};

use crate::auth::TokenCache;
use crate::runtime::{Pending, Worker, rejected};
use crate::streams::{NotificationStream, RangeScanStream, SequenceUpdatesStream, Subscription};

/// The options of [`connect`], with their defaults already applied.
#[napi(object)]
pub struct ConnectOptions {
    pub service_address: String,
    pub namespace: String,
    pub init_timeout_ms: u32,
    pub request_timeout_ms: u32,
    pub session_timeout_ms: u32,
    pub heartbeat_interval_ms: u32,
    pub client_identifier: Option<String>,
}

#[napi(object)]
pub struct PutOptions {
    pub partition_key: Option<String>,
    pub expected_version_id: Option<i64>,
    pub ephemeral: Option<bool>,
    pub sequence_keys_deltas: Option<Vec<i64>>,
    pub secondary_indexes: Option<HashMap<String, String>>,
}

#[napi(object)]
pub struct DeleteOptions {
    pub partition_key: Option<String>,
    pub expected_version_id: Option<i64>,
}

#[napi(object)]
pub struct GetOptions {
    pub partition_key: Option<String>,
    /// The ordinal of `ComparisonType`.
    pub comparison_type: Option<u32>,
    pub include_value: Option<bool>,
    pub use_index: Option<String>,
}

/// The options of `list` and `rangeScan`.
#[napi(object)]
pub struct RangeOptions {
    pub partition_key: Option<String>,
    pub use_index: Option<String>,
}

#[napi(object, object_from_js = false)]
pub struct Version {
    pub version_id: i64,
    pub modifications_count: i64,
    /// Milliseconds since the epoch.
    pub created_timestamp: i64,
    /// Milliseconds since the epoch.
    pub modified_timestamp: i64,
    pub session_id: Option<i64>,
    pub client_identity: Option<String>,
}

impl From<oxia::Version> for Version {
    fn from(version: oxia::Version) -> Self {
        Version {
            version_id: version.version_id,
            modifications_count: version.modifications_count,
            created_timestamp: version.created_timestamp as i64,
            modified_timestamp: version.modified_timestamp as i64,
            session_id: version.session_id,
            client_identity: version.client_identity,
        }
    }
}

#[napi(object, object_from_js = false)]
pub struct PutResult {
    pub key: String,
    pub version: Version,
}

impl From<oxia::PutResult> for PutResult {
    fn from(result: oxia::PutResult) -> Self {
        PutResult {
            key: result.key,
            version: result.version.into(),
        }
    }
}

/// A record: its key, its value when one was asked for, and its version.
#[napi(object, object_from_js = false)]
pub struct GetResult {
    pub key: String,
    pub value: Option<Uint8Array>,
    pub version: Version,
}

impl From<oxia::GetResult> for GetResult {
    fn from(record: oxia::GetResult) -> Self {
        GetResult {
            key: record.key,
            value: record.value.map(Uint8Array::with_data_copied),
            version: record.version.into(),
        }
    }
}

#[napi(object, object_from_js = false)]
pub struct Notification {
    /// The ordinal of `NotificationType`.
    #[napi(js_name = "type")]
    pub kind: u32,
    pub key: String,
    /// 0 for a deletion.
    pub version_id: i64,
    pub key_range_end: Option<String>,
}

impl Notification {
    /// `None` for a notification the TypeScript API has no type for.
    fn from_native(notification: oxia::Notification) -> Option<Self> {
        let (kind, key, version_id, key_range_end) = match notification {
            oxia::Notification::KeyCreated { key, version_id } => (0, key, version_id, None),
            oxia::Notification::KeyModified { key, version_id } => (1, key, version_id, None),
            oxia::Notification::KeyDeleted { key } => (2, key, None, None),
            oxia::Notification::KeyRangeDeleted {
                key,
                key_range_last,
            } => (3, key, None, key_range_last),
            // `NotificationsMissed`, and any kind added to the protocol after
            // this build.
            _ => return None,
        };
        Some(Notification {
            kind,
            key,
            version_id: version_id.unwrap_or(0),
            key_range_end,
        })
    }
}

/// The ordinals of the TypeScript `ComparisonType`.
fn comparison(value: Option<u32>) -> Result<ComparisonType, OxiaError> {
    match value.unwrap_or(0) {
        0 => Ok(ComparisonType::Equal),
        1 => Ok(ComparisonType::Floor),
        2 => Ok(ComparisonType::Ceiling),
        3 => Ok(ComparisonType::Lower),
        4 => Ok(ComparisonType::Higher),
        other => Err(OxiaError::InvalidArgument(format!(
            "unknown comparison type {other}"
        ))),
    }
}

/// Connects to the cluster, on a thread of the client's own.
///
/// The promise settles once the client is connected, or with the error that
/// stopped it, at the latest after `initTimeoutMs`.
#[napi(ts_return_type = "Promise<NativeClient>")]
pub fn connect<'env>(
    env: &'env Env,
    options: ConnectOptions,
    tokens: Option<&TokenCache>,
) -> napi::Result<PromiseRaw<'env, NativeClient>> {
    let mut builder = OxiaClientBuilder::new()
        .service_address(options.service_address)
        .namespace(options.namespace)
        .request_timeout(Duration::from_millis(options.request_timeout_ms.into()))
        .session_timeout(Duration::from_millis(options.session_timeout_ms.into()))
        .session_keep_alive(Duration::from_millis(options.heartbeat_interval_ms.into()));
    if let Some(identity) = options.client_identifier {
        builder = builder.identity(identity);
    }
    if let Some(tokens) = tokens {
        builder = builder.auth_token_provider(tokens.provider());
    }
    let (connected, promise) = Pending::new(env, rejected)?;
    let init_timeout = Duration::from_millis(options.init_timeout_ms.into());
    Worker::start(builder, init_timeout, connected)?;
    Ok(promise)
}

/// An open client, on its own thread.
#[napi]
pub struct NativeClient {
    worker: Worker,
}

impl NativeClient {
    pub(crate) fn new(worker: Worker) -> Self {
        NativeClient { worker }
    }
}

#[napi]
impl NativeClient {
    #[napi(ts_return_type = "Promise<PutResult>")]
    pub fn put<'env>(
        &self,
        env: &'env Env,
        key: String,
        value: Either<String, Uint8Array>,
        options: PutOptions,
    ) -> napi::Result<PromiseRaw<'env, PutResult>> {
        let value = match value {
            Either::A(value) => value.into_bytes(),
            Either::B(value) => value.to_vec(),
        };
        self.worker.run(
            env,
            move |client| async move {
                let mut put = client.put(key, value);
                if let Some(partition_key) = options.partition_key {
                    put = put.partition_key(partition_key);
                }
                if let Some(expected_version_id) = options.expected_version_id {
                    put = put.expected_version_id(expected_version_id);
                }
                if options.ephemeral == Some(true) {
                    put = put.ephemeral();
                }
                if let Some(deltas) = options.sequence_keys_deltas {
                    let deltas = deltas
                        .into_iter()
                        .map(u64::try_from)
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|_| {
                            OxiaError::InvalidArgument(
                                "sequenceKeysDeltas must not be negative".to_string(),
                            )
                        })?;
                    put = put.sequence_key_deltas(deltas);
                }
                for (name, value) in options.secondary_indexes.into_iter().flatten() {
                    put = put.secondary_index(name, value);
                }
                put.await
            },
            PutResult::from,
        )
    }

    #[napi(ts_return_type = "Promise<GetResult>")]
    pub fn get<'env>(
        &self,
        env: &'env Env,
        key: String,
        options: GetOptions,
    ) -> napi::Result<PromiseRaw<'env, GetResult>> {
        self.worker.run(
            env,
            move |client| async move {
                let mut get = client
                    .get(key)
                    .comparison(comparison(options.comparison_type)?);
                if let Some(partition_key) = options.partition_key {
                    get = get.partition_key(partition_key);
                }
                if let Some(include_value) = options.include_value {
                    get = get.include_value(include_value);
                }
                if let Some(index) = options.use_index {
                    get = get.use_index(index);
                }
                get.await
            },
            GetResult::from,
        )
    }

    /// `false` when there was no such record, which is not an error here.
    #[napi(ts_return_type = "Promise<boolean>")]
    pub fn delete<'env>(
        &self,
        env: &'env Env,
        key: String,
        options: DeleteOptions,
    ) -> napi::Result<PromiseRaw<'env, bool>> {
        self.worker.run(
            env,
            move |client| async move {
                let mut delete = client.delete(key);
                if let Some(partition_key) = options.partition_key {
                    delete = delete.partition_key(partition_key);
                }
                if let Some(expected_version_id) = options.expected_version_id {
                    delete = delete.expected_version_id(expected_version_id);
                }
                match delete.await {
                    Ok(()) => Ok(true),
                    Err(OxiaError::KeyNotFound) => Ok(false),
                    Err(err) => Err(err),
                }
            },
            |deleted| deleted,
        )
    }

    #[napi(ts_return_type = "Promise<void>")]
    pub fn delete_range<'env>(
        &self,
        env: &'env Env,
        min_key_inclusive: String,
        max_key_exclusive: String,
        partition_key: Option<String>,
    ) -> napi::Result<PromiseRaw<'env, ()>> {
        self.worker.run(
            env,
            move |client| async move {
                let mut delete = client.delete_range(min_key_inclusive, max_key_exclusive);
                if let Some(partition_key) = partition_key {
                    delete = delete.partition_key(partition_key);
                }
                delete.await
            },
            |()| (),
        )
    }

    #[napi(ts_return_type = "Promise<Array<string>>")]
    pub fn list<'env>(
        &self,
        env: &'env Env,
        min_key_inclusive: String,
        max_key_exclusive: String,
        options: RangeOptions,
    ) -> napi::Result<PromiseRaw<'env, Vec<String>>> {
        self.worker.run(
            env,
            move |client| async move {
                let mut list = client.list(min_key_inclusive, max_key_exclusive);
                if let Some(partition_key) = options.partition_key {
                    list = list.partition_key(partition_key);
                }
                if let Some(index) = options.use_index {
                    list = list.use_index(index);
                }
                list.await
            },
            |keys| keys,
        )
    }

    /// Opens the scan in the background: a failure to open it is reported
    /// by the first `next()`.
    #[napi]
    pub fn range_scan(
        &self,
        min_key_inclusive: String,
        max_key_exclusive: String,
        options: RangeOptions,
    ) -> RangeScanStream {
        RangeScanStream {
            subscription: Subscription::open(&self.worker, move |client| async move {
                let mut scan = client.range_scan(min_key_inclusive, max_key_exclusive);
                if let Some(partition_key) = options.partition_key {
                    scan = scan.partition_key(partition_key);
                }
                if let Some(index) = options.use_index {
                    scan = scan.use_index(index);
                }
                scan.stream().await
            }),
        }
    }

    /// Subscribes in the background: a failure to subscribe is reported by
    /// the first `next()`. The operations issued after this wait until the
    /// subscription is live — at most the request timeout — so that it sees
    /// their changes.
    #[napi]
    pub fn notifications(&self) -> NotificationStream {
        NotificationStream {
            subscription: Subscription::open_first(&self.worker, |client| async move {
                use futures::StreamExt;
                client.notifications().await.map(|n| n.map(Ok))
            }),
        }
    }

    /// Subscribes in the background: a failure to subscribe is reported by
    /// the first `next()`. The subscription request is sent before the
    /// operations issued after this, though it is not live yet when they
    /// are: the native client has no signal for that.
    #[napi]
    pub fn sequence_updates(
        &self,
        prefix_key: String,
        partition_key: String,
    ) -> SequenceUpdatesStream {
        SequenceUpdatesStream {
            subscription: Subscription::open_first(&self.worker, move |client| async move {
                use futures::StreamExt;
                client
                    .sequence_updates(prefix_key, partition_key)
                    .await
                    .map(|u| u.map(Ok))
            }),
        }
    }

    /// Flushes what is queued, closes the sessions, which removes this
    /// client's ephemeral records, and stops the client's thread. Closing a
    /// closed client succeeds.
    #[napi(ts_return_type = "Promise<void>")]
    pub fn close<'env>(&self, env: &'env Env) -> napi::Result<PromiseRaw<'env, ()>> {
        self.worker.close(env)
    }
}
