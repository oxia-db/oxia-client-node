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

//! The handles JavaScript pulls a native stream through.
//!
//! None of the native stream types is `Send`, so a stream stays on the
//! client's thread: a task there forwards its items into a channel, which
//! backpressures once [`STREAM_BUFFER`] of them are waiting. A pull is a job
//! on that thread too; it waits for the next item and takes along whatever
//! else is already waiting, so a fast stream crosses to JavaScript in
//! batches.

use std::sync::Arc;

use futures::channel::mpsc;
use futures::future::{AbortHandle, Abortable};
use futures::{SinkExt, Stream, StreamExt};
use napi::Env;
use napi::bindgen_prelude::{PromiseRaw, ToNapiValue};
use napi_derive::napi;
use oxia::{OxiaClient, OxiaError};

use crate::runtime::{Job, Pending, Worker};
use crate::{GetResult, Notification};

/// How many items a stream buffers ahead of its consumer.
const STREAM_BUFFER: usize = 1000;

/// The most items one pull hands to JavaScript.
const MAX_BATCH: usize = 1000;

struct Receiver<T> {
    items: mpsc::Receiver<Result<T, OxiaError>>,
    /// An error that arrived behind items already pulled, for the next pull.
    error: Option<OxiaError>,
}

impl<T> Receiver<T> {
    /// The next batch of items, `None` once the stream is over.
    async fn pull(&mut self) -> Result<Option<Vec<T>>, OxiaError> {
        if let Some(err) = self.error.take() {
            return Err(err);
        }
        let mut batch = match self.items.next().await {
            None => return Ok(None),
            Some(Err(err)) => return Err(err),
            Some(Ok(item)) => vec![item],
        };
        while batch.len() < MAX_BATCH {
            match self.items.try_recv() {
                Ok(Ok(item)) => batch.push(item),
                Ok(Err(err)) => {
                    self.error = Some(err);
                    break;
                }
                // Nothing more is waiting, or the stream is over: the next
                // pull finds out which.
                Err(_) => break,
            }
        }
        Ok(Some(batch))
    }
}

/// The consumer's end of a stream open on the client's thread.
pub(crate) struct Subscription<T> {
    worker: Worker,
    receiver: Arc<futures::lock::Mutex<Receiver<T>>>,
    /// Stops the forwarding task, which drops the native stream.
    forwarding: AbortHandle,
}

impl<T: Send + 'static> Subscription<T> {
    /// Opens a stream on the client's thread, alongside the operations
    /// issued after it.
    ///
    /// Returns at once: a failure to open is reported by the first pull.
    pub(crate) fn open<F, Fut, S>(worker: &Worker, open: F) -> Self
    where
        F: FnOnce(OxiaClient) -> Fut + Send + 'static,
        Fut: Future<Output = Result<S, OxiaError>> + 'static,
        S: Stream<Item = Result<T, OxiaError>> + 'static,
    {
        Self::start(worker, open, false)
    }

    /// Opens a stream on the client's thread before the thread takes any
    /// operation issued after it, so that a subscription that is live once
    /// open sees the changes they make.
    ///
    /// Returns at once: a failure to open is reported by the first pull.
    pub(crate) fn open_first<F, Fut, S>(worker: &Worker, open: F) -> Self
    where
        F: FnOnce(OxiaClient) -> Fut + Send + 'static,
        Fut: Future<Output = Result<S, OxiaError>> + 'static,
        S: Stream<Item = Result<T, OxiaError>> + 'static,
    {
        Self::start(worker, open, true)
    }

    fn start<F, Fut, S>(worker: &Worker, open: F, first: bool) -> Self
    where
        F: FnOnce(OxiaClient) -> Fut + Send + 'static,
        Fut: Future<Output = Result<S, OxiaError>> + 'static,
        S: Stream<Item = Result<T, OxiaError>> + 'static,
    {
        let (mut sender, items) = mpsc::channel(STREAM_BUFFER);
        let (forwarding, registration) = AbortHandle::new_pair();
        let job: Job = Box::new(move |client| {
            Box::pin(async move {
                let stream = match open(client).await {
                    Ok(stream) => stream,
                    Err(err) => {
                        // Nothing was sent yet, so there is room for it.
                        let _ = sender.try_send(Err(err));
                        return;
                    }
                };
                let forward = async move {
                    futures::pin_mut!(stream);
                    while let Some(item) = stream.next().await {
                        // The consumer is gone.
                        if sender.send(item).await.is_err() {
                            return;
                        }
                    }
                };
                // Aborted when the consumer closes the stream. Either way,
                // the end of this task drops the sender, which ends the
                // consumer's pulls once they have drained what is buffered.
                compio::runtime::spawn(Abortable::new(forward, registration)).detach();
            })
        });
        if first {
            worker.submit_first(job);
        } else {
            worker.submit(job);
        }
        Subscription {
            worker: worker.clone(),
            receiver: Arc::new(futures::lock::Mutex::new(Receiver { items, error: None })),
            forwarding,
        }
    }

    /// The promise of the next batch of items, converted on the JavaScript
    /// thread by `convert`, or of `null` once the stream is over — which it
    /// also is once the stream or the client is closed.
    pub(crate) fn next<'env, D>(
        &self,
        env: &'env Env,
        convert: fn(Vec<T>) -> D,
    ) -> napi::Result<PromiseRaw<'env, Option<D>>>
    where
        D: ToNapiValue + 'static,
    {
        let (pending, promise) = Pending::new(env, |_| Ok(None))?;
        let receiver = self.receiver.clone();
        self.worker.submit(Box::new(move |_| {
            Box::pin(async move {
                let batch = receiver.lock().await.pull().await;
                pending.settle(batch, move |batch| batch.map(convert));
            })
        }));
        Ok(promise)
    }

    /// Stops the stream. Idempotent.
    pub(crate) fn close(&self) {
        self.forwarding.abort();
    }
}

impl<T> Drop for Subscription<T> {
    fn drop(&mut self) {
        self.forwarding.abort();
    }
}

/// The records of a range scan, in key order across shards.
#[napi]
pub struct RangeScanStream {
    pub(crate) subscription: Subscription<oxia::GetResult>,
}

#[napi]
impl RangeScanStream {
    #[napi(ts_return_type = "Promise<Array<GetResult> | null>")]
    pub fn next<'env>(
        &self,
        env: &'env Env,
    ) -> napi::Result<PromiseRaw<'env, Option<Vec<GetResult>>>> {
        self.subscription.next(env, |batch| {
            batch.into_iter().map(GetResult::from).collect()
        })
    }

    #[napi]
    pub fn close(&self) {
        self.subscription.close();
    }
}

/// The change notifications of every shard.
#[napi]
pub struct NotificationStream {
    pub(crate) subscription: Subscription<oxia::Notification>,
}

#[napi]
impl NotificationStream {
    /// A batch may come out empty: a notification the TypeScript API has no
    /// type for is dropped from it.
    #[napi(ts_return_type = "Promise<Array<Notification> | null>")]
    pub fn next<'env>(
        &self,
        env: &'env Env,
    ) -> napi::Result<PromiseRaw<'env, Option<Vec<Notification>>>> {
        self.subscription.next(env, |batch| {
            batch
                .into_iter()
                .filter_map(Notification::from_native)
                .collect()
        })
    }

    #[napi]
    pub fn close(&self) {
        self.subscription.close();
    }
}

/// The highest key of a sequence, each time it advances.
#[napi]
pub struct SequenceUpdatesStream {
    pub(crate) subscription: Subscription<String>,
}

#[napi]
impl SequenceUpdatesStream {
    #[napi(ts_return_type = "Promise<Array<string> | null>")]
    pub fn next<'env>(
        &self,
        env: &'env Env,
    ) -> napi::Result<PromiseRaw<'env, Option<Vec<String>>>> {
        self.subscription.next(env, |batch| batch)
    }

    #[napi]
    pub fn close(&self) {
        self.subscription.close();
    }
}
