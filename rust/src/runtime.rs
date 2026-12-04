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

//! The client thread behind a `NativeClient`.
//!
//! The native client is single-threaded: it lives on a thread of its own, in
//! a compio runtime, and every operation runs there. A JavaScript method
//! hands a job to that thread and returns a promise at once; the job settles
//! the promise when the operation is done, so the JavaScript thread never
//! waits on the client's.

use std::time::Duration;

use futures::StreamExt;
use futures::channel::mpsc;
use futures::future::LocalBoxFuture;
use napi::bindgen_prelude::{JsValue, PromiseRaw, ToNapiValue};
use napi::{Env, JsDeferred};
use oxia::{OxiaClient, OxiaClientBuilder, OxiaError};

use crate::errors::to_js;

/// An operation to run on the client's thread.
pub(crate) type Job = Box<dyn FnOnce(OxiaClient) -> LocalBoxFuture<'static, ()> + Send>;

type Resolver<D> = Box<dyn FnOnce(Env) -> napi::Result<D> + Send>;

/// What a promise settles with when its job never ran or never finished:
/// the client was closed first. Runs on the JavaScript thread.
pub(crate) type Abandoned<D> = fn(&Env) -> napi::Result<D>;

/// Rejects with the error of a closed client.
pub(crate) fn rejected<D>(env: &Env) -> napi::Result<D> {
    Err(to_js(env, OxiaError::Closed))
}

/// A promise handed to JavaScript, which a job settles from the client's
/// thread.
///
/// It is settled on drop too, with its [`Abandoned`] outcome, so that a job
/// that is dropped — the client closed with it queued or running — never
/// leaves its promise pending.
pub(crate) struct Pending<D: ToNapiValue + 'static> {
    deferred: Option<JsDeferred<D, Resolver<D>>>,
    abandoned: Abandoned<D>,
}

impl<D: ToNapiValue + 'static> Pending<D> {
    pub(crate) fn new(
        env: &Env,
        abandoned: Abandoned<D>,
    ) -> napi::Result<(Self, PromiseRaw<'_, D>)> {
        let (deferred, promise) = env.create_deferred::<D, Resolver<D>>()?;
        let pending = Pending {
            deferred: Some(deferred),
            abandoned,
        };
        Ok((pending, PromiseRaw::new(env.raw(), promise.raw())))
    }

    /// Settles the promise with `result`, which `convert` turns into its
    /// JavaScript value on the JavaScript thread.
    pub(crate) fn settle<T, C>(mut self, result: Result<T, OxiaError>, convert: C)
    where
        T: Send + 'static,
        C: FnOnce(T) -> D + Send + 'static,
    {
        if let Some(deferred) = self.deferred.take() {
            deferred.resolve(Box::new(move |env| match result {
                Ok(value) => Ok(convert(value)),
                Err(err) => Err(to_js(&env, err)),
            }));
        }
    }
}

impl<D: ToNapiValue + 'static> Drop for Pending<D> {
    fn drop(&mut self) {
        if let Some(deferred) = self.deferred.take() {
            let abandoned = self.abandoned;
            deferred.resolve(Box::new(move |env| abandoned(&env)));
        }
    }
}

pub(crate) enum Command {
    Run(Job),
    /// Runs to completion before the thread takes the next command.
    RunFirst(Job),
    /// Stops taking jobs, then closes the client and settles this.
    Close(Pending<()>),
}

/// The handle to a client's thread. Cloned into every open stream, so that
/// the thread runs until the client is closed, or until every handle is
/// gone.
#[derive(Clone)]
pub(crate) struct Worker {
    commands: mpsc::UnboundedSender<Command>,
}

impl Worker {
    /// Starts the client's thread, which connects and then settles
    /// `connected` with the handle to it.
    pub(crate) fn start(
        builder: OxiaClientBuilder,
        init_timeout: Duration,
        connected: Pending<crate::NativeClient>,
    ) -> std::io::Result<()> {
        let (commands, receiver) = mpsc::unbounded();
        let worker = Worker { commands };
        std::thread::Builder::new()
            .name("oxia-client".to_string())
            .spawn(move || run(builder, init_timeout, connected, worker, receiver))?;
        Ok(())
    }

    /// Hands a job to the client's thread. A job the thread is no longer
    /// there to take is dropped, which settles its promise as abandoned.
    pub(crate) fn submit(&self, job: Job) {
        let _ = self.commands.unbounded_send(Command::Run(job));
    }

    /// Hands a job to the client's thread, which finishes it before it
    /// takes the next one: every operation issued after it waits for it.
    pub(crate) fn submit_first(&self, job: Job) {
        let _ = self.commands.unbounded_send(Command::RunFirst(job));
    }

    /// Runs `op` on the client's thread and returns the promise of its
    /// result, which `convert` turns into its JavaScript value.
    pub(crate) fn run<'env, T, D, F, Fut>(
        &self,
        env: &'env Env,
        op: F,
        convert: fn(T) -> D,
    ) -> napi::Result<PromiseRaw<'env, D>>
    where
        T: Send + 'static,
        D: ToNapiValue + 'static,
        F: FnOnce(OxiaClient) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, OxiaError>> + 'static,
    {
        let (pending, promise) = Pending::new(env, rejected)?;
        self.submit(Box::new(move |client| {
            Box::pin(async move { pending.settle(op(client).await, convert) })
        }));
        Ok(promise)
    }

    /// Closes the client: flushes what is queued, closes the sessions, and
    /// stops the thread. Closing a closed client succeeds.
    pub(crate) fn close<'env>(&self, env: &'env Env) -> napi::Result<PromiseRaw<'env, ()>> {
        let (pending, promise) = Pending::new(env, |_| Ok(()))?;
        let _ = self.commands.unbounded_send(Command::Close(pending));
        Ok(promise)
    }
}

/// The body of the client's thread.
fn run(
    builder: OxiaClientBuilder,
    init_timeout: Duration,
    connected: Pending<crate::NativeClient>,
    worker: Worker,
    mut commands: mpsc::UnboundedReceiver<Command>,
) {
    let runtime = match compio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(err) => {
            let err = OxiaError::Disconnected(format!("cannot start the client runtime: {err}"));
            connected.settle(Err::<Worker, _>(err), crate::NativeClient::new);
            return;
        }
    };
    runtime.block_on(async move {
        let client = match compio::time::timeout(init_timeout, builder.build()).await {
            Ok(Ok(client)) => client,
            Ok(Err(err)) => {
                connected.settle(Err::<Worker, _>(err), crate::NativeClient::new);
                return;
            }
            Err(_) => {
                connected.settle(
                    Err::<Worker, _>(OxiaError::Timeout),
                    crate::NativeClient::new,
                );
                return;
            }
        };
        // From here the thread holds no handle to itself: it runs until a
        // close, or until every handle is gone.
        connected.settle(Ok(worker), crate::NativeClient::new);

        let mut closing = None;
        while let Some(command) = commands.next().await {
            match command {
                Command::Run(job) => compio::runtime::spawn(job(client.clone())).detach(),
                Command::RunFirst(job) => job(client.clone()).await,
                Command::Close(done) => {
                    closing = Some(done);
                    break;
                }
            }
        }
        let closed = client.close().await;
        if let Some(done) = closing {
            done.settle(closed, |()| ());
        }
        // Returning drops the jobs still queued or running, which settles
        // their promises as abandoned.
    });
}
