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

//! The bearer token sent with every request.
//!
//! The native client asks for a token synchronously, on its own thread,
//! once per request; the TypeScript `Authentication` produces one
//! asynchronously, on the JavaScript thread. The cache in between hands out
//! the last token produced, and each time it does, asks JavaScript for a
//! fresh one — one refresh at a time. A rotated token is therefore sent from
//! the request after the one that asked for it.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use napi::Status;
use napi::bindgen_prelude::Unknown;
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi_derive::napi;

/// Called without arguments; weak, so that it does not keep the process
/// alive on its own.
type Refresh = ThreadsafeFunction<(), Unknown<'static>, (), Status, false, true>;

struct State {
    token: Mutex<String>,
    refreshing: AtomicBool,
    refresh: Refresh,
}

/// The last token the TypeScript `Authentication` produced.
#[napi]
pub struct TokenCache {
    state: Arc<State>,
}

#[napi]
impl TokenCache {
    /// `refresh` is called to ask for a fresh token, which it hands back
    /// with `update`.
    #[napi(constructor, ts_args_type = "token: string, refresh: () => void")]
    pub fn new(token: String, refresh: Refresh) -> Self {
        TokenCache {
            state: Arc::new(State {
                token: Mutex::new(token),
                refreshing: AtomicBool::new(false),
                refresh,
            }),
        }
    }

    /// Ends a refresh: with the fresh token, or, when the refresh failed,
    /// without one, which keeps the current token.
    #[napi]
    pub fn update(&self, token: Option<String>) {
        if let Some(token) = token {
            *self.state.token.lock().unwrap_or_else(|e| e.into_inner()) = token;
        }
        self.state.refreshing.store(false, Ordering::Release);
    }
}

impl TokenCache {
    pub(crate) fn provider(&self) -> impl oxia::TokenProvider + 'static {
        Provider(self.state.clone())
    }
}

struct Provider(Arc<State>);

impl oxia::TokenProvider for Provider {
    fn token(&self) -> String {
        let token = self
            .0
            .token
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if !self.0.refreshing.swap(true, Ordering::AcqRel) {
            let status = self
                .0
                .refresh
                .call((), ThreadsafeFunctionCallMode::NonBlocking);
            // Not queued — JavaScript is shutting down — so no update will
            // end this refresh.
            if status != Status::Ok {
                self.0.refreshing.store(false, Ordering::Release);
            }
        }
        token
    }
}
