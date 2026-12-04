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

//! Turns a native [`OxiaError`] into the error a promise is rejected with.
//!
//! The error classes stay in TypeScript, in `src/exceptions.ts`, so that
//! they keep their documentation and their identity for `instanceof`. A
//! promise is rejected here with a plain `Error` whose `code` names the
//! class the TypeScript layer rethrows it as.

use napi::bindgen_prelude::{JsObjectValue, JsValue};
use napi::{Env, Status};
use oxia::OxiaError;

/// The `code` an error is reported with.
///
/// The four outcomes the TypeScript API documents have a class of their
/// own; everything else — timeouts, disconnections, a closed client, a gRPC
/// status — is the base `OxiaError`.
fn code(err: &OxiaError) -> &'static str {
    match err {
        OxiaError::KeyNotFound => "KeyNotFound",
        OxiaError::UnexpectedVersionId => "UnexpectedVersionId",
        OxiaError::SessionExpired => "SessionNotFound",
        OxiaError::InvalidArgument(_) => "InvalidOptions",
        _ => "Oxia",
    }
}

/// The error to reject a promise with. Runs on the JavaScript thread.
pub(crate) fn to_js(env: &Env, err: OxiaError) -> napi::Error {
    let reason = err.to_string();
    let build = || -> napi::Result<napi::Error> {
        let mut error = env.create_error(napi::Error::new(Status::GenericFailure, &reason))?;
        error.set_named_property("code", code(&err))?;
        Ok(napi::Error::from(error.to_unknown()))
    };
    // Building the object failed: reject with a fresh error instead, which
    // the TypeScript layer reports as the base `OxiaError`.
    build().unwrap_or_else(|_| napi::Error::new(Status::GenericFailure, reason))
}
