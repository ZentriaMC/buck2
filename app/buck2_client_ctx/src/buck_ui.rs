/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! The page where a person can look at a command's events, for the `Buck UI:` line.

use buck2_core::buck2_env;

/// The run page of the command with `trace_id`: `<BUCK2_STENO_UI_URL>/runs/<trace id>`. `None`
/// when the variable is unset or blank, and then the consoles print the trace ID as they always do.
pub fn run_page_url(trace_id: &str) -> Option<String> {
    let base = buck2_env!("BUCK2_STENO_UI_URL").ok().flatten()?;
    let base = base.trim().trim_end_matches('/');
    if base.is_empty() {
        return None;
    }
    Some(format!("{base}/runs/{trace_id}"))
}
