// This file is part of midnight-indexer.
// Copyright (C) Midnight Foundation
// SPDX-License-Identifier: Apache-2.0
// Licensed under the Apache License, Version 2.0 (the "License");
// You may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! What a test's thread logs and measures. A `#[tokio::test]` runs its tasks on that one thread.

use log::{
    Level, LevelFilter, Log, Metadata, Record,
    kv::{Error, Key, Value, VisitSource},
};
use metrics_exporter_prometheus::PrometheusRecorder;
use std::cell::RefCell;

thread_local! {
    static LOGGED: RefCell<Vec<(Level, String)>> = const { RefCell::new(vec![]) };
}

/// The value of a metric without labels, if it was ever set.
pub(crate) fn metric(recorder: &PrometheusRecorder, name: &str) -> Option<f64> {
    recorder
        .handle()
        .render()
        .lines()
        .filter_map(|line| line.split_once(' '))
        .find(|(metric, _)| *metric == name)
        .map(|(_, value)| value.parse().expect("a metric's value is a number"))
}

/// Record what is logged from now on.
pub(crate) fn capture_logs() {
    // Fails if another test of this process has set it.
    let _ = log::set_logger(&ThreadLogger);
    log::set_max_level(LevelFilter::Debug);
    LOGGED.take();
}

/// What this thread logged at `level` since [capture_logs]: each record's message, then its fields
/// as ` key=value`.
pub(crate) fn logged(level: Level) -> Vec<String> {
    LOGGED.with_borrow(|logged| {
        logged
            .iter()
            .filter(|(logged_at, _)| *logged_at == level)
            .map(|(_, record)| record.to_owned())
            .collect()
    })
}

struct ThreadLogger;

impl Log for ThreadLogger {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &Record<'_>) {
        struct Fields(String);
        impl<'kvs> VisitSource<'kvs> for Fields {
            fn visit_pair(&mut self, key: Key<'kvs>, value: Value<'kvs>) -> Result<(), Error> {
                self.0 += &format!(" {key}={value}");
                Ok(())
            }
        }

        let mut fields = Fields(record.args().to_string());
        record
            .key_values()
            .visit(&mut fields)
            .expect("fields are formatted");
        LOGGED.with_borrow_mut(|logged| logged.push((record.level(), fields.0)));
    }

    fn flush(&self) {}
}
