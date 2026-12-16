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

use crate::{
    infra::subxt_node::rpc::{
        Batch, Call, CallResult, Count, Error, MAX_SUBSCRIPTIONS, NodeRpc, REQUIRED_METHODS,
        ReconnectPolicy, Subscription, Transport, TransportError, WsTransport, json_size, method,
        metric,
        testing::{FakeNode, WsNode},
    },
    testing::{capture_logs, logged, metric as value_of},
};
use futures::{StreamExt, TryStreamExt, stream};
use http::HeaderMap;
use indexer_common::domain::{BlockNumber, ByteArray};
use log::Level;
use metrics_exporter_prometheus::PrometheusBuilder;
use serde_json::{Value, json};
use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    task,
    time::{sleep, timeout},
};

const POLICY: ReconnectPolicy = ReconnectPolicy {
    max_delay: Duration::from_millis(10),
    max_attempts: 3,
};

#[tokio::test(start_paused = true)]
async fn packing() {
    let node = Arc::new(FakeNode::new(echo));
    let rpc = node_rpc(node.clone(), 4, 2);

    let results = rpc.batch(heights(10)).await.expect("batch succeeds");

    assert_eq!(node.batch_sizes(), vec![4, 4, 2]);
    let heights = results
        .into_iter()
        .map(|result| result.expect("call succeeds")["params"][0].clone())
        .collect::<Vec<_>>();
    assert_eq!(heights, (0..10).map(Value::from).collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn batches_in_flight_are_bounded() {
    let node = Arc::new(FakeNode::new(echo).with_delay(Duration::from_millis(20)));
    let rpc = node_rpc(node.clone(), 2, 3);

    rpc.batch(heights(20)).await.expect("batch succeeds");

    assert_eq!(node.batch_sizes().len(), 10);
    assert_eq!(node.max_in_flight(), 3);
}

#[tokio::test(start_paused = true)]
async fn rejected_batch() {
    let node = Arc::new(FakeNode::new(echo).with_max_batch_size(3));
    let rpc = node_rpc(node, 4, 1);

    let error = rpc.batch(heights(4)).await.expect_err("batch is rejected");

    assert!(matches!(error, Error::BatchRejected { batch_size: 4, .. }));
    assert!(error.to_string().contains("rpc_batch_size"));
}

#[tokio::test(start_paused = true)]
async fn refused_batch_is_sent_in_parts() {
    // Each result takes 100 bytes, so the node answers at most three calls together.
    let node = Arc::new(FakeNode::new(padded_height).with_max_reply_bytes(350));
    let rpc = node_rpc(node.clone(), 8, 1);

    let results = rpc
        .batch_in_parts(heights(8))
        .await
        .expect("the parts are answered");

    let expected = (0..8)
        .map(|height| padded_height(&hash_by_height(height)))
        .collect::<Vec<_>>();
    assert_eq!(results, expected);
    assert_eq!(node.batch_sizes(), [8, 4, 2, 2, 2, 2]);

    // Later calls keep to the size that was answered.
    rpc.batch_in_parts(heights(5))
        .await
        .expect("the parts are answered");
    assert_eq!(node.batch_sizes()[6..], [2, 2, 1]);
    assert_eq!(node.refusals(), 2);
}

#[tokio::test(start_paused = true)]
async fn rejected_single_call_fails() {
    let node = Arc::new(FakeNode::new(echo).with_max_batch_size(0));
    let rpc = node_rpc(node, 4, 1);

    let error = timeout(Duration::from_secs(60), rpc.batch_in_parts(heights(4)))
        .await
        .expect("a single call is not retried without end")
        .expect_err("no call is answered");

    assert!(
        matches!(error, Error::BatchRejected { batch_size: 1, .. }),
        "{error:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn batch_rejected_on_an_open_connection_is_sent_in_parts() {
    let node = Arc::new(FakeNode::new(echo).with_max_batch_size(3));
    let rpc = node_rpc(node.clone(), 8, 1);

    rpc.batch_in_parts(heights(8))
        .await
        .expect("the parts are answered");

    assert_eq!(node.batch_sizes(), [2, 2, 2, 2]);
}

#[tokio::test]
async fn lost_websocket_is_replaced() {
    // The first connection is dropped at a batch, the second at a subscription.
    let node = WsNode::start(up(), |connection, message| {
        let dropped = match connection {
            1 => message.is_array(),
            2 => message.is_object(),
            _ => false,
        };
        (!dropped).then(|| answers(message))
    })
    .await;
    let rpc = ws_rpc(&node).await;

    let results = rpc
        .batch(heights(3))
        .await
        .expect("batch succeeds on the second connection");
    let expected = (0..3)
        .map(|height| echo(&hash_by_height(height)))
        .collect::<Vec<_>>();
    assert_eq!(results, expected);

    let event = rpc
        .subscribe(
            method::ARCHIVE_STORAGE,
            vec![],
            method::ARCHIVE_STOP_STORAGE,
        )
        .await
        .expect("subscription succeeds on the third connection")
        .notifications
        .next()
        .await
        .expect("a notification")
        .expect("the notification is received");
    assert_eq!(event, json!({ "event": "storageDone" }));
    assert_eq!(node.connections(), 3);
}

#[tokio::test]
async fn batch_refused_on_a_websocket_is_sent_in_parts() {
    let node = WsNode::start(up(), refusing_three_calls).await;
    let rpc = ws_rpc(&node).await;

    let results = rpc
        .batch_in_parts(heights(8))
        .await
        .expect("the parts are answered");
    let expected = (0..8)
        .map(|height| echo(&hash_by_height(height)))
        .collect::<Vec<_>>();
    assert_eq!(results, expected);
    // Eight and four calls were refused once each, ending a connection.
    assert_eq!(node.connections(), 3);

    let error = rpc
        .batch(heights(3))
        .await
        .expect_err("calls to answer together are not sent in parts");
    assert!(
        matches!(error, Error::BatchRejected { batch_size: 3, .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn refusal_is_not_reported_for_later_requests() {
    // It would count against requests the node never saw, and halve the part size for each.
    let node = WsNode::start(up(), refusing_three_calls).await;
    let transport = WsTransport::new(&node.url, HeaderMap::new())
        .await
        .expect("the node is up");
    let calls = (0..3).map(hash_by_height).collect::<Vec<_>>();

    let refused = transport.batch(&calls).await;
    assert!(
        matches!(refused, Err(TransportError::Refused(_))),
        "{refused:?}"
    );

    let lost = transport.batch(&calls[..1]).await;
    assert!(
        matches!(lost, Err(TransportError::Disconnected(_))),
        "{lost:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn short_reply() {
    // A transport answering every batch with one result too few.
    struct ShortReplies;
    impl Transport for ShortReplies {
        async fn batch(&self, calls: &[Call]) -> Result<Vec<CallResult>, TransportError> {
            Ok(calls[1..].iter().map(echo).collect())
        }
        async fn subscribe(
            &self,
            _method: &'static str,
            _params: Vec<Value>,
            _unsubscribe: &'static str,
        ) -> Result<Subscription, TransportError> {
            unreachable!("no subscriptions")
        }
        async fn reconnect(&self) -> Result<(), TransportError> {
            Ok(())
        }
    }
    let rpc = NodeRpc::new(
        ShortReplies,
        NonZeroUsize::new(4).unwrap(),
        NonZeroUsize::MIN,
        POLICY,
    );

    let error = rpc.batch(heights(3)).await.expect_err("the reply is short");

    assert!(
        matches!(
            error,
            Error::ResultCount {
                calls: 3,
                results: 2
            }
        ),
        "{error:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn payload_accounting() {
    let node = Arc::new(FakeNode::new(|call| match call.method {
        method::ARCHIVE_HASH_BY_HEIGHT => Ok(json!(["0x0101"])),
        method::ARCHIVE_HEADER => Ok(json!("0x020202")),
        _ => Ok(Value::Null),
    }));
    let rpc = node_rpc(node, 2, 1);

    let batch =
        heights(3)
            .header(ByteArray([1; 32]))
            .call(ByteArray([1; 32]), "Test_function", &[]);
    rpc.batch(batch).await.expect("batch succeeds");

    let counts = rpc.counters().counts();
    assert_eq!(
        counts[method::ARCHIVE_HASH_BY_HEIGHT],
        Count {
            requests: 3,
            request_bytes: 3,
            response_bytes: 3 * json_size(&json!(["0x0101"])) as u64,
        }
    );
    assert_eq!(
        counts[method::ARCHIVE_HEADER],
        Count {
            requests: 1,
            request_bytes: json_size(&json!(format!("0x{}", "01".repeat(32)))) as u64,
            response_bytes: json_size(&json!("0x020202")) as u64,
        }
    );
    assert_eq!(counts["archive_v1_call Test_function"].requests, 1);
    assert!(!counts.contains_key(method::ARCHIVE_CALL));
    let batches = rpc.counters().batches();
    assert_eq!(batches.batches, 3);
    assert_eq!(
        batches.largest_response_bytes,
        2 * json_size(&json!(["0x0101"])) as u64
    );
}

#[tokio::test(start_paused = true)]
async fn subscription_accounting() {
    let notifications = vec![json!({ "event": "initialized" }), json!("0x0102")];
    let node = Arc::new(FakeNode::new(echo).with_subscriptions(vec![notifications.clone()]));
    let rpc = node_rpc(node, 4, 1);

    let received = rpc
        .subscribe(
            method::CHAIN_HEAD_FOLLOW,
            vec![json!(false)],
            method::CHAIN_HEAD_UNFOLLOW,
        )
        .await
        .expect("subscription succeeds")
        .notifications
        .take(notifications.len())
        .try_collect::<Vec<_>>()
        .await
        .expect("notifications are received");

    assert_eq!(received, notifications);
    assert_eq!(
        rpc.counters().counts()[method::CHAIN_HEAD_FOLLOW],
        Count {
            requests: 1,
            request_bytes: json_size(&json!(false)) as u64,
            response_bytes: notifications.iter().map(json_size).sum::<usize>() as u64,
        }
    );
}

#[tokio::test(start_paused = true)]
async fn subscriptions_are_bounded() {
    let node = Arc::new(FakeNode::new(echo).with_subscribe(|_, _| Some(vec![])));
    let rpc = node_rpc(node, 4, 1);
    let subscribe = || {
        rpc.subscribe(
            method::ARCHIVE_STORAGE,
            vec![],
            method::ARCHIVE_STOP_STORAGE,
        )
    };

    let mut open = stream::iter(0..MAX_SUBSCRIPTIONS)
        .then(|_| subscribe())
        .try_collect::<Vec<_>>()
        .await
        .expect("subscriptions succeed");
    assert!(
        timeout(Duration::from_millis(50), subscribe())
            .await
            .is_err()
    );

    open.pop();
    timeout(Duration::from_millis(50), subscribe())
        .await
        .expect("subscription is not blocked")
        .expect("subscription succeeds");
}

#[test]
fn json_sizes() {
    let value = json!({ "a": [1, "bc", null, true], "d": { "e": false } });
    assert_eq!(json_size(&value), value.to_string().len());
}

#[tokio::test(start_paused = true)]
async fn reconnect() {
    let node = Arc::new(FakeNode::new(echo).with_disconnects(1));
    let rpc = node_rpc(node.clone(), 4, 1);

    rpc.batch(heights(2))
        .await
        .expect("batch succeeds after reconnecting");

    assert_eq!(node.reconnects(), 1);
}

#[tokio::test(start_paused = true)]
async fn reconnect_until_reachable() {
    // The node stays unreachable well past the policy's three attempts.
    let node = Arc::new(
        FakeNode::new(echo)
            .with_disconnects(1)
            .with_failing_reconnects(10),
    );
    let rpc = node_rpc(node.clone(), 4, 1);

    rpc.batch(heights(2))
        .await
        .expect("batch succeeds once the node is reachable");

    assert_eq!(node.reconnects(), 11);
}

#[tokio::test(start_paused = true)]
async fn outage_gauges() {
    let recorder = PrometheusBuilder::new().build_recorder();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let gauges = || {
        (
            value_of(&recorder, metric::CONNECTED),
            value_of(&recorder, metric::UNREACHABLE_SECONDS),
        )
    };

    // The first connection took a while: from then on the node is connected.
    let attempts = AtomicUsize::new(0);
    POLICY
        .retry(|| async {
            match attempts.fetch_add(1, Ordering::SeqCst) {
                0..5 => Err(TransportError::Disconnected("node is down".into())),
                _ => Ok(()),
            }
        })
        .await;
    assert!(gauges().1.is_some());
    let node = Arc::new(
        FakeNode::new(echo)
            .with_disconnects(1)
            .with_failing_reconnects(100),
    );
    let rpc = node_rpc(node, 4, 1);
    assert_eq!(gauges(), (Some(1.0), Some(0.0)));

    // An outage later on, and its end.
    let batch = task::spawn(async move { rpc.batch(heights(2)).await });
    sleep(Duration::from_millis(100)).await;
    assert_eq!(gauges().0, Some(0.0));
    batch
        .await
        .expect("the task ends")
        .expect("batch succeeds after the outage");
    assert_eq!(gauges(), (Some(1.0), Some(0.0)));
}

#[tokio::test(start_paused = true)]
async fn logs_name_the_cause() {
    capture_logs();
    let node = FakeNode::new(echo)
        .with_disconnects(1)
        .with_failing_reconnects(3);
    let rpc = node_rpc(Arc::new(node), 4, 1);
    rpc.batch(heights(2))
        .await
        .expect("batch succeeds after reconnecting");
    for calls in [1, 2] {
        let node = FakeNode::new(echo).with_timeouts(3);
        let rpc = node_rpc(Arc::new(node), 4, 1);
        rpc.batch(heights(calls))
            .await
            .expect("batch succeeds after three timeouts");
    }

    let warnings = logged(Level::Warn);
    assert!(
        warnings[0].contains("node connection lost: fake disconnect"),
        "{warnings:?}"
    );
    let errors = logged(Level::Error);
    assert_eq!(errors.len(), 3, "{errors:?}");
    assert!(
        errors[0].contains("node connection lost: fake reconnect failure"),
        "{errors:?}"
    );
    assert!(
        errors[1..]
            .iter()
            .all(|error| error.contains("no answer from the node in time: fake timeout")),
        "{errors:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn single_reconnect() {
    // Eight batches in flight at once lose the connection: one reconnect replaces it for all.
    let node = Arc::new(FakeNode::new(echo).with_connection_lost());
    let rpc = node_rpc(node.clone(), 4, 8);

    rpc.batch(heights(32))
        .await
        .expect("every batch succeeds after one reconnect");

    assert_eq!(node.reconnects(), 1);
}

#[tokio::test(start_paused = true)]
async fn subscription_reconnects() {
    // A subscription and a batch lose the connection together: one reconnect serves both.
    let node = Arc::new(FakeNode::new(echo).with_connection_lost());
    let rpc = node_rpc(node.clone(), 4, 1);

    let (subscription, batch) = tokio::join!(
        rpc.subscribe(
            method::CHAIN_HEAD_FOLLOW,
            vec![json!(false)],
            method::CHAIN_HEAD_UNFOLLOW,
        ),
        rpc.batch(heights(2)),
    );

    subscription.expect("subscription succeeds after reconnecting");
    batch.expect("batch succeeds after reconnecting");
    assert_eq!(node.reconnects(), 1);
}

#[tokio::test(start_paused = true)]
async fn timeout_retried() {
    let node = Arc::new(FakeNode::new(echo).with_timeouts(2));
    let rpc = node_rpc(node.clone(), 4, 1);

    rpc.batch(heights(2))
        .await
        .expect("batch succeeds after two timeouts");

    // A timeout may be a half-open connection: each replaces it.
    assert_eq!(node.reconnects(), 2);
}

#[tokio::test(start_paused = true)]
async fn smaller_answers_keep_a_larger_requests_timeouts() {
    // Batches of three calls always time out, while single calls are answered.
    let node = Arc::new(FakeNode::new(echo).with_timeout_for(|calls| calls.len() == 3));
    let rpc = node_rpc(node, 4, 2);
    let batch = task::spawn({
        let rpc = rpc.clone();
        async move { rpc.batch(heights(3)).await }
    });

    for _ in 0..5 {
        sleep(Duration::from_secs(1)).await;
        rpc.batch(heights(1))
            .await
            .expect("a single call is answered");
    }

    let timeouts = rpc.timeouts.lock().get(&3).copied().unwrap_or_default();
    assert!(
        timeouts > POLICY.max_attempts,
        "{timeouts} timeouts in a row"
    );
    batch.abort();
}

#[test]
fn backoff() {
    // From 10 ms, doubling, up to the maximum delay, however many attempts.
    let policy = ReconnectPolicy {
        max_delay: Duration::from_secs(1),
        max_attempts: 3,
    };

    assert_eq!(policy.delay(0), Duration::from_millis(10));
    assert_eq!(policy.delay(3), Duration::from_millis(80));
    assert_eq!(policy.delay(7), Duration::from_secs(1));
    assert_eq!(policy.delay(usize::MAX), Duration::from_secs(1));
}

#[test]
fn escalation() {
    // Every max_attempts failures in a row, or every failure without a maximum.
    let policy = |max_attempts| ReconnectPolicy {
        max_delay: Duration::from_secs(1),
        max_attempts,
    };

    let escalated = (1..=7)
        .filter(|&n| policy(3).escalates(n))
        .collect::<Vec<_>>();
    assert_eq!(escalated, [3, 6]);
    assert!((1..=3).all(|n| policy(0).escalates(n)));
}

#[tokio::test(start_paused = true)]
async fn retry() {
    // Up after ten failed tries, past the policy's three.
    let attempts = AtomicUsize::new(0);
    let value = POLICY
        .retry(|| async {
            match attempts.fetch_add(1, Ordering::SeqCst) {
                0..10 => Err(TransportError::Disconnected("node is down".into())),
                _ => Ok(7),
            }
        })
        .await;

    assert_eq!(value, 7);
    assert_eq!(attempts.load(Ordering::SeqCst), 11);
}

#[tokio::test(start_paused = true)]
async fn check_methods() {
    let node = Arc::new(FakeNode::new(|call| match call.method {
        method::RPC_METHODS => Ok(json!({
            "methods": REQUIRED_METHODS
                .iter()
                .filter(|method| !method.starts_with("archive_v1_"))
                .collect::<Vec<_>>()
        })),
        _ => Ok(Value::Null),
    }));
    let rpc = node_rpc(node, 4, 1);

    let error = rpc
        .check_methods()
        .await
        .expect_err("archive methods are missing");

    let Error::MissingMethods { missing } = &error else {
        panic!("unexpected error {error:?}");
    };
    assert_eq!(missing.len(), 7);
    assert!(
        missing
            .iter()
            .all(|method| method.starts_with("archive_v1_"))
    );
    assert!(error.to_string().contains("--state-pruning archive"));
}

/// Echo the call, so results can be matched to calls.
fn echo(call: &Call) -> CallResult {
    Ok(json!({ "method": call.method, "params": call.params }))
}

/// The messages of a node echoing calls: the answers to a batch, not in order, or a subscription's
/// ID and only notification.
fn answers(message: &Value) -> Vec<Value> {
    let result =
        |id: &Value, result: Value| json!({ "jsonrpc": "2.0", "id": id, "result": result });

    match message.as_array() {
        Some(calls) => {
            let answers = calls.iter().rev().map(|call| {
                let echoed = json!({ "method": call["method"], "params": call["params"] });
                result(&call["id"], echoed)
            });
            vec![answers.collect()]
        }
        None => vec![
            result(&message["id"], json!("storage-1")),
            json!({
                "jsonrpc": "2.0",
                "method": "archive_v1_storageEvent",
                "params": { "subscription": "storage-1", "result": { "event": "storageDone" } },
            }),
        ],
    }
}

/// The answers of a node whose limit a reply to three calls exceeds: one error, with a null ID.
fn refusing_three_calls(_connection: usize, message: &Value) -> Option<Vec<Value>> {
    if message.as_array().is_some_and(|calls| calls.len() > 2) {
        Some(vec![json!({
            "jsonrpc": "2.0",
            "id": null,
            "error": { "code": -32011, "message": "The batch response was too large" },
        })])
    } else {
        Some(answers(message))
    }
}

/// The height asked for, in 100 bytes of JSON.
fn padded_height(call: &Call) -> CallResult {
    Ok(format!("{:098}", call.params[0].as_u64().expect("height")).into())
}

fn hash_by_height(height: BlockNumber) -> Call {
    let Batch(mut calls) = Batch::default().hash_by_height(height);
    calls.pop().expect("one call")
}

fn up() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(true))
}

async fn ws_rpc(node: &WsNode) -> NodeRpc<WsTransport> {
    let transport = WsTransport::new(&node.url, HeaderMap::new())
        .await
        .expect("the node is up");
    NodeRpc::new(
        transport,
        NonZeroUsize::new(8).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        POLICY,
    )
}

fn heights(n: BlockNumber) -> Batch {
    (0..n).fold(Batch::default(), Batch::hash_by_height)
}

fn node_rpc(node: Arc<FakeNode>, batch_size: usize, in_flight: usize) -> NodeRpc<Arc<FakeNode>> {
    NodeRpc::new(
        node,
        NonZeroUsize::new(batch_size).unwrap(),
        NonZeroUsize::new(in_flight).unwrap(),
        POLICY,
    )
}
