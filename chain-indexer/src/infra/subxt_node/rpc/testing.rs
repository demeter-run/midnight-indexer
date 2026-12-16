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

//! An in-memory [Transport] answering calls with a given function, with switches for the failure
//! modes of a real node: lost connections, refused batches and slow responses; and [WsNode], a node
//! on a real WebSocket.

use crate::infra::subxt_node::rpc::{
    Call, CallResult, Subscription, Transport, TransportError, json_size,
};
use futures::{SinkExt, StreamExt, stream};
use parking_lot::Mutex;
use serde_json::Value;
use std::{
    future::pending,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    select,
    sync::watch,
    task::JoinSet,
    time::sleep,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

type Respond = dyn Fn(&Call) -> CallResult + Send + Sync;
type DelayFor = dyn Fn(&[Call]) -> Duration + Send + Sync;
type SubscriptionDelayFor = dyn Fn(&[Value]) -> Duration + Send + Sync;
type TimeoutFor = dyn Fn(&[Call]) -> bool + Send + Sync;
type RespondSubscribe = dyn Fn(&'static str, &[Value]) -> Option<Vec<Value>> + Send + Sync;

/// An in-memory node, configured before being shared and then shared as `Arc<FakeNode>`.
pub struct FakeNode {
    respond: Box<Respond>,
    respond_subscribe: Option<Box<RespondSubscribe>>,
    delay: Duration,
    delay_for: Option<Box<DelayFor>>,
    subscription_delay_for: Option<Box<SubscriptionDelayFor>>,
    live_subscriptions: Arc<AtomicUsize>,
    max_batch_size: Option<usize>,
    max_reply_bytes: Option<usize>,
    refusals: watch::Sender<usize>,
    disconnects: AtomicUsize,
    connection_lost: AtomicBool,
    timeouts: AtomicUsize,
    timeout_for: Option<Box<TimeoutFor>>,
    failing_reconnects: AtomicUsize,
    reconnects: AtomicUsize,
    batch_sizes: Mutex<Vec<usize>>,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    subscriptions: Mutex<Vec<Vec<Value>>>,
    notification_interval: Duration,
    ending_subscriptions: bool,
    subscribes: AtomicUsize,
    subscribed: Mutex<Vec<&'static str>>,
}

impl FakeNode {
    /// A node answering every call with `respond`.
    pub fn new(respond: impl Fn(&Call) -> CallResult + Send + Sync + 'static) -> Self {
        Self {
            respond: Box::new(respond),
            respond_subscribe: None,
            delay: Duration::ZERO,
            delay_for: None,
            subscription_delay_for: None,
            live_subscriptions: Arc::default(),
            max_batch_size: None,
            max_reply_bytes: None,
            refusals: watch::Sender::default(),
            disconnects: AtomicUsize::new(0),
            connection_lost: AtomicBool::new(false),
            timeouts: AtomicUsize::new(0),
            timeout_for: None,
            failing_reconnects: AtomicUsize::new(0),
            reconnects: AtomicUsize::new(0),
            batch_sizes: Mutex::default(),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            subscriptions: Mutex::default(),
            notification_interval: Duration::ZERO,
            ending_subscriptions: false,
            subscribes: AtomicUsize::new(0),
            subscribed: Mutex::default(),
        }
    }

    /// Answer each batch after the given delay.
    pub fn with_delay(self, delay: Duration) -> Self {
        Self { delay, ..self }
    }

    /// Answer each batch after a delay that depends on its calls.
    pub fn with_delay_for(
        self,
        delay_for: impl Fn(&[Call]) -> Duration + Send + Sync + 'static,
    ) -> Self {
        Self {
            delay_for: Some(Box::new(delay_for)),
            ..self
        }
    }

    /// Send a subscription's first notification after a delay that depends on its parameters.
    pub fn with_subscription_delay_for(
        self,
        delay_for: impl Fn(&[Value]) -> Duration + Send + Sync + 'static,
    ) -> Self {
        Self {
            subscription_delay_for: Some(Box::new(delay_for)),
            ..self
        }
    }

    /// The number of subscriptions not yet dropped.
    pub fn live_subscriptions(&self) -> usize {
        self.live_subscriptions.load(Ordering::SeqCst)
    }

    /// Refuse batches with more calls than the given size.
    pub fn with_max_batch_size(self, max_batch_size: usize) -> Self {
        Self {
            max_batch_size: Some(max_batch_size),
            ..self
        }
    }

    /// Refuse batches of several calls whose results exceed the given size, as a node does: the
    /// connection is lost, with every batch in flight and every subscription on it.
    pub fn with_max_reply_bytes(self, max_reply_bytes: usize) -> Self {
        Self {
            max_reply_bytes: Some(max_reply_bytes),
            ..self
        }
    }

    /// The number of batches refused for the size of their reply.
    pub fn refusals(&self) -> usize {
        *self.refusals.borrow()
    }

    /// Lose the connection on the next `n` batches.
    pub fn with_disconnects(self, n: usize) -> Self {
        Self {
            disconnects: AtomicUsize::new(n),
            ..self
        }
    }

    /// Lose the connection: every call fails until a reconnect.
    pub fn with_connection_lost(self) -> Self {
        Self {
            connection_lost: AtomicBool::new(true),
            ..self
        }
    }

    /// Time out on the next `n` batches.
    pub fn with_timeouts(self, n: usize) -> Self {
        Self {
            timeouts: AtomicUsize::new(n),
            ..self
        }
    }

    /// Time out on every batch for which `timeout_for` holds.
    pub fn with_timeout_for(
        self,
        timeout_for: impl Fn(&[Call]) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            timeout_for: Some(Box::new(timeout_for)),
            ..self
        }
    }

    /// Fail the next `n` reconnects.
    pub fn with_failing_reconnects(self, n: usize) -> Self {
        Self {
            failing_reconnects: AtomicUsize::new(n),
            ..self
        }
    }

    /// Answer the next subscriptions with the given notifications, one list per subscription; after
    /// its notifications a subscription stays open and silent.
    pub fn with_subscriptions(self, subscriptions: Vec<Vec<Value>>) -> Self {
        Self {
            subscriptions: Mutex::new(subscriptions),
            ..self
        }
    }

    /// Answer subscriptions with the notifications `respond` returns for their method and
    /// parameters; scripted subscriptions answer where it returns `None`.
    pub fn with_subscribe(
        self,
        respond: impl Fn(&'static str, &[Value]) -> Option<Vec<Value>> + Send + Sync + 'static,
    ) -> Self {
        Self {
            respond_subscribe: Some(Box::new(respond)),
            ..self
        }
    }

    /// End each subscription after its notifications, rather than leaving it open and silent.
    pub fn with_ending_subscriptions(self) -> Self {
        Self {
            ending_subscriptions: true,
            ..self
        }
    }

    /// Send subscription notifications at the given interval.
    pub fn with_notification_interval(self, interval: Duration) -> Self {
        Self {
            notification_interval: interval,
            ..self
        }
    }

    /// The method of every subscription made, in order.
    pub fn subscribed(&self) -> Vec<&'static str> {
        self.subscribed.lock().clone()
    }

    /// The number of subscriptions made.
    pub fn subscribes(&self) -> usize {
        self.subscribes.load(Ordering::SeqCst)
    }

    /// The size of every batch received, in order.
    pub fn batch_sizes(&self) -> Vec<usize> {
        self.batch_sizes.lock().clone()
    }

    /// The most batches answered at the same time.
    pub fn max_in_flight(&self) -> usize {
        self.max_in_flight.load(Ordering::SeqCst)
    }

    /// The number of reconnects.
    pub fn reconnects(&self) -> usize {
        self.reconnects.load(Ordering::SeqCst)
    }
}

impl Transport for Arc<FakeNode> {
    async fn batch(&self, calls: &[Call]) -> Result<Vec<CallResult>, TransportError> {
        let disconnect = self
            .disconnects
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok();
        if disconnect || self.connection_lost.load(Ordering::SeqCst) {
            return Err(TransportError::Disconnected("fake disconnect".into()));
        }

        let timeout = self
            .timeouts
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok();
        if timeout
            || self
                .timeout_for
                .as_ref()
                .is_some_and(|timeout_for| timeout_for(calls))
        {
            return Err(TransportError::Timeout("fake timeout".into()));
        }

        if self
            .max_batch_size
            .is_some_and(|max_batch_size| calls.len() > max_batch_size)
        {
            return Err(TransportError::Other("batch too large".into()));
        }

        self.batch_sizes.lock().push(calls.len());
        let in_flight = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(in_flight, Ordering::SeqCst);
        let delay = self
            .delay_for
            .as_ref()
            .map(|delay_for| delay_for(calls))
            .unwrap_or(self.delay);
        let mut refusals = self.refusals.subscribe();
        let refused = select! {
            biased;
            _ = refusals.changed() => true,
            _ = sleep(delay) => false,
        };
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        if refused {
            return Err(TransportError::Refused("another batch was refused".into()));
        }

        let results = calls
            .iter()
            .map(|call| (self.respond)(call))
            .collect::<Vec<_>>();
        let bytes = results.iter().flatten().map(json_size).sum::<usize>();
        if calls.len() > 1 && self.max_reply_bytes.is_some_and(|max| bytes > max) {
            self.connection_lost.store(true, Ordering::SeqCst);
            self.refusals.send_modify(|refusals| *refusals += 1);
            return Err(TransportError::Refused("reply too large".into()));
        }

        Ok(results)
    }

    async fn subscribe(
        &self,
        method: &'static str,
        params: Vec<Value>,
        _unsubscribe: &'static str,
    ) -> Result<Subscription, TransportError> {
        if self.connection_lost.load(Ordering::SeqCst) {
            return Err(TransportError::Disconnected("fake disconnect".into()));
        }

        let n = self.subscribes.fetch_add(1, Ordering::SeqCst);
        self.subscribed.lock().push(method);
        let responded = self
            .respond_subscribe
            .as_ref()
            .and_then(|respond| respond(method, &params));
        let notifications = if let Some(notifications) = responded {
            notifications
        } else {
            let mut subscriptions = self.subscriptions.lock();
            if subscriptions.is_empty() {
                vec![]
            } else {
                subscriptions.remove(0)
            }
        };
        let interval = self.notification_interval;
        let delay = self
            .subscription_delay_for
            .as_ref()
            .map(|delay_for| delay_for(&params))
            .unwrap_or_default();
        let mut refusals = self.refusals.subscribe();
        let connection_lost = async move {
            if refusals.changed().await.is_err() {
                pending::<()>().await
            }
        };
        let live = LiveSubscription::new(self.live_subscriptions.clone());
        let notifications = stream::once(sleep(delay))
            .flat_map(move |_| stream::iter(notifications.clone()))
            .then(move |notification| async move {
                sleep(interval).await;
                Ok(notification)
            })
            .chain(if self.ending_subscriptions {
                stream::empty().boxed()
            } else {
                stream::pending().boxed()
            })
            .map(move |notification| {
                let _live = &live;
                notification
            })
            .take_until(connection_lost)
            .boxed();

        Ok(Subscription {
            id: format!("subscription-{n}").into(),
            notifications,
        })
    }

    async fn reconnect(&self) -> Result<(), TransportError> {
        self.reconnects.fetch_add(1, Ordering::SeqCst);
        let failing = self
            .failing_reconnects
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok();
        if failing {
            Err(TransportError::Disconnected(
                "fake reconnect failure".into(),
            ))
        } else {
            self.connection_lost.store(false, Ordering::SeqCst);
            Ok(())
        }
    }
}

/// Counts a subscription as live until dropped.
struct LiveSubscription(Arc<AtomicUsize>);

impl LiveSubscription {
    fn new(live: Arc<AtomicUsize>) -> Self {
        live.fetch_add(1, Ordering::SeqCst);
        Self(live)
    }
}

impl Drop for LiveSubscription {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

type Answer = dyn Fn(usize, &Value) -> Option<Vec<Value>> + Send + Sync;

/// A JSON-RPC node on a WebSocket, until dropped.
pub struct WsNode {
    pub url: String,
    connections: Arc<AtomicUsize>,
    _server: JoinSet<()>,
}

impl WsNode {
    /// A node sending the messages `answer` returns for the number of the connection, from 1, and a
    /// message received on it; `None` drops the connection. It drops connections unopened while
    /// `up` is false.
    pub async fn start(
        up: Arc<AtomicBool>,
        answer: impl Fn(usize, &Value) -> Option<Vec<Value>> + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a port is free");
        let address = listener.local_addr().expect("the listener has an address");
        let connections = Arc::new(AtomicUsize::new(0));
        let mut server = JoinSet::new();
        server.spawn({
            let connections = connections.clone();
            let answer: Arc<Answer> = Arc::new(answer);
            async move {
                let mut open = JoinSet::new();
                loop {
                    let (stream, _) = listener.accept().await.expect("a connection is accepted");
                    if up.load(Ordering::SeqCst) {
                        let connection = connections.fetch_add(1, Ordering::SeqCst) + 1;
                        open.spawn(serve(stream, connection, answer.clone()));
                    }
                }
            }
        });

        Self {
            url: format!("ws://{address}"),
            connections,
            _server: server,
        }
    }

    /// The number of connections opened.
    pub fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }
}

async fn serve(stream: TcpStream, connection: usize, answer: Arc<Answer>) {
    let mut socket = accept_async(stream).await.expect("a WebSocket handshake");
    while let Some(Ok(message)) = socket.next().await {
        let Message::Text(message) = message else {
            continue;
        };
        let message = serde_json::from_str(&message).expect("a request is JSON");
        let Some(answers) = answer(connection, &message) else {
            return;
        };
        for answer in answers {
            // Fails if the client has gone.
            let _ = socket.send(Message::text(answer.to_string())).await;
        }
    }
}
