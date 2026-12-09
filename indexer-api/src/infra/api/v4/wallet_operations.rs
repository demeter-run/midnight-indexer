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

//! Switching off the wallet operations: `connect`, `disconnect` and `shieldedTransactions`.
//!
//! With `wallet_operations: false` an operation selecting one of them at its root, fragments
//! expanded and aliases ignored, is refused before validation and before any resolver runs, with
//! one error coded [`OPERATION_DISABLED`]. Over GraphQL WebSockets that error is sent as an
//! `error` message for the operation's id and the connection stays open.

use async_graphql::{
    Context, ErrorExtensionValues, ErrorExtensions, Request, SchemaBuilder, ServerError,
    ServerResult,
    extensions::{Extension, ExtensionContext, ExtensionFactory, NextPrepareRequest},
    parser::types::{
        DocumentOperations, ExecutableDocument, OperationDefinition, OperationType, Selection,
    },
};
use axum::extract::ws::Message;
use futures::{Sink, Stream};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    pin::Pin,
    sync::Arc,
    task::{Context as TaskContext, Poll},
};

/// The message of the error a disabled wallet operation gets.
pub const MESSAGE: &str = "operation not available on this endpoint";

/// The `extensions.code` of the error a disabled wallet operation gets.
pub const OPERATION_DISABLED: &str = "OPERATION_DISABLED";

/// Schema data marking the wallet operations as disabled; absent means enabled.
pub struct WalletOperationsDisabled;

/// Make the schema refuse the wallet operations, in the extension and in their resolvers.
pub fn disable<Q, M, S>(builder: SchemaBuilder<Q, M, S>) -> SchemaBuilder<Q, M, S> {
    builder
        .extension(WalletOperationsGuard)
        .data(WalletOperationsDisabled)
}

/// For the resolvers of the wallet operations: fails if they are disabled.
pub fn ensure_enabled(cx: &Context<'_>) -> async_graphql::Result<()> {
    match cx.data_opt::<WalletOperationsDisabled>() {
        Some(_) => Err(async_graphql::Error::new(MESSAGE)
            .extend_with(|_, extensions| extensions.set("code", OPERATION_DISABLED))),
        None => Ok(()),
    }
}

fn operation_disabled() -> ServerError {
    let mut extensions = ErrorExtensionValues::default();
    extensions.set("code", OPERATION_DISABLED);

    let mut error = ServerError::new(MESSAGE, None);
    error.extensions = Some(extensions);
    error
}

/// Refuses requests whose operation selects a wallet operation at its root.
struct WalletOperationsGuard;

impl ExtensionFactory for WalletOperationsGuard {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(WalletOperationsGuard)
    }
}

#[async_graphql::async_trait::async_trait]
impl Extension for WalletOperationsGuard {
    async fn prepare_request(
        &self,
        ctx: &ExtensionContext<'_>,
        mut request: Request,
        next: NextPrepareRequest<'_>,
    ) -> ServerResult<Request> {
        // The parsed document is kept in the request, so the query is parsed once. A document
        // that does not parse is left for the regular parse step to reject.
        let operation_name = request.operation_name.clone();
        let refused = request
            .parsed_query()
            .is_ok_and(|document| selects_wallet_operation(document, operation_name.as_deref()));

        if refused {
            Err(operation_disabled())
        } else {
            next.run(ctx, request).await
        }
    }
}

/// Whether the operation to execute selects a wallet operation at its root. Without an operation
/// name every operation of the document is checked.
fn selects_wallet_operation(document: &ExecutableDocument, operation_name: Option<&str>) -> bool {
    match (&document.operations, operation_name) {
        (DocumentOperations::Single(operation), _) => {
            names_wallet_operation(document, &operation.node)
        }

        (DocumentOperations::Multiple(operations), Some(name)) => operations
            .get(name)
            .is_some_and(|operation| names_wallet_operation(document, &operation.node)),

        (DocumentOperations::Multiple(operations), None) => operations
            .values()
            .any(|operation| names_wallet_operation(document, &operation.node)),
    }
}

fn names_wallet_operation(document: &ExecutableDocument, operation: &OperationDefinition) -> bool {
    let names: &[&str] = match operation.ty {
        OperationType::Query => return false,
        OperationType::Mutation => &["connect", "disconnect"],
        OperationType::Subscription => &["shieldedTransactions"],
    };

    // Walk the root selection with fragments expanded, each named fragment once, iteratively so
    // a deeply nested document cannot exhaust the stack before validation rejects it.
    let mut expanded = HashSet::new();
    let mut pending = vec![&operation.selection_set.node];
    while let Some(selection_set) = pending.pop() {
        for selection in &selection_set.items {
            match &selection.node {
                Selection::Field(field) => {
                    if names.contains(&field.node.name.node.as_str()) {
                        return true;
                    }
                }

                Selection::InlineFragment(fragment) => {
                    pending.push(&fragment.node.selection_set.node)
                }

                Selection::FragmentSpread(spread) => {
                    let name = &spread.node.fragment_name.node;
                    if expanded.insert(name)
                        && let Some(fragment) = document.fragments.get(name)
                    {
                        pending.push(&fragment.node.selection_set.node);
                    }
                }
            }
        }
    }

    false
}

/// Wraps a GraphQL WebSocket such that the response to a refused operation, which async-graphql
/// sends as `next` (or `data`) followed by `complete`, is sent as one `error` message for the
/// operation's id, as both GraphQL WebSocket protocols specify for an operation that fails before
/// it executes.
pub struct RefusalFrames<S> {
    inner: S,
    refused: HashSet<String>,
}

impl<S> RefusalFrames<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            refused: HashSet::new(),
        }
    }

    fn rewrite(&mut self, text: &str) -> Outgoing {
        if self.refused.is_empty() && !text.contains(OPERATION_DISABLED) {
            return Outgoing::Pass;
        }
        let Ok(message) = serde_json::from_str::<Value>(text) else {
            return Outgoing::Pass;
        };
        let Some(id) = message["id"].as_str() else {
            return Outgoing::Pass;
        };

        match message["type"].as_str() {
            Some("next" | "data") if is_refusal(&message["payload"]) => {
                self.refused.insert(id.to_owned());
                let error = json!({
                    "type": "error",
                    "id": id,
                    "payload": message["payload"]["errors"],
                });
                Outgoing::Replace(error.to_string())
            }

            Some("complete") if self.refused.remove(id) => Outgoing::Drop,

            _ => Outgoing::Pass,
        }
    }
}

enum Outgoing {
    Pass,
    Replace(String),
    Drop,
}

/// A response without data whose errors include a disabled wallet operation.
fn is_refusal(payload: &Value) -> bool {
    payload["data"].is_null()
        && payload["errors"].as_array().is_some_and(|errors| {
            errors
                .iter()
                .any(|error| error["extensions"]["code"] == OPERATION_DISABLED)
        })
}

impl<S> Stream for RefusalFrames<S>
where
    S: Stream<Item = Result<Message, axum::Error>> + Unpin,
{
    type Item = Result<Message, axum::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

impl<S> Sink<Message> for RefusalFrames<S>
where
    S: Sink<Message, Error = axum::Error> + Unpin,
{
    type Error = axum::Error;

    fn poll_ready(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.inner).poll_ready(cx)
    }

    fn start_send(mut self: Pin<&mut Self>, message: Message) -> Result<(), Self::Error> {
        let message = match message {
            Message::Text(text) => match self.rewrite(text.as_str()) {
                Outgoing::Pass => Message::Text(text),
                Outgoing::Replace(error) => Message::Text(error.into()),
                Outgoing::Drop => return Ok(()),
            },

            other => other,
        };

        Pin::new(&mut self.inner).start_send(message)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_close(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.inner).poll_close(cx)
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        domain::storage::NoopStorage,
        infra::api::{
            Metrics,
            v4::{
                graphql_no_batch, schema_builder,
                wallet_operations::{
                    MESSAGE, OPERATION_DISABLED, WalletOperationsDisabled, WalletOperationsGuard,
                    disable, selects_wallet_operation,
                },
            },
        },
    };
    use async_graphql::{
        Request, Response, Schema, ServerResult, Variables,
        extensions::{
            Extension as GraphQLExtension, ExtensionContext, ExtensionFactory, NextPrepareRequest,
        },
        parser::parse_query,
    };
    use axum::{Extension, Router, body::Body, http, routing::post};
    use futures::StreamExt;
    use indexer_common::domain::{NetworkId, NoopSubscriber};
    use serde_json::{Value, json};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    type NoopSchema = Schema<
        crate::infra::api::v4::query::Query<NoopStorage>,
        crate::infra::api::v4::mutation::Mutation<NoopStorage>,
        crate::infra::api::v4::subscription::Subscription<NoopStorage, NoopSubscriber>,
    >;

    /// The schema with the extension alone when `wallet_operations` is false, so the tests using
    /// it exercise the extension and not the resolvers' own refusal.
    fn schema(wallet_operations: bool) -> NoopSchema {
        let builder = schema_builder::<NoopStorage, NoopSubscriber>();
        let builder = if wallet_operations {
            builder
        } else {
            builder.extension(WalletOperationsGuard)
        };
        builder
            .data(Metrics::default())
            .data(NetworkId::try_from("undeployed").expect("network ID is valid"))
            .finish()
    }

    /// Runs the request as a WebSocket would, and returns its first response as JSON.
    async fn execute(schema: &NoopSchema, request: impl Into<Request>) -> Value {
        let response = schema
            .execute_stream(request)
            .next()
            .await
            .unwrap_or_else(|| Response::new(async_graphql::Value::Null));
        serde_json::to_value(response).expect("response serializes")
    }

    fn assert_refused(response: &Value, query: &str) {
        assert_eq!(
            response["errors"],
            json!([{ "message": MESSAGE, "extensions": { "code": OPERATION_DISABLED } }]),
            "{query}"
        );
        assert!(response["data"].is_null(), "{query}");
    }

    fn assert_not_refused(response: &Value, query: &str) {
        let codes = response["errors"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|error| &error["extensions"]["code"])
            .collect::<Vec<_>>();
        assert!(
            !codes.contains(&&json!(OPERATION_DISABLED)),
            "{query}: {response}"
        );
    }

    /// The three wallet operations as (operation type, root type, selection).
    const WALLET_OPERATIONS: [(&str, &str, &str); 3] = [
        (
            "mutation",
            "Mutation",
            r#"connect(viewingKey: "not-a-viewing-key")"#,
        ),
        ("mutation", "Mutation", r#"disconnect(sessionId: "00")"#),
        (
            "subscription",
            "Subscription",
            r#"shieldedTransactions(sessionId: "00") { __typename }"#,
        ),
    ];

    #[tokio::test]
    async fn test_wallet_operations_refused() {
        let schema = schema(false);

        for (operation, root, selection) in WALLET_OPERATIONS {
            let queries = [
                format!("{operation} {{ {selection} }}"),
                format!("{operation} {{ alias: {selection} }}"),
                format!("{operation} {{ ...F }} fragment F on {root} {{ {selection} }}"),
                format!("{operation} {{ ... on {root} {{ {selection} }} }}"),
                format!(
                    "{operation} {{ ... {{ ...F }} }} fragment F on {root} {{ x: {selection} }}"
                ),
            ];
            for query in queries {
                assert_refused(&execute(&schema, query.as_str()).await, &query);
            }
        }
    }

    #[tokio::test]
    async fn test_invalid_viewing_key_refused_before_validation() {
        let schema = schema(false);

        let queries = [
            r#"mutation { connect(viewingKey: "not-a-viewing-key") }"#,
            "mutation { connect(viewingKey: 42) }",
            "mutation { connect }",
        ];
        for query in queries {
            assert_refused(&execute(&schema, query).await, query);
        }

        let query = "mutation($key: ViewingKey!) { connect(viewingKey: $key) }";
        let request =
            Request::new(query).variables(Variables::from_json(json!({ "key": [1, 2, 3] })));
        assert_refused(&execute(&schema, request).await, query);
    }

    #[tokio::test]
    async fn test_operation_name_selects_allowed_operation() {
        let schema = schema(false);
        let query = indoc::indoc! {r#"
            query Allowed { __typename }
            mutation Refused { connect(viewingKey: "not-a-viewing-key") }
        "#};

        let response = execute(&schema, Request::new(query).operation_name("Allowed")).await;
        assert_eq!(response, json!({ "data": { "__typename": "Query" } }));

        let response = execute(&schema, Request::new(query).operation_name("Refused")).await;
        assert_refused(&response, query);
    }

    #[tokio::test]
    async fn test_nested_names_not_refused() {
        let schema = schema(false);

        let queries = [
            "query { __typename connect: __typename }",
            "query { connect }",
            "subscription { blocks { connect disconnect shieldedTransactions } }",
            "subscription { blocks { ...F } } fragment F on Block { shieldedTransactions }",
            "mutation { ...A } fragment A on Mutation { ...B } fragment B on Mutation { ...A }",
        ];
        for query in queries {
            assert_not_refused(&execute(&schema, query).await, query);
        }

        let document = parse_query(
            "mutation { ...A } fragment A on Mutation { ...B } fragment B on Mutation { ...A }",
        )
        .expect("document parses");
        assert!(!selects_wallet_operation(&document, None));
    }

    #[tokio::test]
    async fn test_enabled_keeps_upstream_behaviour() {
        let schema = schema(true);

        let response = execute(
            &schema,
            r#"mutation { connect(viewingKey: "not-a-viewing-key") }"#,
        )
        .await;
        let message = response["errors"][0]["message"]
            .as_str()
            .unwrap_or_default();
        assert!(message.starts_with("invalid viewing key"), "{response}");

        let response = execute(
            &schema,
            r#"subscription { shieldedTransactions(sessionId: "00") { __typename } }"#,
        )
        .await;
        let message = response["errors"][0]["message"]
            .as_str()
            .unwrap_or_default();
        assert!(message.starts_with("invalid session ID"), "{response}");

        let response = execute(&schema, r#"mutation { disconnect(sessionId: "00") }"#).await;
        let message = response["errors"][0]["message"]
            .as_str()
            .unwrap_or_default();
        assert!(message.starts_with("invalid session ID"), "{response}");
    }

    /// Records whether the schema data holds [`WalletOperationsDisabled`].
    #[derive(Clone, Default)]
    struct MarkerProbe(Arc<AtomicBool>);

    impl ExtensionFactory for MarkerProbe {
        fn create(&self) -> Arc<dyn GraphQLExtension> {
            Arc::new(self.clone())
        }
    }

    #[async_graphql::async_trait::async_trait]
    impl GraphQLExtension for MarkerProbe {
        async fn prepare_request(
            &self,
            ctx: &ExtensionContext<'_>,
            request: Request,
            next: NextPrepareRequest<'_>,
        ) -> ServerResult<Request> {
            let marked = ctx.data_opt::<WalletOperationsDisabled>().is_some();
            self.0.store(marked, Ordering::SeqCst);
            next.run(ctx, request).await
        }
    }

    /// `disable` gives the resolvers the marker they refuse on, besides adding the guard.
    #[tokio::test]
    async fn test_disable_marks_schema_for_resolvers() {
        for disabled in [false, true] {
            let probe = MarkerProbe::default();
            let builder = schema_builder::<NoopStorage, NoopSubscriber>().extension(probe.clone());
            let builder = if disabled { disable(builder) } else { builder };
            let schema = builder
                .data(Metrics::default())
                .data(NetworkId::try_from("undeployed").expect("network ID is valid"))
                .finish();

            let response = execute(&schema, "query { __typename }").await;
            assert_eq!(response, json!({ "data": { "__typename": "Query" } }));
            assert_eq!(probe.0.load(Ordering::SeqCst), disabled);
        }
    }

    /// The resolvers refuse on their own, without the extension.
    #[tokio::test]
    async fn test_resolvers_refuse_when_disabled() {
        let schema = schema_builder::<NoopStorage, NoopSubscriber>()
            .data(WalletOperationsDisabled)
            .data(Metrics::default())
            .data(NetworkId::try_from("undeployed").expect("network ID is valid"))
            .finish();

        for (operation, _, selection) in WALLET_OPERATIONS {
            let query = format!("{operation} {{ {selection} }}");
            let response = execute(&schema, query.as_str()).await;
            assert_eq!(response["errors"][0]["message"], MESSAGE, "{query}");
            assert_eq!(
                response["errors"][0]["extensions"]["code"], OPERATION_DISABLED,
                "{query}"
            );
        }
    }

    #[tokio::test]
    async fn test_http_refusal_has_status_ok() {
        let mut app = Router::new()
            .route(
                "/graphql",
                post(graphql_no_batch::<NoopStorage, NoopSubscriber>),
            )
            .layer(Extension(schema(false)));

        for query in [
            r#"mutation { connect(viewingKey: "not-a-viewing-key") }"#,
            r#"subscription { shieldedTransactions(sessionId: "00") { __typename } }"#,
        ] {
            let request = http::Request::post("/graphql")
                .header(http::header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "query": query }).to_string()))
                .expect("request is valid");
            let response = tower::Service::call(&mut app, request)
                .await
                .expect("router is infallible");
            assert_eq!(response.status(), http::StatusCode::OK, "{query}");

            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body is readable");
            let body = serde_json::from_slice::<Value>(&body).expect("body is JSON");
            assert_refused(&body, query);
        }
    }

    #[cfg(feature = "standalone")]
    mod ws {
        use crate::infra::{
            api::{
                Metrics, SubscriptionConfig,
                quota::{QuotaConfig, SubscriptionQuotas},
                v4::{schema_builder, serve_graphql_ws, wallet_operations::disable},
            },
            storage::Storage,
        };
        use async_graphql_axum::GraphQLProtocol;
        use axum::{extract::FromRequestParts, extract::ws::Message, http};
        use chacha20poly1305::{ChaCha20Poly1305, Key, KeyInit};
        use futures::{
            Sink, SinkExt, Stream, StreamExt,
            channel::mpsc::{self, UnboundedReceiver, UnboundedSender},
        };
        use indexer_common::{
            domain::{NetworkId, NoopSubscriber},
            infra::{
                migrations,
                pool::sqlite::{Config, SqlitePool},
            },
        };
        use indoc::indoc;
        use serde_json::{Value, json};
        use std::{
            num::{NonZeroU32, NonZeroUsize},
            pin::Pin,
            task::{Context, Poll},
            time::Duration,
        };
        use tokio::time::timeout;

        /// The server's end of an in-memory WebSocket.
        struct ServerSocket {
            incoming: UnboundedReceiver<Message>,
            outgoing: UnboundedSender<Message>,
        }

        impl Stream for ServerSocket {
            type Item = Result<Message, axum::Error>;

            fn poll_next(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                self.incoming
                    .poll_next_unpin(cx)
                    .map(|message| message.map(Ok))
            }
        }

        impl Sink<Message> for ServerSocket {
            type Error = axum::Error;

            fn poll_ready(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Result<(), Self::Error>> {
                self.outgoing.poll_ready_unpin(cx).map_err(axum::Error::new)
            }

            fn start_send(mut self: Pin<&mut Self>, message: Message) -> Result<(), Self::Error> {
                self.outgoing
                    .start_send_unpin(message)
                    .map_err(axum::Error::new)
            }

            fn poll_flush(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Result<(), Self::Error>> {
                self.outgoing.poll_flush_unpin(cx).map_err(axum::Error::new)
            }

            fn poll_close(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Result<(), Self::Error>> {
                self.outgoing.poll_close_unpin(cx).map_err(axum::Error::new)
            }
        }

        async fn storage() -> Storage {
            // A single connection, because every connection to `sqlite::memory:` gets its own
            // empty database.
            let config = Config {
                cnn_url: "sqlite::memory:".to_string(),
                max_connections: 1,
                ..Default::default()
            };
            let pool = SqlitePool::new(config).await.expect("create pool");
            migrations::sqlite::run(&pool)
                .await
                .expect("run migrations");

            let query = indoc! {"
                INSERT INTO blocks (
                    id, hash, height, protocol_version, parent_hash, author,
                    timestamp, zswap_merkle_tree_root, ledger_parameters, ledger_state_key
                )
                VALUES (1, zeroblob(32), 0, 1000000, zeroblob(32), NULL, 0, X'00', X'00', X'00')
            "};
            sqlx::query(query)
                .execute(&*pool)
                .await
                .expect("seed block");

            let cipher = ChaCha20Poly1305::new(Key::from_slice(&[0u8; 32]));
            Storage::new(cipher, pool)
        }

        fn subscription_config() -> SubscriptionConfig {
            let batch = json!({ "batch_size": 10 });
            serde_json::from_value(json!({
                "blocks": batch,
                "contract_actions": batch,
                "contract_events": batch,
                "dust_generations": batch,
                "dust_ledger_events": batch,
                "dust_nullifier_transactions": batch,
                "progress_cache": { "max_capacity": 10, "time_to_live": "1s" },
                "shielded_nullifier_transactions": batch,
                "shielded_transactions": {
                    "batch_size": 10,
                    "progress_update_interval": "30s",
                    "keep_wallet_alive_interval": "1m",
                },
                "unshielded_transactions": { "batch_size": 10, "progress_update_interval": "30s" },
                "zswap_ledger_events": batch,
            }))
            .expect("subscription config is valid")
        }

        async fn protocol(name: &str) -> GraphQLProtocol {
            let (mut parts, ()) = http::Request::get("/graphql/ws")
                .header(http::header::SEC_WEBSOCKET_PROTOCOL, name)
                .body(())
                .expect("request is valid")
                .into_parts();
            GraphQLProtocol::from_request_parts(&mut parts, &())
                .await
                .expect("protocol is known")
        }

        async fn receive(messages: &mut UnboundedReceiver<Message>) -> Value {
            let message = timeout(Duration::from_secs(10), messages.next())
                .await
                .expect("message within 10s")
                .expect("socket is open");
            match message {
                Message::Text(text) => {
                    serde_json::from_str(text.as_str()).expect("message is JSON")
                }
                other => panic!("unexpected message {other:?}"),
            }
        }

        /// Over `graphql-transport-ws`, a refused subscribe gets an `error` for its id and nothing
        /// else; the connection stays open and serves a block subscription.
        #[tokio::test]
        async fn test_refused_subscribe_gets_error_and_socket_stays_open() {
            refused_operation_gets_error("graphql-transport-ws", "subscribe", "next").await;
        }

        /// The same over the legacy `graphql-ws`, where async-graphql sends results as `data`.
        #[tokio::test]
        async fn test_refused_start_gets_error_over_legacy_protocol() {
            refused_operation_gets_error("graphql-ws", "start", "data").await;
        }

        /// Runs a refused and then an allowed subscription over one connection speaking
        /// `protocol`, whose client starts operations with `start` and gets results as `result`.
        async fn refused_operation_gets_error(protocol_name: &str, start: &str, result: &str) {
            let quotas = SubscriptionQuotas::new(QuotaConfig {
                max_concurrent_per_connection: NonZeroUsize::new(10).expect("10 is non-zero"),
                max_session_subscriptions_per_minute: NonZeroU32::new(10).expect("10 is non-zero"),
            });
            let schema = disable(schema_builder::<Storage, NoopSubscriber>())
                .data(storage().await)
                .data(NoopSubscriber)
                .data(Metrics::default())
                .data(NetworkId::try_from("undeployed").expect("network ID is valid"))
                .data(subscription_config())
                .data(quotas)
                .finish();

            let (mut client, incoming) = mpsc::unbounded();
            let (outgoing, mut server) = mpsc::unbounded();
            let socket = ServerSocket { incoming, outgoing };
            let protocol = protocol(protocol_name).await;
            let serve = tokio::spawn(serve_graphql_ws(socket, schema, protocol));

            let send = |message: Value| Message::Text(message.to_string().into());
            client
                .send(send(json!({ "type": "connection_init" })))
                .await
                .expect("send");
            assert_eq!(
                receive(&mut server).await,
                json!({ "type": "connection_ack" })
            );

            client
                .send(send(json!({
                    "type": start,
                    "id": "1",
                    "payload": {
                        "query": r#"subscription { shieldedTransactions(sessionId: "00") { __typename } }"#,
                    },
                })))
                .await
                .expect("send");
            assert_eq!(
                receive(&mut server).await,
                json!({
                    "type": "error",
                    "id": "1",
                    "payload": [
                        { "message": super::MESSAGE, "extensions": { "code": super::OPERATION_DISABLED } },
                    ],
                })
            );

            client
                .send(send(json!({
                    "type": start,
                    "id": "2",
                    "payload": { "query": "subscription { blocks(offset: { height: 0 }) { height } }" },
                })))
                .await
                .expect("send");
            // No `complete` for the refused operation comes before the block.
            assert_eq!(
                receive(&mut server).await,
                json!({ "type": result, "id": "2", "payload": { "data": { "blocks": { "height": 0 } } } })
            );

            drop(client);
            timeout(Duration::from_secs(10), serve)
                .await
                .expect("connection ends within 10s")
                .expect("connection task completes");
        }
    }
}
