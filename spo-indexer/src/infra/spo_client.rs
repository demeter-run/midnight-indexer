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
    domain::{
        CandidateKeys, CandidateRegistration, Epoch, EpochCommitteeResponse, PoolMetadata,
        SPORegistrationResponse, SidechainStatusResponse, Validator,
    },
    utils::remove_hex_prefix,
};
use blockfrost::{BlockFrostSettings, BlockfrostAPI, BlockfrostError};
use http::{
    HeaderMap,
    header::{InvalidHeaderValue, USER_AGENT},
};
use indexer_common::error::BoxError;
use reqwest::{Client as HttpClient, ClientBuilder};
use secrecy::{ExposeSecret, SecretString};
use serde_json::value::RawValue;
use std::{collections::HashMap, time::Duration};
use subxt::{
    OnlineClient, PolkadotConfig,
    config::RpcConfigFor,
    dynamic::{At, Value},
    rpcs::{
        LegacyRpcMethods,
        client::{ReconnectingRpcClient, reconnecting_rpc_client::ExponentialBackoff},
    },
};
use thiserror::Error;

const SLOT_PER_EPOCH_KEY: &str = "3eaeb1cee77dc09baac326e5a1d29726f38178a5f54bee65a8446a55b585f261";
const TIMESTAMP_NOW_KEY: &str = "f0c365c3cf59d671eb72da0e7a411863f0c365c3cf59d671eb72da0e7a411863";
pub const SLOT_DURATION: u32 = 6000;

/// Config for node connection.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct Config {
    pub url: String,

    pub blockfrost_id: SecretString,

    /// Base URL of a Blockfrost-compatible API, including the version path, e.g.
    /// `http://localhost:3000/api/v0`. When unset, the hosted Blockfrost URL for the
    /// network named by the `blockfrost_id` prefix is used.
    #[serde(default)]
    pub blockfrost_base_url: Option<String>,

    #[serde(with = "humantime_serde")]
    pub reconnect_max_delay: Duration,

    pub reconnect_max_attempts: usize,

    #[serde(default)]
    pub http_pool: HttpPoolConfig,
}

/// Pool tuning applied to every `reqwest::Client` SPOClient owns (its own direct
/// Blockfrost client and the one wrapped by `BlockfrostAPI`). Both clients use the
/// same values so the total idle socket count is bounded.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct HttpPoolConfig {
    #[serde(default = "default_max_idle_per_host")]
    pub max_idle_per_host: usize,

    #[serde(default = "default_idle_timeout", with = "humantime_serde")]
    pub idle_timeout: Duration,

    #[serde(default = "default_tcp_keepalive", with = "humantime_serde")]
    pub tcp_keepalive: Duration,

    /// Limit for one whole request, from connecting to the end of the response body, so
    /// an API that accepts a connection and stalls cannot block epoch processing.
    #[serde(default = "default_request_timeout", with = "humantime_serde")]
    pub request_timeout: Duration,
}

fn default_max_idle_per_host() -> usize {
    4
}

fn default_idle_timeout() -> Duration {
    Duration::from_secs(30)
}

fn default_tcp_keepalive() -> Duration {
    Duration::from_secs(60)
}

fn default_request_timeout() -> Duration {
    Duration::from_secs(10)
}

impl Default for HttpPoolConfig {
    fn default() -> Self {
        Self {
            max_idle_per_host: default_max_idle_per_host(),
            idle_timeout: default_idle_timeout(),
            tcp_keepalive: default_tcp_keepalive(),
            request_timeout: default_request_timeout(),
        }
    }
}

/// A [Node] implementation based on subxt.
#[derive(Clone)]
pub struct SPOClient {
    pub epoch_duration: u32,
    pub slots_per_epoch: u32,
    rpc_client: ReconnectingRpcClient,
    online_client: OnlineClient<PolkadotConfig>,
    blockfrost: BlockfrostClient,
}

// We will try to eliminate the 0x from any hex string out of this function.
impl SPOClient {
    /// Create a new [SPOClient] with the given [Config].
    pub async fn new(config: Config) -> Result<Self, SPOClientError> {
        let blockfrost = BlockfrostClient::from_config(&config)?;

        let Config {
            url,
            reconnect_max_delay,
            reconnect_max_attempts,
            ..
        } = config;

        let retry_policy = ExponentialBackoff::from_millis(10)
            .max_delay(reconnect_max_delay)
            .take(reconnect_max_attempts);
        let user_agent = concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION")).parse()?;
        let headers = HeaderMap::from_iter([(USER_AGENT, user_agent)]);
        let rpc_client = ReconnectingRpcClient::builder()
            .set_headers(headers)
            .retry_policy(retry_policy)
            .build(&url)
            .await
            .map_err(|error| SPOClientError::Subtx(error.into()))?;

        let online_client = OnlineClient::<PolkadotConfig>::from_rpc_client(rpc_client.clone())
            .await
            .map_err(|error| SPOClientError::UnexpectedResponse(error.to_string()))?;

        let (epoch_duration, slots_per_epoch) = get_epoch_duration(&rpc_client).await?;

        Ok(Self {
            rpc_client,
            online_client,
            blockfrost,
            epoch_duration,
            slots_per_epoch,
        })
    }

    pub async fn get_sidechain_status(&self) -> Result<SidechainStatusResponse, SPOClientError> {
        let raw_response = self
            .rpc_client
            .request("sidechain_getStatus".to_owned(), None)
            .await
            .map_err(|error| SPOClientError::RpcCall("sidechain_getStatus".to_string(), error))?;

        let response = serde_json::from_str(raw_response.get())
            .map_err(|error| SPOClientError::UnexpectedResponse(error.to_string()))?;

        Ok(response)
    }

    async fn get_block_timestamp(&self, block_number: u32) -> Result<u64, SPOClientError> {
        let at_block = self
            .online_client
            .at_block(block_number)
            .await
            .map_err(|error| SPOClientError::UnexpectedResponse(error.to_string()))?;
        let extrinsics = at_block
            .extrinsics()
            .fetch()
            .await
            .map_err(|error| SPOClientError::UnexpectedResponse(error.to_string()))?;

        for extrinsic in extrinsics.iter() {
            let extrinsic =
                extrinsic.map_err(|error| SPOClientError::UnexpectedResponse(error.to_string()))?;

            if extrinsic.pallet_name() == "Timestamp" && extrinsic.call_name() == "set" {
                let fields = extrinsic
                    .decode_call_data_fields_unchecked_as::<Value>()
                    .map_err(|error| SPOClientError::UnexpectedResponse(error.to_string()))?;
                let timestamp = fields.at("now").and_then(Value::as_u128).ok_or_else(|| {
                    SPOClientError::UnexpectedResponse(format!(
                        "timestamp extrinsic did not contain field `now` for block #{block_number}"
                    ))
                })?;

                return u64::try_from(timestamp).map_err(|_| {
                    SPOClientError::UnexpectedResponse(format!(
                        "timestamp extrinsic value overflowed u64 for block #{block_number}"
                    ))
                });
            }
        }

        let legacy_rpc = LegacyRpcMethods::<RpcConfigFor<PolkadotConfig>>::new(
            self.rpc_client.to_owned().into(),
        );
        let block_hash = legacy_rpc
            .chain_get_block_hash(Some(block_number.into()))
            .await
            .map_err(|error| SPOClientError::Subtx(error.into()))?
            .ok_or_else(|| {
                SPOClientError::UnexpectedResponse(format!(
                    "block hash not found for block #{block_number}"
                ))
            })?;
        let storage_key = const_hex::decode(TIMESTAMP_NOW_KEY)
            .expect("TIMESTAMP_NOW_KEY constant should be valid hex");

        let raw_bytes = legacy_rpc
            .state_get_storage(&storage_key, Some(block_hash))
            .await
            .map_err(|error| SPOClientError::Subtx(error.into()))?
            .ok_or_else(|| {
                SPOClientError::UnexpectedResponse(format!(
                    "timestamp storage value not found for block #{block_number}"
                ))
            })?;
        let raw_response: [u8; 8] = raw_bytes.try_into().map_err(|_| {
            SPOClientError::UnexpectedResponse(format!(
                "timestamp storage value for block #{block_number} should be 8 bytes"
            ))
        })?;

        Ok(u64::from_le_bytes(raw_response))
    }

    pub async fn get_first_epoch_num(&self) -> Result<u32, SPOClientError> {
        let current_epoch = self.get_current_epoch().await?;
        let block_timestamp = self.get_block_timestamp(1).await?;

        let num_epochs: u64 =
            (current_epoch.ends_at as u64 - block_timestamp as u64) / (self.epoch_duration as u64);

        Ok(current_epoch.epoch_no - num_epochs as u32)
    }

    pub async fn get_current_epoch(&self) -> Result<Epoch, SPOClientError> {
        let sidechain_status = self.get_sidechain_status().await?;
        let epoch = Epoch {
            epoch_no: sidechain_status.sidechain.epoch,
            starts_at: sidechain_status.sidechain.next_epoch_timestamp - self.epoch_duration as i64,
            ends_at: sidechain_status.sidechain.next_epoch_timestamp,
        };

        Ok(epoch)
    }

    pub async fn get_spo_registrations(
        &self,
        epoch_number: u32,
    ) -> Result<SPORegistrationResponse, SPOClientError> {
        let rpc_params = RawValue::from_string(format!("[{epoch_number}]")).map_err(|error| {
            SPOClientError::UnexpectedResponse(format!("failed to create RPC params: {error}"))
        })?;

        let raw_response = self
            .rpc_client
            .request(
                "systemParameters_getAriadneParameters".to_owned(),
                Some(rpc_params),
            )
            .await
            .map_err(|error| {
                SPOClientError::RpcCall("systemParameters_getAriadneParameters".to_owned(), error)
            })?;

        let mut reg_response: SPORegistrationResponse = serde_json::from_str(raw_response.get())
            .map_err(|error| SPOClientError::UnexpectedResponse(error.to_string()))?;
        let mut response: HashMap<String, Vec<CandidateRegistration>> = HashMap::new();

        for (key, registrations) in reg_response.clone().candidate_registrations {
            let key = remove_hex_prefix(&key).to_owned();

            let cleaned_registrations = registrations
                .into_iter()
                .map(|reg| CandidateRegistration {
                    sidechain_pub_key: remove_hex_prefix(&reg.sidechain_pub_key).to_owned(),
                    sidechain_account_id: reg.sidechain_account_id,
                    mainchain_pub_key: remove_hex_prefix(&reg.mainchain_pub_key).to_owned(),
                    cross_chain_pub_key: remove_hex_prefix(&reg.cross_chain_pub_key).to_owned(),
                    keys: CandidateKeys {
                        aura: reg
                            .keys
                            .aura
                            .map(|aura| remove_hex_prefix(&aura).to_owned()),
                        gran: reg
                            .keys
                            .gran
                            .map(|gran| remove_hex_prefix(&gran).to_owned()),
                    },
                    sidechain_signature: remove_hex_prefix(&reg.sidechain_signature).to_owned(),
                    mainchain_signature: remove_hex_prefix(&reg.mainchain_signature).to_owned(),
                    cross_chain_signature: remove_hex_prefix(&reg.cross_chain_signature).to_owned(),

                    utxo: reg.utxo,
                    is_valid: reg.is_valid,
                    invalid_reasons: reg.invalid_reasons,
                })
                .collect::<Vec<_>>();

            response.insert(key, cleaned_registrations);
        }

        reg_response.candidate_registrations = response;

        Ok(reg_response)
    }

    pub async fn get_committee(&self, epoch_number: u32) -> Result<Vec<Validator>, SPOClientError> {
        let rpc_params = RawValue::from_string(format!("[{epoch_number}]")).map_err(|error| {
            SPOClientError::UnexpectedResponse(format!("failed to create RPC params: {error}"))
        })?;

        let raw_response = self
            .rpc_client
            .request("sidechain_getEpochCommittee".to_owned(), Some(rpc_params))
            .await
            .map_err(|error| {
                SPOClientError::RpcCall("sidechain_getEpochCommittee".to_owned(), error)
            });

        let Ok(raw_response) = raw_response else {
            return Ok(vec![]);
        };

        let response: EpochCommitteeResponse = serde_json::from_str(raw_response.get())
            .map_err(|error| SPOClientError::UnexpectedResponse(error.to_string()))?;

        let committee = response
            .committee
            .iter()
            .enumerate()
            .map(|(index, pk)| Validator {
                epoch_no: response.sidechain_epoch,
                position: index as u64,
                sidechain_pubkey: remove_hex_prefix(&pk.sidechain_pub_key).to_owned(),
            })
            .collect::<Vec<_>>();

        Ok(committee)
    }

    pub async fn get_pool_metadata(&self, pool_id: String) -> Result<PoolMetadata, SPOClientError> {
        self.blockfrost.get_pool_metadata(pool_id).await
    }

    /// Minimal pool stake data from Blockfrost /pools/{pool_id}.
    pub async fn get_pool_data(&self, pool_id: &str) -> Result<PoolStakeData, SPOClientError> {
        self.blockfrost.get_pool_data(pool_id).await
    }
}

/// The two Blockfrost clients the SPO indexer uses, both bound to one base URL and
/// sending the project id in the `project_id` header.
#[derive(Clone)]
struct BlockfrostClient {
    api: BlockfrostAPI,
    http: HttpClient,
    blockfrost_id: SecretString,
    base_url: String,
}

impl BlockfrostClient {
    /// Build both clients from the node [Config]: its project id, its optional base URL
    /// and its pool tuning. The only constructor, so the setting cannot be dropped on the
    /// way from configuration to the clients.
    fn from_config(config: &Config) -> Result<Self, SPOClientError> {
        let Config {
            blockfrost_id,
            blockfrost_base_url,
            http_pool,
            ..
        } = config;

        if blockfrost_id.expose_secret().is_empty() {
            return Err(SPOClientError::MissingBlockfrostId);
        }

        let base_url = resolve_blockfrost_base_url(blockfrost_base_url.as_deref(), blockfrost_id)?;

        // Both clients must target the same base URL, so the crate's own project-id based
        // URL selection is overridden.
        let mut settings = BlockFrostSettings::new();
        settings.base_url = Some(base_url.clone());

        // Keep the user agent Blockfrost has seen from this client since day one.
        let api = BlockfrostAPI::new_with_client(
            blockfrost_id.expose_secret(),
            settings,
            tuned_client_builder(http_pool).user_agent("midnight-spo-indexer/1.0"),
        )
        .map_err(|error| SPOClientError::UnexpectedResponse(error.to_string()))?;

        let http = tuned_client_builder(http_pool)
            .build()
            .map_err(|error| SPOClientError::UnexpectedResponse(error.to_string()))?;

        Ok(Self {
            api,
            http,
            blockfrost_id: blockfrost_id.clone(),
            base_url,
        })
    }

    async fn get_pool_metadata(&self, pool_id: String) -> Result<PoolMetadata, SPOClientError> {
        let raw_meta = self.api.pools_metadata(&pool_id).await?;
        let meta = PoolMetadata {
            pool_id,
            hex_id: remove_hex_prefix(&raw_meta.hex).to_owned(),
            name: raw_meta.name.unwrap_or_default(),
            ticker: raw_meta.ticker.unwrap_or_default(),
            homepage_url: raw_meta.homepage.unwrap_or_default(),
            url: raw_meta.url.unwrap_or_default(),
        };

        Ok(meta)
    }

    async fn get_pool_data(&self, pool_id: &str) -> Result<PoolStakeData, SPOClientError> {
        let url = format!("{}/pools/{pool_id}", self.base_url);
        let resp = self
            .http
            .get(&url)
            .header("project_id", self.blockfrost_id.expose_secret())
            .send()
            .await
            .map_err(|error| SPOClientError::UnexpectedResponse(error.to_string()))?;
        let status = resp.status();
        if !status.is_success() {
            let txt = resp.text().await.unwrap_or_default();
            return Err(SPOClientError::UnexpectedResponse(format!(
                "blockfrost GET /pools failed: {status} {txt}"
            )));
        }
        let v: serde_json::Value = resp
            .json()
            .await
            .map_err(|error| SPOClientError::UnexpectedResponse(error.to_string()))?;
        Ok(PoolStakeData::from_json(&v))
    }
}

#[derive(Debug, Clone)]
pub struct PoolStakeData {
    pub live_stake: Option<i64>,
    pub active_stake: Option<i64>,
    pub live_delegators: Option<i64>,
    pub live_saturation: Option<f64>,
    pub declared_pledge: Option<i64>,
    pub live_pledge: Option<i64>,
}

impl PoolStakeData {
    fn from_json(v: &serde_json::Value) -> Self {
        Self {
            live_stake: parse_lovelace(v, "live_stake"),
            active_stake: parse_lovelace(v, "active_stake"),
            live_delegators: v.get("live_delegators").and_then(|x| x.as_i64()),
            live_saturation: v.get("live_saturation").and_then(|x| x.as_f64()),
            declared_pledge: parse_lovelace(v, "declared_pledge"),
            live_pledge: parse_lovelace(v, "live_pledge"),
        }
    }
}

/// Parse a Blockfrost lovelace field (transported as a decimal string) into an
/// `i64`. Returns `None` for missing or unparseable values; a warning is logged
/// so a schema change on the Blockfrost side is visible rather than silently
/// coerced to zero at the SQL layer.
fn parse_lovelace(v: &serde_json::Value, field: &str) -> Option<i64> {
    let raw = v.get(field)?.as_str()?;
    match raw.parse::<i64>() {
        Ok(n) => Some(n),
        Err(error) => {
            log::warn!("blockfrost {field} is not a valid i64 ({raw:?}): {error}");
            None
        }
    }
}

/// Resolve the Blockfrost base URL: a configured URL wins, otherwise the hosted
/// Blockfrost URL for the network named by the project id prefix (preview if none).
/// The result carries no trailing slash, so endpoint paths can be appended directly.
fn resolve_blockfrost_base_url(
    configured: Option<&str>,
    blockfrost_id: &SecretString,
) -> Result<String, SPOClientError> {
    match configured.map(str::trim).filter(|url| !url.is_empty()) {
        Some(url) => {
            let invalid =
                |reason: String| SPOClientError::InvalidBlockfrostBaseUrl(url.to_owned(), reason);
            let parsed = reqwest::Url::parse(url).map_err(|error| invalid(error.to_string()))?;
            // A missing scheme such as `localhost:3000/api/v0` parses with `localhost` as
            // the scheme, so require HTTP(S) explicitly.
            if !matches!(parsed.scheme(), "http" | "https") {
                return Err(invalid("scheme must be http or https".to_owned()));
            }
            Ok(url.trim_end_matches('/').to_owned())
        }

        None => {
            let id = blockfrost_id.expose_secret();
            let network = ["mainnet", "preprod", "preview", "testnet"]
                .into_iter()
                .find(|network| id.starts_with(network))
                .unwrap_or("preview");
            Ok(format!("https://cardano-{network}.blockfrost.io/api/v0"))
        }
    }
}

fn tuned_client_builder(http_pool: &HttpPoolConfig) -> ClientBuilder {
    let user_agent = concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION"));
    // Redirects are not followed: reqwest would resend the `project_id` header to the
    // redirect target, which may be another host than the configured base URL.
    ClientBuilder::new()
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(user_agent)
        .pool_max_idle_per_host(http_pool.max_idle_per_host)
        .pool_idle_timeout(http_pool.idle_timeout)
        .tcp_keepalive(http_pool.tcp_keepalive)
        .timeout(http_pool.request_timeout)
}

async fn get_epoch_duration(
    rpc_client: &ReconnectingRpcClient,
) -> Result<(u32, u32), SPOClientError> {
    let legacy_rpc =
        LegacyRpcMethods::<RpcConfigFor<PolkadotConfig>>::new(rpc_client.to_owned().into());
    let storage_key = const_hex::decode(SLOT_PER_EPOCH_KEY)
        .expect("SLOT_PER_EPOCH_KEY constant should be valid hex");

    let res = legacy_rpc
        .state_get_storage(&storage_key, None)
        .await
        .map_err(|error| SPOClientError::Subtx(error.into()))?;
    let raw_bytes = res.ok_or_else(|| {
        SPOClientError::UnexpectedResponse("slots per epoch storage value not found".to_owned())
    })?;
    let raw_response: [u8; 4] = raw_bytes.try_into().map_err(|_| {
        SPOClientError::UnexpectedResponse("slots per epoch should be 4 bytes".to_owned())
    })?;
    let slots_per_epoch = u32::from_le_bytes(raw_response);

    Ok((SLOT_DURATION * slots_per_epoch, slots_per_epoch))
}

#[derive(Debug, Error)]
pub enum SPOClientError {
    #[error("cannot create reconnecting subxt RPC client")]
    Subtx(#[source] BoxError),

    #[error("cannot make rpc call {0}")]
    RpcCall(
        String,
        #[source] subxt::rpcs::client::reconnecting_rpc_client::Error,
    ),

    #[error("api call error")]
    Blockfrost(#[from] BlockfrostError),

    #[error("unexpected error {0}")]
    UnexpectedResponse(String),

    #[error("blockfrost_id must be configured")]
    MissingBlockfrostId,

    #[error("invalid blockfrost_base_url {0}: {1}")]
    InvalidBlockfrostBaseUrl(String, String),

    #[error("cannot create HTTP header")]
    InvalidHeaderValue(#[from] InvalidHeaderValue),
}

#[cfg(test)]
mod tests {
    use super::{
        BlockfrostClient, Config, HttpPoolConfig, SPOClientError, resolve_blockfrost_base_url,
    };
    use secrecy::SecretString;
    use std::{
        io::{BufRead, BufReader, Write},
        net::TcpListener,
        sync::mpsc,
        thread,
        time::Duration,
    };

    const POOL_ID: &str = "0f292fcaa02b8b2f9b3c8f9fd8e0bb21abedb692a6d5058df3ef2735";

    fn resolve(configured: Option<&str>, id: &str) -> Result<String, SPOClientError> {
        resolve_blockfrost_base_url(configured, &SecretString::from(id))
    }

    #[test]
    fn test_resolve_blockfrost_base_url_defaults_to_hosted_blockfrost() {
        for (id, expected) in [
            ("mainnetABC", "https://cardano-mainnet.blockfrost.io/api/v0"),
            ("preprodABC", "https://cardano-preprod.blockfrost.io/api/v0"),
            ("previewABC", "https://cardano-preview.blockfrost.io/api/v0"),
            ("testnetABC", "https://cardano-testnet.blockfrost.io/api/v0"),
            ("dummy", "https://cardano-preview.blockfrost.io/api/v0"),
        ] {
            assert_eq!(resolve(None, id).unwrap(), expected);
            assert_eq!(resolve(Some(" "), id).unwrap(), expected);
        }
    }

    #[test]
    fn test_resolve_blockfrost_base_url_uses_configured_url() {
        for configured in ["http://dingo:3000/api/v0", "http://dingo:3000/api/v0/"] {
            assert_eq!(
                resolve(Some(configured), "mainnetABC").unwrap(),
                "http://dingo:3000/api/v0"
            );
        }
    }

    #[test]
    fn test_resolve_blockfrost_base_url_rejects_invalid_url() {
        for configured in ["/api/v0", "localhost:3000/api/v0", "ftp://dingo/api/v0"] {
            assert!(matches!(
                resolve(Some(configured), "previewABC"),
                Err(SPOClientError::InvalidBlockfrostBaseUrl(..))
            ));
        }
    }

    /// A node [Config] deserialized the way the indexer reads it.
    fn config(blockfrost_id: &str, blockfrost_base_url: Option<&str>) -> Config {
        serde_json::from_value(serde_json::json!({
            "url": "ws://localhost:9944",
            "blockfrost_id": blockfrost_id,
            "blockfrost_base_url": blockfrost_base_url,
            "reconnect_max_delay": "1s",
            "reconnect_max_attempts": 3,
        }))
        .unwrap()
    }

    /// A request seen by [serve]: its request line and its `project_id` header.
    struct Seen {
        request_line: String,
        project_id: Option<String>,
    }

    fn ok(body: &str) -> String {
        format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    fn found(location: &str) -> String {
        format!(
            "HTTP/1.1 302 Found\r\nlocation: {location}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
        )
    }

    /// Serve `responses` in order, one connection each, reporting every request seen.
    /// Returns the server's base URL (`http://<address>/api/v0`).
    fn serve(responses: Vec<String>) -> (String, mpsc::Receiver<Seen>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (sender, receiver) = mpsc::channel();

        thread::spawn(move || {
            for response in responses {
                let (stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream);
                let mut request_line = String::new();
                reader.read_line(&mut request_line).unwrap();
                let mut project_id = None;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    let line = line.trim_end();
                    if line.is_empty() {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':')
                        && name.eq_ignore_ascii_case("project_id")
                    {
                        project_id = Some(value.trim().to_owned());
                    }
                }
                reader.get_mut().write_all(response.as_bytes()).unwrap();
                let request_line = request_line.trim_end().to_owned();
                sender
                    .send(Seen {
                        request_line,
                        project_id,
                    })
                    .unwrap();
            }
        });

        (format!("http://{address}/api/v0"), receiver)
    }

    #[tokio::test]
    async fn test_blockfrost_client_sends_both_calls_to_configured_url() {
        let metadata = r#"{"pool_id":"pool1x","hex":"0f292fcaa02b8b2f9b3c8f9fd8e0bb21abedb692a6d5058df3ef2735","url":null,"hash":null,"ticker":"TICK","name":"Pool","description":null,"homepage":null}"#;
        let pool = r#"{"live_stake":"42","active_stake":"41","live_delegators":3}"#;
        let (base_url, seen) = serve(vec![ok(metadata), ok(pool)]);

        // A trailing slash on the configured URL must not double the path separator.
        let client =
            BlockfrostClient::from_config(&config("mainnetABC", Some(&format!("{base_url}/"))))
                .unwrap();

        let meta = client.get_pool_metadata(POOL_ID.to_owned()).await.unwrap();
        assert_eq!(meta.ticker, "TICK");
        let data = client.get_pool_data(POOL_ID).await.unwrap();
        assert_eq!(data.live_stake, Some(42));

        for path in [
            format!("/api/v0/pools/{POOL_ID}/metadata"),
            format!("/api/v0/pools/{POOL_ID}"),
        ] {
            let request = seen.recv().unwrap();
            assert_eq!(request.request_line, format!("GET {path} HTTP/1.1"));
            assert_eq!(request.project_id.as_deref(), Some("mainnetABC"));
        }
    }

    #[tokio::test]
    async fn test_blockfrost_client_does_not_follow_redirects() {
        let (other_url, other_seen) = serve(vec![ok("{}"), ok("{}")]);
        let (base_url, seen) = serve(vec![
            found(&format!("{other_url}/pools/{POOL_ID}/metadata")),
            found(&format!("{other_url}/pools/{POOL_ID}")),
        ]);

        let client = BlockfrostClient::from_config(&config("mainnetABC", Some(&base_url))).unwrap();

        assert!(client.get_pool_metadata(POOL_ID.to_owned()).await.is_err());
        assert!(client.get_pool_data(POOL_ID).await.is_err());

        // Each call reached the configured server once, and the key went nowhere else.
        for _ in 0..2 {
            assert!(seen.recv().unwrap().project_id.is_some());
        }
        assert!(other_seen.recv_timeout(Duration::from_millis(200)).is_err());
    }

    #[tokio::test]
    async fn test_blockfrost_client_times_out_on_stalled_api() {
        // The backlog accepts connections that nobody ever answers.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base_url = format!("http://{}/api/v0", listener.local_addr().unwrap());

        let mut config = config("mainnetABC", Some(&base_url));
        config.http_pool.request_timeout = Duration::from_millis(100);
        let client = BlockfrostClient::from_config(&config).unwrap();

        let calls = async {
            assert!(client.get_pool_metadata(POOL_ID.to_owned()).await.is_err());
            assert!(client.get_pool_data(POOL_ID).await.is_err());
        };
        tokio::time::timeout(Duration::from_secs(5), calls)
            .await
            .expect("both calls give up on their own");
    }

    #[test]
    fn test_http_pool_config_defaults_request_timeout() {
        let partial =
            serde_json::from_value::<HttpPoolConfig>(serde_json::json!({ "max_idle_per_host": 2 }))
                .expect("partial HTTP pool config is valid");

        assert_eq!(partial.request_timeout, Duration::from_secs(10));
        assert_eq!(
            HttpPoolConfig::default().request_timeout,
            Duration::from_secs(10)
        );
    }

    #[test]
    fn test_blockfrost_client_requires_project_id() {
        let result =
            BlockfrostClient::from_config(&config("", Some("http://localhost:3000/api/v0")));
        assert!(matches!(result, Err(SPOClientError::MissingBlockfrostId)));
    }
}
