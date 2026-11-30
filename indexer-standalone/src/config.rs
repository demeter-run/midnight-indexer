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

use chain_indexer::{application as chain_app, infra::subxt_node};
use indexer_api::{application as api_app, infra::api};
use indexer_common::{domain::NetworkId, infra::pool, telemetry};
use secrecy::SecretString;
use serde::Deserialize;
use spo_indexer::{
    application::{self as spo_app, StakeRefreshConfig},
    infra::spo_client::{self, HttpPoolConfig},
};
use std::{
    num::{NonZeroU32, NonZeroUsize},
    time::Duration,
};
use wallet_indexer::application as wallet_app;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    /// Stack size of each Tokio thread and of each decode thread.
    #[serde(with = "byte_unit_serde")]
    pub thread_stack_size: u64,

    /// Cap for the Tokio blocking pool. `None` uses
    /// [`DEFAULT_MAX_BLOCKING_THREADS`](indexer_api::infra::api::ledger_query_limit::DEFAULT_MAX_BLOCKING_THREADS)
    /// rather than tokio's default of 512, which at `thread_stack_size` would be gigabytes of
    /// thread stacks. A ledger walk occupies one of these threads for its whole duration.
    #[serde(default)]
    pub max_blocking_threads: Option<NonZeroUsize>,

    /// Maximum concurrent ledger-DB-backed GraphQL queries (issue #595). `None` defaults to half
    /// of the ledger DB's connection pool less `contract_state_cache.max_concurrent_loads`; for
    /// standalone's SQLite that is one connection, hence one permit. Must stay below
    /// `max_blocking_threads`, or ledger queries can still exhaust the blocking pool and wedge the
    /// runtime.
    #[serde(default)]
    pub ledger_query_concurrency: Option<NonZeroUsize>,

    #[serde(rename = "application")]
    pub application_config: ApplicationConfig,

    #[serde(rename = "spo", default)]
    pub spo_config: SpoApplicationConfig,

    #[serde(rename = "infra")]
    pub infra_config: InfraConfig,

    #[serde(rename = "telemetry")]
    pub telemetry_config: telemetry::Config,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ApplicationConfig {
    pub network_id: NetworkId,
    pub caught_up_max_distance: u32,
    pub caught_up_leeway: u32,
    #[serde(with = "humantime_serde", default = "gc_bound_default")]
    pub gc_bound: Duration,
    #[serde(default = "gc_interval_default")]
    pub gc_interval: NonZeroU32,
    #[serde(default = "gc_catch_up_interval_default")]
    pub gc_catch_up_interval: NonZeroU32,
    #[serde(default)]
    pub arena_metrics_interval: u32,
    #[serde(default = "ledger_state_retention_default")]
    pub ledger_state_retention: NonZeroUsize,
    #[serde(default = "chain_app::default_decode_cpu_threads")]
    pub decode_cpu_threads: NonZeroUsize,
    #[serde(with = "humantime_serde")]
    pub active_wallets_query_delay: Duration,
    #[serde(with = "humantime_serde")]
    pub active_wallets_ttl: Duration,
    pub transaction_batch_size: NonZeroUsize,
    #[serde(default = "concurrency_limit_default")]
    pub concurrency_limit: NonZeroUsize,
}

fn gc_bound_default() -> Duration {
    Duration::from_millis(200)
}

fn gc_interval_default() -> NonZeroU32 {
    NonZeroU32::new(25).expect("25 is not zero")
}

fn gc_catch_up_interval_default() -> NonZeroU32 {
    NonZeroU32::new(500).expect("500 is not zero")
}

fn ledger_state_retention_default() -> NonZeroUsize {
    NonZeroUsize::new(1000).expect("1000 is not zero")
}

#[derive(Debug, Clone, Deserialize)]
pub struct SpoApplicationConfig {
    #[serde(default = "spo_interval_default")]
    pub interval: u32,
    #[serde(default = "spo_stake_refresh_default")]
    pub stake_refresh: StakeRefreshConfig,
}

impl Default for SpoApplicationConfig {
    fn default() -> Self {
        Self {
            interval: spo_interval_default(),
            stake_refresh: spo_stake_refresh_default(),
        }
    }
}

impl From<ApplicationConfig> for chain_app::Config {
    fn from(config: ApplicationConfig) -> Self {
        let ApplicationConfig {
            network_id,
            caught_up_max_distance,
            caught_up_leeway,
            gc_bound,
            gc_interval,
            gc_catch_up_interval,
            arena_metrics_interval,
            ledger_state_retention,
            decode_cpu_threads,
            ..
        } = config;

        Self {
            network_id,
            caught_up_max_distance,
            caught_up_leeway,
            gc_bound,
            gc_interval,
            gc_catch_up_interval,
            arena_metrics_interval,
            ledger_state_retention,
            decode_cpu_threads,
        }
    }
}

impl From<ApplicationConfig> for api_app::Config {
    fn from(config: ApplicationConfig) -> Self {
        Self {
            network_id: config.network_id,
        }
    }
}

impl From<ApplicationConfig> for wallet_app::Config {
    fn from(config: ApplicationConfig) -> Self {
        let ApplicationConfig {
            active_wallets_query_delay,
            active_wallets_ttl,
            transaction_batch_size,
            concurrency_limit,
            ..
        } = config;

        Self {
            active_wallets_query_delay,
            active_wallets_ttl,
            transaction_batch_size,
            concurrency_limit,
        }
    }
}

impl From<SpoApplicationConfig> for spo_app::Config {
    fn from(config: SpoApplicationConfig) -> Self {
        Self {
            interval: config.interval,
            stake_refresh: config.stake_refresh,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct InfraConfig {
    pub run_migrations: bool,

    #[serde(rename = "storage")]
    pub storage_config: pool::sqlite::Config,

    #[serde(rename = "ledger_db")]
    pub ledger_db_config: indexer_common::infra::ledger_db::Config,

    #[serde(rename = "node")]
    pub node_config: subxt_node::Config,

    #[serde(rename = "spo_node")]
    pub spo_node_config: SpoNodeConfig,

    #[serde(rename = "api")]
    pub api_config: api::Config,

    pub secret: SecretString,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SpoNodeConfig {
    pub url: String,
    #[serde(alias = "blockfrostId")]
    pub blockfrost_id: SecretString,
    #[serde(default, alias = "blockfrostBaseUrl")]
    pub blockfrost_base_url: Option<String>,
    #[serde(with = "humantime_serde")]
    pub reconnect_max_delay: Duration,
    pub reconnect_max_attempts: usize,
    #[serde(default)]
    pub http_pool: HttpPoolConfig,
}

impl From<SpoNodeConfig> for spo_client::Config {
    fn from(config: SpoNodeConfig) -> Self {
        Self {
            url: config.url,
            blockfrost_id: config.blockfrost_id,
            blockfrost_base_url: config.blockfrost_base_url,
            reconnect_max_delay: config.reconnect_max_delay,
            reconnect_max_attempts: config.reconnect_max_attempts,
            http_pool: config.http_pool,
        }
    }
}

fn concurrency_limit_default() -> NonZeroUsize {
    NonZeroUsize::MIN
}

fn spo_interval_default() -> u32 {
    5000
}

fn spo_stake_refresh_default() -> StakeRefreshConfig {
    StakeRefreshConfig {
        period_secs: 900,
        page_size: 100,
        max_rps: 2,
    }
}

#[cfg(test)]
mod tests {
    use super::{Config, SpoNodeConfig};
    use figment::{
        Figment,
        providers::{Format, Serialized, Yaml},
    };
    use secrecy::{ExposeSecret, SecretString};
    use spo_indexer::infra::spo_client::{self, HttpPoolConfig};
    use std::time::Duration;

    #[test]
    fn test_spo_node_config_keeps_blockfrost_settings() {
        let config = spo_client::Config::from(SpoNodeConfig {
            url: "ws://localhost:9944".to_owned(),
            blockfrost_id: SecretString::from("mainnetABC"),
            blockfrost_base_url: Some("http://localhost:3000/api/v0".to_owned()),
            reconnect_max_delay: Duration::from_secs(1),
            reconnect_max_attempts: 3,
            http_pool: HttpPoolConfig::default(),
        });

        assert_eq!(config.blockfrost_id.expose_secret(), "mainnetABC");
        assert_eq!(
            config.blockfrost_base_url.as_deref(),
            Some("http://localhost:3000/api/v0")
        );
    }

    /// The infra config is logged on startup through its `Debug` output.
    #[test]
    fn test_spo_node_config_debug_redacts_blockfrost_id() {
        for field in ["blockfrost_id", "blockfrostId"] {
            let config = Figment::new()
                .merge(Serialized::default("url", "ws://localhost:9944"))
                .merge(Serialized::default(field, "mainnetABC"))
                .merge(Serialized::default("reconnect_max_delay", "1s"))
                .merge(Serialized::default("reconnect_max_attempts", 3))
                .extract::<SpoNodeConfig>()
                .expect("SPO node config is valid");

            assert_eq!(config.blockfrost_id.expose_secret(), "mainnetABC");
            assert!(!format!("{config:?}").contains("mainnetABC"));
            assert!(!format!("{config:#?}").contains("mainnetABC"));
        }
    }

    /// The configuration shipped in the image switches the wallet operations off.
    #[test]
    fn test_shipped_config_disables_wallet_operations() {
        let config = Figment::new()
            .merge(Yaml::file_exact(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/config.yaml"
            )))
            // The secrets the shipped file leaves to the environment.
            .merge(Serialized::default("infra.secret", "placeholder"))
            .merge(Serialized::default(
                "infra.spo_node.blockfrost_id",
                "placeholder",
            ))
            .extract::<Config>()
            .expect("shipped config is valid");

        assert!(!config.infra_config.api_config.wallet_operations);
    }
}
