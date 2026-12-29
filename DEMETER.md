# The `demeter-4.4` branch

This branch tracks the upstream release tag **`v4.4.200-rc.1`** of
`midnightntwrk/midnight-indexer` and carries a small set of changes on top of it.

## Carried changes

- **Configurable Blockfrost base URL**, from upstream pull request
  [#1688](https://github.com/midnightntwrk/midnight-indexer/pull/1688)
  (commit `5ba57c4`, cherry-picked with its original author). The SPO
  component can call any Blockfrost-compatible API: set
  `APP__INFRA__NODE__BLOCKFROST_BASE_URL` for `spo-indexer`, or
  `APP__INFRA__SPO_NODE__BLOCKFROST_BASE_URL` for `indexer-standalone`. Unset,
  the URL is derived from the Blockfrost key's prefix, as upstream does.
  Follow-up commits add tests covering both Blockfrost calls and the setting's
  path from configuration to the clients, and stop the clients from following
  redirects, so the key is sent to the configured host only. A request gives up
  after `http_pool.request_timeout` (10 seconds by default), and
  `indexer-standalone` redacts the key in the configuration it logs on startup.
- **Switch for the wallet operations.** `APP__INFRA__API__WALLET_OPERATIONS`
  (`infra.api.wallet_operations`) turns off `connect`, `disconnect` and
  `shieldedTransactions`, the only operations that take a viewing key, for an
  endpoint that should hold none. Absent, it defaults to `true`, upstream's
  behaviour; this branch's `indexer-standalone/config.yaml` sets it to `false`.
  When `false`, an operation selecting one of them at its root, through aliases
  and fragments, is refused before validation with one error whose
  `extensions.code` is `OPERATION_DISABLED` (HTTP status 200; over GraphQL
  WebSockets an `error` message for the operation's id, the connection staying
  open), the three resolvers refuse as well, and `indexer-standalone` does not
  start its wallet indexer. No upstream pull request exists for it yet.
- **Node 2.1.300.** Upstream's tag supports nodes up to 2.1.101. This branch
  moves the 2.1 line of `NODE_VERSIONS` to 2.1.300, whose runtime
  (`spec_version` 2001300) adds the `Midnight.set_max_transaction_nodes` call;
  `runtimes/v2_1_300.rs` replaces `v2_1_100.rs` and decodes runtimes 2001100 and
  2001300. Blocks of 2001000, the runtime of the 2.1.0 pre-releases, go to it
  too, but one with a cNIGHT system transaction event does not decode, as with
  `v2_1_100.rs` before.
  The ledger crates move to the versions that node builds with:
  `midnight-storage-core` 1.2.5, `midnight-ledger-v9` 1.0.2,
  `midnight-storage` 3.1.0 and `midnight-transient-crypto` 2.2.1 and 3.1.1. The
  ledger DB reads its stored nodes with `OnDiskObject::deserialize_stored`, as
  storage-core asks of a database from 1.2.5 on. Drop all of this once
  upstream's final 4.4.200 is merged, if it supports this node.
- **Batched block sourcing**, upstream pull request
  [#1640](https://github.com/midnightntwrk/midnight-indexer/pull/1640) (commit
  `9e3fc8f2`, cherry-picked with its original author). The chain indexer fetches
  blocks in batches, ahead of indexing, and decodes them on other threads; see
  "Block sourcing" in `docs/architecture.md`. It reads the node through the
  `archive_v1_*`, `chainHead_v1_*` and `chainSpec_v1_*` methods, and
  `rpc_methods` at startup, so a gateway must let all of them through. The
  `archive_v1_*` ones need a node running with `--state-pruning archive`; the
  indexer refuses to start without them.
  The chain indexer itself waits out a node outage, but `indexer-standalone`
  can still exit in one: its SPO component gives up after
  `infra.spo_node.reconnect_max_attempts` tries, and the process ends at its
  next query. Keep a restart policy. `/ready` and `indexer_caught_up` change
  only when a block is indexed, so both stay as they were during an outage:
  watch `indexer_node_connected` and `indexer_node_unreachable_seconds`.
  Follow-up commits, to drop with it, fix what its review found: heights when
  the node reports a finalized block twice, batches the node refuses for the
  size of their reply, and the logs and metrics of an outage.
  The commit sits on upstream's support for node 3.0, which this branch does not
  have: `runtimes/v3_0_0.rs` and the tests recorded on that runtime are left
  out, and `runtimes/v2_1_300.rs` takes the form the commit gives the other
  runtime modules. The BABE code it brings is kept as it is, though no runtime
  supported here reaches it. Drop this change once an upstream tag has the
  commit.
- **Indexed transaction identifier lookups**, upstream pull request
  [#1779](https://github.com/midnightntwrk/midnight-indexer/pull/1779) (commit
  `6b8a4dd6`, cherry-picked with its original author). Replaces the correlated
  `EXISTS` in SQLite's `get_transactions_by_identifier` with
  `transactions.id IN (SELECT transaction_id FROM transaction_identifiers WHERE identifier = $1)`
  so lookups use `transaction_identifiers_identifier_idx` instead of scanning
  `transactions`. A follow-up commit updates SQLite's
  `get_contract_action_by_address_and_transaction_identifier` with a
  `CROSS JOIN` from `transaction_identifiers` so it starts from
  `transaction_identifiers_identifier_idx` instead of scanning every action for
  a contract address. Drop the upstream commit once an upstream tag includes it,
  and drop the follow-up once upstream fixes the sibling query as well.
- **Workflows.** Upstream's workflows are removed: they target upstream's
  registries and runners. `.github/workflows/fork-image.yaml` builds
  `indexer-standalone` for linux/amd64 and linux/arm64 and, on a push to this
  branch, publishes `ghcr.io/demeter-run/midnight-indexer:<short sha>`. On a
  pull request it builds without pushing and runs the tests of every crate the
  image is built from.

## Moving to a new upstream tag

Merge the tag; don't replay the carried commits on top of it. The branch keeps
its history, and the next merge starts from this one.

1. Fetch the tag: `git fetch https://github.com/midnightntwrk/midnight-indexer.git tag vX.Y.Z`.
2. On a new branch from `demeter-4.4`, run `git merge --no-ff vX.Y.Z`. To see
   what the branch carries over the tag it tracks today, run
   `git diff v4.4.200-rc.1...demeter-4.4`.
3. Resolve the conflicts:
   - Keep every upstream workflow deleted, including any the tag adds:
     `.github/workflows` holds `fork-image.yaml` only.
   - Keep `wallet_operations: false` in `indexer-standalone/config.yaml`.
   - Where upstream now does what a carried change does, take upstream's side
     and remove the change from the list above.
4. Compare the ledger crates in `Cargo.toml` with the `Cargo.lock` of the node
   release to support: they have to match, or the state the indexer derives can
   differ from the node's. A node upstream doesn't support yet is added by
   `docs/updating-node-version.md`.
5. In `fork-image.yaml`, set `RUST_VERSION` from the tag's
   `rust-toolchain.toml`, `CARGO_AUDITABLE_VERSION` and `CARGO_CHEF_VERSION`
   from the tag's `build-indexer-images.yaml`, and pass any build argument
   `indexer-standalone/Dockerfile` newly requires.
6. Update the tag named at the top of this file and in step 2, then run:

   ```bash
   cargo nextest run --features standalone -p indexer-common -p chain-indexer \
     -p indexer-api -p spo-indexer -p wallet-indexer -p indexer-standalone
   ```

   Use nextest: the ledger DB tests need a process each.
7. Run the end-to-end suites, which need Docker and which `fork-image.yaml`
   does not run. `native_e2e` and `hardfork` compare the state the ledger crates
   derive with a real node's, block by block, which the suites of step 6 don't.
   `finality_e2e` and `rpc_batch_e2e` check what block sourcing relies on in the
   node: how it reports finality, and that it answers a batch in order. Set
   `APP__INFRA__SECRET` first, as the README says, and pull the node and toolkit
   images, or the time limit of nextest can end the second suite:

   ```bash
   cargo build --features standalone -p indexer-standalone
   cargo nextest run --features standalone -p indexer-tests --test native_e2e
   cargo build --release --features standalone -p indexer-standalone
   cargo nextest run --features standalone -p indexer-tests --run-ignored all hardfork
   cargo nextest run --features standalone -p indexer-tests --run-ignored all \
     --test finality_e2e --test rpc_batch_e2e
   ```

   All use short development chains. For a live network, `docs/testing.md`
   ("Rolling out the per-block `StateKey` guard") asks for the sync suite before
   an image is released, and merging to this branch releases one.
8. Check that a database written by the image in use resumes on the new one,
   and open a pull request against `demeter-4.4`. Merge it with a merge commit,
   not a squash, which would lose the link to the tag.
