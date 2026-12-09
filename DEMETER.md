# The `demeter-4.4` branch

This branch tracks the upstream release tag **`v4.4.101`** of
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
  redirects, so the key is sent to the configured host only.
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
- **Workflows.** Upstream's workflows are removed: they target upstream's
  registries and runners. `.github/workflows/fork-image.yaml` builds
  `indexer-standalone` for linux/amd64 and linux/arm64 and, on a push to this
  branch, publishes `ghcr.io/demeter-run/midnight-indexer:<short sha>`. On a
  pull request it builds without pushing and runs the `indexer-api`,
  `spo-indexer` and `indexer-standalone` tests.

## Moving to a new upstream tag

1. Fetch the tag: `git fetch https://github.com/midnightntwrk/midnight-indexer.git tag vX.Y.Z`.
2. List the carried commits: `git log --oneline --no-merges v4.4.101..demeter-4.4`.
3. Replay them on a new branch from the tag:
   `git switch -c demeter-X.Y-next vX.Y.Z`, then
   `git cherry-pick $(git rev-list --reverse --no-merges v4.4.101..demeter-4.4)`.
   Skip the cherry-pick of #1688 if upstream has merged it; delete any
   workflow file the new tag adds, keeping `fork-image.yaml`.
4. In `fork-image.yaml`, set `RUST_VERSION` from the tag's
   `rust-toolchain.toml`, and `CARGO_AUDITABLE_VERSION` and
   `CARGO_CHEF_VERSION` from the tag's `build-indexer-images.yaml`.
5. Update the tag named at the top of this file, run
   `cargo test -p indexer-api -p spo-indexer -p indexer-standalone --features standalone`, and
   open a pull request
   from the new branch for review.
