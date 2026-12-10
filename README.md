# docklet-ext-sqlite

SQLite driver for [Docklet](../docklet-app), implementing `DatabaseDriver` from
`docklet-driver-api`.

| | |
|---|---|
| Status | Phase 1 skeleton: every operation returns `DatabaseError::Unsupported`; no real connections |
| docklet-driver-api | `0.1` (path dependency until published) |
| Target database versions | SQLite 3.x local files |
| macOS architectures | arm64, x86_64 (pure Rust, no native client yet) |



## Develop

```sh
cargo check
cargo test
```

This crate does not depend on Native Shell or any UI. Passwords arrive as
`docklet_driver_api::Secret` from the app's keychain layer and must never be logged.
