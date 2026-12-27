//! The slice-1 E2E suite (roadmap §5.3): the `data-avalanche` binary as a process, a source and
//! RustFS from `test-infra/compose.yaml`. The source is PostgreSQL (`DATA_AVALANCHE_PG_PORT`,
//! else 55419, `postgres-19`), or with `DATA_AVALANCHE_E2E_SOURCE=mysql` the MySQL or MariaDB server
//! `DATA_AVALANCHE_MYSQL` names (else `mysql-97`); a scenario of one source only skips itself on
//! the other (Q-M7b-1). Needs the `e2e-hooks` feature and `DATA_AVALANCHE_IT=1`:
//!
//! `cargo test -p data-avalanche --features e2e-hooks --test e2e -- --test-threads=1`

mod api;
mod changelog;
mod cluster;
mod connect;
mod console_app;
mod console_history;
mod console_nodes;
mod console_pipelines;
mod console_sessions;
mod console_stream;
mod crashes;
mod events;
mod failover;
mod files;
mod forwarder;
mod guards;
mod harness;
mod idp;
mod jobs;
mod k3s;
mod kafka;
mod kafka_source;
mod lifecycle;
mod mysql;
mod nodes;
mod observability;
mod proxy;
mod reload;
mod schema;
mod smoke;
mod snapshots;
mod source;
mod store;
mod streaming;
mod toast;
mod topics;
mod types;
