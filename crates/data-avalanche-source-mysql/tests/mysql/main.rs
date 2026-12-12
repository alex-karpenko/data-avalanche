//! The MySQL and MariaDB source against a live server (`test-infra/compose.yaml`): the target is
//! `DATA_AVALANCHE_MYSQL` — `mysql-97` (default), `mysql-97-nogtid`, `mariadb-123` and
//! `mariadb-123-binlog` on every change; `mysql-84`, `mysql-84-nogtid`, `mariadb-118`,
//! `mariadb-118-binlog`, `mariadb-114` and `mariadb-1011` weekly. Each test
//! returns at once without `DATA_AVALANCHE_IT`.

mod common;
mod position;
mod preflight;
mod resolve;
mod roundtrip;
mod schema;
mod snapshot;
mod start;
mod stream;
mod tls;
mod values;
