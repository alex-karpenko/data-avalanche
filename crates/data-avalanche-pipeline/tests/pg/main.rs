//! The pipeline worker against a live PostgreSQL (`test-infra/compose.yaml`): `postgres-19` on
//! every change, PostgreSQL 15–18 weekly (`DATA_AVALANCHE_PG_PORT`). The sink and the state
//! documents are in memory. Each test returns at once without `DATA_AVALANCHE_IT`.

mod common;
mod pause;
mod recovery;
mod schema;
mod snapshot;
mod stream;
