//! The scenarios on object storage: RustFS and Azurite from `test-infra/compose.yaml`, and the
//! real GCS bucket, each under a unique prefix deleted afterwards. Gated like every integration
//! test (`DATA_AVALANCHE_IT`, GCS also by `DATA_AVALANCHE_SKIP_GCS`). An in-memory run needs no
//! gate.

use std::sync::Arc;

use data_avalanche_testkit::{
    delete_prefix, install_crypto_provider, require_gcs, require_it, stores, unique_prefix,
};
use object_store::ObjectStore;
use object_store::memory::InMemory;

use crate::scenarios;

async fn run_all(store: &Arc<dyn ObjectStore>, prefix: &str) {
    scenarios::append_replay_fence_evolve(store, &format!("{prefix}/append")).await;
    scenarios::multipart_and_escaped_names(store, &format!("{prefix}/multipart")).await;
}

#[tokio::test]
async fn scenarios_in_memory() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    run_all(&store, "lake").await;
}

#[tokio::test]
async fn scenarios_on_rustfs() {
    require_it!();
    install_crypto_provider();
    let prefix = unique_prefix("sink-object");
    let store = stores::rustfs();
    run_all(&store, &prefix).await;
    delete_prefix(store.as_ref(), &prefix).await;
}

#[tokio::test]
async fn scenarios_on_azurite() {
    require_it!();
    install_crypto_provider();
    let prefix = unique_prefix("sink-object");
    let store = stores::azurite();
    run_all(&store, &prefix).await;
    delete_prefix(store.as_ref(), &prefix).await;
}

#[tokio::test]
async fn scenarios_on_real_gcs() {
    require_gcs!();
    install_crypto_provider();
    let prefix = unique_prefix("sink-object");
    let store = stores::gcs();
    run_all(&store, &prefix).await;
    delete_prefix(store.as_ref(), &prefix).await;
}
