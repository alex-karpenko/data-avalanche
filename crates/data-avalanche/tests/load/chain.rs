//! The Kafka runs' two pipelines (M21k): `b` writes the source's changes to topics, and the test's
//! reads the topics into Delta, so one run measures the Kafka sink and the Kafka source. Avro
//! through the registry: test-infra's broker keeps its log in memory, and JSON with its schemas
//! would fill it.

use std::time::{Duration, Instant};

use crate::harness::{E2e, KAFKA, Options};

/// The pipeline that writes the topics, named as a [`crate::nodes::SPARES`] is.
pub const UP: &str = "b";

/// [`UP`]'s `state.prefix` under the test's, where [`E2e::assert_chain_unhalted`] reads its halts.
const UP_STATE: &str = "state_up";

const REGISTRY: &str = "encoding: avro, schema_registry: { url: \"http://127.0.0.1:58081\" }";

/// [`UP`], at the product's default flush.
pub fn up() -> String {
    format!(
        r#"  {UP}:
    id: {UP}
@SOURCE(_{UP})@
    tables: {{ include: ['@INCLUDE@'], snapshots: {{ mode: initial }} }}
    state: {{ bucket: @BUCKET@, prefix: @PREFIX@/{UP_STATE} }}
    sink: {{ type: kafka, prefix: @TOPICS@, kafka: {{ brokers: ["{KAFKA}"], security_protocol: plaintext, {REGISTRY} }} }}
"#
    )
}

/// The test's pipeline reading the topics, at the product's defaults but the heartbeat, which
/// paces how soon the topics [`UP`] creates are found.
pub fn source() -> String {
    format!("brokers: [\"{KAFKA}\"], security_protocol: plaintext, heartbeat: 5s, {REGISTRY}")
}

pub fn options<'a>(source: &'a str, up: &'a str) -> Options<'a> {
    Options {
        tables: ", snapshots: { mode: initial }",
        defaults: true,
        kafka_source: Some(source),
        pipelines: up,
        ..Options::default()
    }
}

/// The two pipelines: the reader (the test's), and the writer.
pub fn pipelines(e: &E2e) -> [String; 2] {
    [e.test.clone(), UP.to_owned()]
}

/// Waits until both pipelines finished their snapshots of `tables`, each up to `within`:
/// [`crate::snapshotted`] sees only the reader's, and [`UP`] may still be copying.
pub async fn snapshotted(e: &E2e, tables: &[String], within: Duration) {
    let until = Instant::now() + within;
    for t in tables {
        while e
            .snapshot_in(UP_STATE, t)
            .await
            .is_none_or(|s| s.completed_at.is_none())
        {
            assert!(
                Instant::now() < until,
                "{UP}'s snapshot of {t} within {within:?}"
            );
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
    crate::snapshotted(e, tables, within).await;
}
