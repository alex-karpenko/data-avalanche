//! The Kafka runs' two pipelines (M21k): `b` writes the source's changes to topics, and the test's
//! reads the topics into Delta, so one run measures the Kafka sink and the Kafka source. Avro
//! through the registry: test-infra's broker keeps its log in memory, and JSON with its schemas
//! would fill it.

use crate::harness::{E2e, KAFKA, Options};

/// The pipeline that writes the topics, named as a [`crate::nodes::SPARES`] is.
pub const UP: &str = "b";

const REGISTRY: &str = "encoding: avro, schema_registry: { url: \"http://127.0.0.1:58081\" }";

/// [`UP`], at the product's default flush. Its state is where
/// [`E2e::assert_chain_unhalted`] reads the writer's halts.
pub fn up() -> String {
    format!(
        r#"  {UP}:
    id: {UP}
@SOURCE(_{UP})@
    tables: {{ include: ['@INCLUDE@'], snapshots: {{ mode: initial }} }}
    state: {{ bucket: @BUCKET@, prefix: @PREFIX@/state_up }}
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
