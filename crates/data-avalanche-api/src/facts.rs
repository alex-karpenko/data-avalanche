//! What a pipeline's config says of its source and its sink (Admin_Console §4): the facts the
//! console's Source and Sink panels show beside the live figures. Read from the resolved config,
//! so any node answers them, with no I/O. No credentials: a SASL or registry password, a TLS key
//! and the client's free-form `properties` are left out.

use data_avalanche_config::{Cloud, Pipeline, SinkType, SourceType, StateLocation};
use data_avalanche_core::kafka_transactional_id;
use data_avalanche_storage::{colocated_state, explicit_state, join};
use serde_json::{Value, json};

/// The URL scheme of the cloud's object store, as the sinks' locations name it.
fn scheme(cloud: Cloud) -> &'static str {
    match cloud {
        Cloud::Aws => "s3",
        Cloud::Google => "gs",
        Cloud::Azure => "az",
    }
}

/// A URL for the console: its scheme, host, port and path. Userinfo, a query and a fragment can
/// carry credentials, so none of them is shown; an address that can't be parsed is shown up to
/// its first `@`, `?` or `#`.
pub(crate) fn shown_url(raw: &str) -> String {
    match reqwest::Url::parse(raw) {
        Ok(url) => match url.host_str() {
            Some(host) => {
                let port = url.port().map(|p| format!(":{p}")).unwrap_or_default();
                format!("{}://{host}{port}{}", url.scheme(), url.path())
            }
            None => format!("{}:", url.scheme()),
        },
        Err(_) => raw
            .split(['@', '?', '#'])
            .next()
            .unwrap_or_default()
            .to_owned(),
    }
}

/// Where the pipeline's state lives (config §9.6), by the storage crate's paths, as the worker
/// opens it.
pub(crate) fn state_location(cloud: Cloud, p: &Pipeline) -> String {
    let at = match &p.state {
        StateLocation::CoLocated => colocated_state(p.sink.store_bucket(), &p.sink.prefix),
        StateLocation::Explicit {
            bucket,
            parent_prefix,
            prefix,
        } => explicit_state(bucket, parent_prefix.as_deref(), prefix),
    };
    format!("{}://{}/", scheme(cloud), join(&[&at.bucket, &at.root]))
}

/// The sink's facts, by its type, and the state's location.
pub(crate) fn sink(cloud: Cloud, p: &Pipeline) -> Value {
    let s = &p.sink;
    let location = s
        .bucket
        .as_deref()
        .map(|b| format!("{}://{}/", scheme(cloud), join(&[b, &s.prefix])));
    let mut v = match s.kind {
        SinkType::Delta => json!({
            "location": location,
            "checkpoint_interval": s.delta.as_ref().map(|d| d.checkpoint_interval),
            "partitioned": p.tables.partitioning.keys().collect::<Vec<_>>(),
        }),
        SinkType::ObjectStore => json!({
            "location": location,
            "encoding": s.object_store.as_ref().map(|o| o.encoding.as_str()),
            "compression": s.object_store.as_ref().map(|o| o.compression.as_str()),
            "layout": "<schema>/<table>/dt=<day>/part-<sequence>-e<epoch>.<ext>",
            "marker": "<schema>/<table>/_data_avalanche/marker",
        }),
        SinkType::Kafka => match &s.kafka {
            Some(k) => json!({
                "brokers": k.client.brokers.iter().map(ToString::to_string).collect::<Vec<_>>(),
                "security_protocol": k.client.security_protocol.as_str(),
                "sasl_mechanism": k.client.sasl.as_ref().map(|a| a.mechanism.as_str()),
                "topic": k.topic,
                "markers_topic": k.markers_topic.clone().unwrap_or_else(|| {
                    format!("{}.{}", s.prefix, data_avalanche_core::KAFKA_MARKERS_SUFFIX)
                }),
                "transactional_id": kafka_transactional_id(&p.id),
                "encoding": k.encoding.as_str(),
                "schemas": k.schemas,
                "compression": k.compression.as_str(),
                "tombstones": k.tombstones,
                "max_message_bytes": k.max_message_bytes,
                "create_topics": k.create_topics,
                "partitions": k.partitions,
                "replication_factor": k.replication_factor,
                "registry": k.schema_registry.as_ref().map(|r| json!({
                    "url": shown_url(&r.url),
                    "subject_strategy": r.subject_strategy.as_str(),
                })),
            }),
            None => json!({}),
        },
        SinkType::Iceberg => json!({ "location": location }),
    };
    v["state"] = json!(state_location(cloud, p));
    v
}

/// The source's facts from its config block: a Kafka source's cluster and topics, PostgreSQL's
/// publication and slot, MySQL's replication. The live detail (`/live`) adds the server's side.
pub(crate) fn source(p: &Pipeline) -> Value {
    let s = &p.source;
    match s.kind {
        SourceType::Kafka => match &s.kafka {
            Some(k) => json!({
                "brokers": k.client.brokers.iter().map(ToString::to_string).collect::<Vec<_>>(),
                "security_protocol": k.client.security_protocol.as_str(),
                "sasl_mechanism": k.client.sasl.as_ref().map(|a| a.mechanism.as_str()),
                "topic": k.topic,
                "prefix": k.prefix,
                "group": k.commit_offsets.then(|| k.group_id.clone()),
                "envelope": k.envelope.as_str(),
                "encoding": k.encoding.as_str(),
                "offset_reset_action": k.offset_reset_action.as_str(),
                "registry": k.schema_registry.as_ref().map(|r| json!({
                    "url": shown_url(&r.url),
                    "subject_strategy": r.subject_strategy.as_str(),
                })),
            }),
            None => json!({}),
        },
        SourceType::Postgres => json!({
            "publication": s.postgres.as_ref().map(|g| g.publication.clone()),
            "slot": s.postgres.as_ref().map(|g| g.slot.clone()),
            "ssl_mode": s.ssl_mode.as_str(),
        }),
        SourceType::Mysql => json!({
            "replication_type": s.mysql.as_ref().map(|m| m.replication_type.as_str()),
            "server_id": s.mysql.as_ref().map(|m| m.server_id),
            "ssl_mode": s.ssl_mode.as_str(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pipeline `p` on Google with `sink` and `source`; `state` is the pipeline's own state block.
    fn pipeline(sink: &str, source: &str, state: &str) -> (Cloud, Pipeline) {
        pipeline_of(sink, source, state, "{ include: [\"public.*\"] }")
    }

    fn pipeline_of(sink: &str, source: &str, state: &str, tables: &str) -> (Cloud, Pipeline) {
        let yaml = format!(
            "config_version: 1\nglobals: {{ cloud: google, state: {{ bucket: cluster }} }}\npipelines:\n  p:\n    id: p\n    source: {source}\n    tables: {tables}\n    sink: {sink}\n{state}"
        );
        let c = data_avalanche_config::load_str(
            &yaml,
            &std::collections::BTreeMap::new(),
            &data_avalanche_config::FingerprintKey::from_bytes([1; 32]),
        )
        .unwrap_or_else(|r| panic!("{r:?}"))
        .config;
        (c.globals.cloud, c.pipelines["p"].clone())
    }

    const PG: &str = "{ host: h, db: shop, user: u, password: pw, postgres: { publication: pub1, slot: slot1 } }";

    #[test]
    fn a_delta_sink_s_facts_are_its_root_and_its_co_located_state() {
        let (cloud, p) = pipeline("{ type: delta, bucket: lake, prefix: cdc/shop }", PG, "");
        let v = sink(cloud, &p);
        assert_eq!(v["location"], "gs://lake/cdc/shop/");
        assert_eq!(v["checkpoint_interval"], 10);
        assert_eq!(v["state"], "gs://lake/cdc/shop/.pipeline-state/");
        assert_eq!(v["partitioned"], json!([]));
        let s = source(&p);
        assert_eq!(s["publication"], "pub1");
        assert_eq!(s["slot"], "slot1");
        // The tables with a partitioning entry.
        let (_, p) = pipeline_of(
            "{ type: delta, bucket: lake }",
            PG,
            "",
            "{ include: [\"public.*\"], partitioning: { public.orders: [ { column: region, transform: identity } ], public.items: [ { column: sku, transform: identity } ] } }",
        );
        assert_eq!(
            sink(cloud, &p)["partitioned"],
            json!(["public.items", "public.orders"])
        );
    }

    /// The state's location is the one the worker opens (the storage crate's paths), and the
    /// transactional id the Kafka sink's.
    #[test]
    fn the_state_and_the_transactional_id_are_the_worker_s() {
        let (cloud, p) = pipeline(
            "{ type: delta, bucket: lake, prefix: /cdc/ }",
            PG,
            "    state: { bucket: app-state, prefix: /da/p/ }\n",
        );
        let at = explicit_state("app-state", None, "/da/p/");
        assert_eq!(
            state_location(cloud, &p),
            format!("gs://{}/{}/", at.bucket, at.root)
        );
        assert_eq!(state_location(cloud, &p), "gs://app-state/da/p/");
        let (cloud, p) = pipeline("{ type: delta, bucket: lake, prefix: /cdc/ }", PG, "");
        let at = colocated_state("lake", "/cdc/");
        assert_eq!(
            state_location(cloud, &p),
            format!("gs://{}/{}/", at.bucket, at.root)
        );
        assert_eq!(kafka_transactional_id("p"), "data-avalanche-p");
    }

    #[test]
    fn an_object_sink_s_facts_name_its_encoding_and_layout() {
        let (cloud, p) = pipeline(
            "{ type: object_store, write_mode: changelog, bucket: lake, prefix: cdc, object_store: { encoding: jsonl, compression: zstd } }",
            PG,
            "    state: { bucket: app-state, prefix: da }\n",
        );
        let v = sink(cloud, &p);
        assert_eq!(v["location"], "gs://lake/cdc/");
        assert_eq!(v["encoding"], "jsonl");
        assert_eq!(v["compression"], "zstd");
        assert_eq!(
            v["layout"],
            "<schema>/<table>/dt=<day>/part-<sequence>-e<epoch>.<ext>"
        );
        assert_eq!(v["marker"], "<schema>/<table>/_data_avalanche/marker");
        assert_eq!(v["state"], "gs://app-state/da/");
    }

    #[test]
    fn a_kafka_sink_s_facts_hold_no_credentials() {
        let (cloud, p) = pipeline(
            "{ type: kafka, write_mode: changelog, prefix: shop, kafka: { brokers: [\"k1:9092\", \"k2:9092\"], security_protocol: sasl_ssl, sasl: { mechanism: scram-sha-512, user: su, password: sasl-secret }, encoding: avro, schema_registry: { url: \"https://registry:8081/x\", user: ru, password: reg-secret } } }",
            PG,
            "    state: { bucket: app-state }\n",
        );
        let v = sink(cloud, &p);
        assert_eq!(v["brokers"], json!(["k1:9092", "k2:9092"]));
        assert_eq!(v["sasl_mechanism"], "scram-sha-512");
        assert_eq!(v["markers_topic"], "shop._data_avalanche_markers");
        assert_eq!(v["transactional_id"], "data-avalanche-p");
        assert_eq!(v["registry"]["url"], "https://registry:8081/x");
        assert_eq!(v["registry"]["subject_strategy"], "topic");
        assert!(v.get("location").is_none());
        let text = v.to_string();
        for (index, needle) in ["sasl-secret", "reg-secret", "\"su\"", "\"ru\""]
            .iter()
            .enumerate()
        {
            assert!(
                !text.contains(needle),
                "a credential (needle {index}) reached the facts"
            );
        }
    }

    #[test]
    fn a_kafka_source_s_facts_name_its_group_only_when_it_commits() {
        let src = |commit: bool| {
            format!(
                "{{ type: kafka, kafka: {{ brokers: [\"k1:9092\"], security_protocol: plaintext, prefix: shop, commit_offsets: {commit} }} }}"
            )
        };
        let (_, p) = pipeline("{ type: delta, bucket: lake }", &src(true), "");
        let s = source(&p);
        assert_eq!(s["brokers"], json!(["k1:9092"]));
        assert_eq!(s["group"], "data-avalanche.p");
        assert_eq!(s["envelope"], "debezium");
        let (_, p) = pipeline("{ type: delta, bucket: lake }", &src(false), "");
        assert_eq!(source(&p)["group"], Value::Null);
    }

    #[test]
    fn a_url_is_shown_without_userinfo_query_or_fragment() {
        assert_eq!(shown_url("http://a:b@h:1/p?q=1#f"), "http://h:1/p");
        assert_eq!(shown_url("not a url@secret"), "not a url");
        assert_eq!(
            shown_url("mailto:x@y"),
            "mailto:",
            "no host: the scheme alone"
        );
    }
}
