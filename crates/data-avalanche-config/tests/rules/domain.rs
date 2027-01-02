//! §13.3 value domain: enumerations (checked by coercion), ranges, reserved values, v1 rejections.

use serde_json::{Value, json};

use crate::cases::{
    Case, Edit, Expect::*, case, kafka_delta, mysql_delta, pg_delta, pg_iceberg, pg_kafka,
    pg_object,
};

fn catalog(value: Value) -> Value {
    pg_iceberg().set("/pipelines/p/sink/iceberg/catalog", value)
}

fn kafka(key: &str, value: Value) -> Value {
    pg_kafka().set(&format!("/pipelines/p/sink/kafka/{key}"), value)
}

/// The Kafka source's base with `source.kafka.<key>` set.
fn source_kafka(key: &str, value: Value) -> Value {
    kafka_delta().set(&format!("/pipelines/p/source/kafka/{key}"), value)
}

/// Kafka (Debezium's topics of prefix `prefix`) → Kafka, pipeline `p`, a broker in common.
fn kafka_kafka(prefix: &str) -> Value {
    pg_kafka()
        .set(
            "/pipelines/p/source",
            kafka_delta()["pipelines"]["p"]["source"].clone(),
        )
        .set("/pipelines/p/source/kafka/prefix", json!(prefix))
}

/// A Kafka sink writing Avro, its registry at `http://registry:8081`.
fn avro() -> Value {
    kafka("encoding", json!("avro")).set(
        "/pipelines/p/sink/kafka/schema_registry",
        json!({ "url": "http://registry:8081" }),
    )
}

fn protobuf() -> Value {
    avro().set("/pipelines/p/sink/kafka/encoding", json!("protobuf"))
}

fn registry(key: &str, value: Value) -> Value {
    avro().set(
        &format!("/pipelines/p/sink/kafka/schema_registry/{key}"),
        value,
    )
}

pub fn cases() -> Vec<Case> {
    vec![
        // the Kafka source's envelope, encoding and registry (§9.2.3, M21c)
        case("V-148", Error, "a source envelope row", || {
            source_kafka("envelope", json!("row"))
        }),
        case("V-148", Silent, "a source envelope upsert", || {
            source_kafka("envelope", json!("upsert"))
        }),
        case("V-148", Error, "a source encoding thrift", || {
            source_kafka("encoding", json!("thrift"))
        }),
        case("V-156", Error, "a source's avro without a registry", || {
            source_kafka("encoding", json!("avro"))
        }),
        case("V-156", Error, "a source's registry with json", || {
            source_kafka("schema_registry", json!({ "url": "http://registry:8081" }))
        }),
        case(
            "V-156",
            Silent,
            "a source's protobuf with a registry",
            || {
                source_kafka("encoding", json!("protobuf")).set(
                    "/pipelines/p/source/kafka/schema_registry",
                    json!({ "url": "http://registry:8081" }),
                )
            },
        ),
        case(
            "V-157",
            Error,
            "a source's registry url with a user",
            || {
                source_kafka("encoding", json!("avro")).set(
                    "/pipelines/p/source/kafka/schema_registry",
                    json!({ "url": "https://cdc:pw@registry" }),
                )
            },
        ),
        case(
            "V-158",
            Warning,
            "a source's registry credentials over http",
            || {
                source_kafka("encoding", json!("avro")).set(
                    "/pipelines/p/source/kafka/schema_registry",
                    json!({ "url": "http://registry:8081", "user": "cdc", "password": "${PW}" }),
                )
            },
        ),
        // the Kafka sink's registry (§9.4.5, M20d)
        case("V-148", Error, "encoding thrift", || {
            kafka("encoding", json!("thrift"))
        }),
        case("V-148", Silent, "encoding protobuf", protobuf),
        case("V-148", Error, "subject_strategy record_name", || {
            registry("subject_strategy", json!("record_name"))
        }),
        case("V-148", Silent, "subject_strategy topic_record", || {
            registry("subject_strategy", json!("topic_record"))
        }),
        case("V-156", Error, "avro without a registry", || {
            kafka("encoding", json!("avro"))
        }),
        case("V-156", Error, "a registry with the default json", || {
            avro().del("/pipelines/p/sink/kafka/encoding")
        }),
        case("V-156", Error, "a registry with json", || {
            kafka("encoding", json!("json")).set(
                "/pipelines/p/sink/kafka/schema_registry",
                json!({ "url": "http://registry:8081" }),
            )
        }),
        case(
            "V-156",
            Silent,
            "an unknown encoding with a registry",
            || {
                kafka("encoding", json!("thrift")).set(
                    "/pipelines/p/sink/kafka/schema_registry",
                    json!({ "url": "http://registry:8081" }),
                )
            },
        ),
        case("V-156", Silent, "avro with a registry", avro),
        case("V-156", Error, "protobuf without a registry", || {
            kafka("encoding", json!("protobuf"))
        }),
        case("V-156", Silent, "protobuf with a registry", protobuf),
        case("V-157", Error, "a registry without a url", || {
            avro().del("/pipelines/p/sink/kafka/schema_registry/url")
        }),
        case("V-157", Error, "a url that isn't http", || {
            registry("url", json!("registry:8081"))
        }),
        case("V-157", Error, "a url with a user", || {
            registry("url", json!("https://cdc:pw@registry"))
        }),
        case("V-157", Error, "a url with a query", || {
            registry("url", json!("https://registry/?x=1"))
        }),
        case("V-157", Error, "a user without a password", || {
            registry("user", json!("cdc"))
        }),
        case("V-157", Error, "a user pair and a credentials file", || {
            registry("user", json!("cdc"))
                .set(
                    "/pipelines/p/sink/kafka/schema_registry/password",
                    json!("${PW}"),
                )
                .set(
                    "/pipelines/p/sink/kafka/schema_registry/credentials_file",
                    json!("/etc/registry/creds"),
                )
        }),
        case("V-157", Error, "tls with an http url", || {
            registry("tls", json!({ "ca": "/etc/registry/ca.pem" }))
        }),
        case("V-157", Error, "a cert without its key", || {
            registry("url", json!("https://registry")).set(
                "/pipelines/p/sink/kafka/schema_registry/tls",
                json!({ "cert": "/c.pem" }),
            )
        }),
        case("V-157", Error, "a url with surrounding whitespace", || {
            registry("url", json!(" https://registry "))
        }),
        case(
            "V-157",
            Error,
            "a tls with http and a cert without its key",
            || registry("tls", json!({ "cert": "/c.pem" })),
        ),
        case("V-157", Silent, "a url with a path", || {
            registry("url", json!("https://registry.example/apis/ccompat/v7"))
        }),
        case("V-158", Warning, "credentials over http", || {
            registry("user", json!("cdc")).set(
                "/pipelines/p/sink/kafka/schema_registry/password",
                json!("${PW}"),
            )
        }),
        case("V-158", Warning, "a credentials file over http", || {
            registry("credentials_file", json!("${NONE:-/etc/registry/creds}"))
        }),
        case("V-158", Silent, "credentials over https", || {
            registry("url", json!("https://registry"))
                .set("/pipelines/p/sink/kafka/schema_registry/user", json!("cdc"))
                .set(
                    "/pipelines/p/sink/kafka/schema_registry/password",
                    json!("${PW}"),
                )
        }),
        case("V-159", Error, "a prefix with a dash", || {
            avro().set("/pipelines/p/sink/prefix", json!("shop-eu"))
        }),
        case(
            "V-159",
            Error,
            "a prefix part starting with a digit",
            || avro().set("/pipelines/p/sink/prefix", json!("prod.1shop")),
        ),
        case(
            "V-159",
            Error,
            "the default prefix, an id with a dash",
            || avro().set("/pipelines/p/id", json!("shop-eu")),
        ),
        case("V-159", Error, "a protobuf prefix with a dash", || {
            protobuf().set("/pipelines/p/sink/prefix", json!("shop-eu"))
        }),
        case("V-159", Silent, "a dotted prefix of Avro names", || {
            avro().set("/pipelines/p/sink/prefix", json!("prod.shop_eu"))
        }),
        case("V-159", Silent, "a prefix with a dash in json", || {
            pg_kafka().set("/pipelines/p/sink/prefix", json!("shop-eu"))
        }),
        case(
            "V-160",
            Error,
            "a shared topic under the topic strategy",
            || avro().set("/pipelines/p/sink/kafka/topic", json!("cdc.events")),
        ),
        case(
            "V-160",
            Error,
            "a protobuf shared topic under the topic strategy",
            || protobuf().set("/pipelines/p/sink/kafka/topic", json!("cdc.events")),
        ),
        case(
            "V-160",
            Silent,
            "a shared topic under the record strategy",
            || {
                registry("subject_strategy", json!("record"))
                    .set("/pipelines/p/sink/kafka/topic", json!("cdc.events"))
            },
        ),
        case(
            "V-160",
            Silent,
            "a topic per table under the topic strategy",
            avro,
        ),
        // the Kafka source (§9.2.3)
        case("V-162", Error, "kafka with a host", || {
            kafka_delta().set("/pipelines/p/source/host", json!("db"))
        }),
        case("V-162", Error, "kafka with a password", || {
            kafka_delta().set("/pipelines/p/source/password", json!("${PW}"))
        }),
        case("V-162", Silent, "kafka without database keys", kafka_delta),
        case("V-001", Error, "kafka without its block", || {
            kafka_delta().del("/pipelines/p/source/kafka")
        }),
        case("V-003", Error, "kafka with a postgres block", || {
            kafka_delta().set(
                "/pipelines/p/source/postgres",
                json!({ "publication": "a", "slot": "b" }),
            )
        }),
        case("V-144", Error, "a kafka source without brokers", || {
            source_kafka("brokers", json!([]))
        }),
        case(
            "V-149",
            Error,
            "a kafka source over sasl_ssl without sasl",
            || kafka_delta().del("/pipelines/p/source/kafka/sasl"),
        ),
        case("V-149", Silent, "a kafka source over plaintext", || {
            kafka_delta().del("/pipelines/p/source/kafka/sasl").set(
                "/pipelines/p/source/kafka/security_protocol",
                json!("plaintext"),
            )
        }),
        case(
            "V-152",
            Warning,
            "a kafka source's plain password unencrypted",
            || {
                source_kafka("security_protocol", json!("sasl_plaintext"))
                    .set("/pipelines/p/source/kafka/sasl/mechanism", json!("plain"))
            },
        ),
        case("V-148", Error, "a kafka source's protocol tls", || {
            source_kafka("security_protocol", json!("tls"))
        }),
        case("V-170", Error, "a postgres heartbeat of zero", || {
            pg_delta().set("/pipelines/p/source/postgres/heartbeat", json!("0s"))
        }),
        case("V-170", Silent, "a postgres heartbeat of a second", || {
            pg_delta().set("/pipelines/p/source/postgres/heartbeat", json!("1s"))
        }),
        case("V-163", Error, "offset_reset_action latest", || {
            source_kafka("offset_reset_action", json!("latest"))
        }),
        case("V-163", Silent, "offset_reset_action re_snapshot", || {
            source_kafka("offset_reset_action", json!("re_snapshot"))
        }),
        case("V-164", Error, "a source topic without {table}", || {
            source_kafka("topic", json!("{prefix}.{schema}"))
        }),
        case(
            "V-164",
            Error,
            "a source topic naming {table} twice",
            || source_kafka("topic", json!("{schema}.{table}.{table}")),
        ),
        case(
            "V-164",
            Error,
            "a source topic with the markers' name",
            || source_kafka("topic", json!("{prefix}._data_avalanche_.{schema}.{table}")),
        ),
        case("V-164", Silent, "a source topic without {prefix}", || {
            source_kafka("topic", json!("cdc.{schema}.{table}"))
                .del("/pipelines/p/source/kafka/prefix")
        }),
        case("V-165", Error, "no prefix for the default topic", || {
            kafka_delta().del("/pipelines/p/source/kafka/prefix")
        }),
        case("V-165", Error, "a prefix the topic doesn't name", || {
            source_kafka("topic", json!("cdc.{schema}.{table}"))
        }),
        case("V-165", Error, "a prefix with a space", || {
            source_kafka("prefix", json!("a b"))
        }),
        case(
            "V-165",
            Silent,
            "the default topic with its prefix",
            kafka_delta,
        ),
        case("V-166", Error, "a source property the source sets", || {
            source_kafka("properties", json!({ "auto.offset.reset": "earliest" }))
        }),
        case("V-166", Error, "a source ssl property", || {
            source_kafka("properties", json!({ "ssl.ca.location": "x" }))
        }),
        case("V-166", Silent, "a source client.id", || {
            source_kafka("properties", json!({ "client.id": "cdc" }))
        }),
        case("V-167", Error, "a heartbeat of 20m", || {
            source_kafka("heartbeat", json!("20m"))
        }),
        case("V-167", Silent, "a heartbeat of 5s", || {
            source_kafka("heartbeat", json!("5s"))
        }),
        case("V-168", Error, "re_query on a kafka source", || {
            kafka_delta().set("/pipelines/p/source/toast_strategy", json!("re_query"))
        }),
        case("V-168", Silent, "re_query on postgres", || {
            pg_delta().set("/pipelines/p/source/toast_strategy", json!("re_query"))
        }),
        case(
            "V-169",
            Error,
            "the source's prefix the pipeline's id",
            || kafka_kafka("p"),
        ),
        case("V-169", Error, "the source's prefix the sink's own", || {
            kafka_kafka("shop").set("/pipelines/p/sink/prefix", json!("shop"))
        }),
        case(
            "V-169",
            Error,
            "one topic, only the sink's template naming {prefix}",
            || {
                kafka_kafka("p")
                    .del("/pipelines/p/source/kafka/prefix")
                    .set(
                        "/pipelines/p/source/kafka/topic",
                        json!("p.{schema}.{table}"),
                    )
            },
        ),
        case(
            "V-169",
            Error,
            "one topic, only the source's template naming {prefix}",
            || {
                kafka_kafka("shop").set(
                    "/pipelines/p/sink/kafka/topic",
                    json!("shop.{schema}.{table}"),
                )
            },
        ),
        case("V-169", Error, "a broker's host in capitals", || {
            kafka_kafka("p").set("/pipelines/p/sink/kafka/brokers", json!(["KAFKA-1:9092"]))
        }),
        case("V-169", Error, "the shared broker last", || {
            kafka_kafka("p").set(
                "/pipelines/p/sink/kafka/brokers",
                json!(["kafka-9:9092", "kafka-1:9092"]),
            )
        }),
        case("V-169", Silent, "the source's prefix another", || {
            kafka_kafka("shop")
        }),
        case("V-169", Silent, "a sink topic of its own", || {
            kafka_kafka("p").set(
                "/pipelines/p/sink/kafka/topic",
                json!("{prefix}.out.{schema}.{table}"),
            )
        }),
        case("V-169", Silent, "one topic, no broker in common", || {
            kafka_kafka("p").set("/pipelines/p/sink/kafka/brokers", json!(["kafka-9:9092"]))
        }),
        case("V-169", Silent, "a database source", pg_kafka),
        case("V-169", Silent, "a kafka source into delta", || {
            source_kafka("prefix", json!("p"))
        }),
        case("V-117", Error, "a kafka include without a schema", || {
            kafka_delta().set("/pipelines/p/tables/include", json!(["orders"]))
        }),
        // the Kafka sink (§9.4.5)
        case("V-144", Error, "no brokers", || kafka("brokers", json!([]))),
        case("V-144", Silent, "two brokers", pg_kafka),
        case("V-145", Error, "kafka with co-located state", || {
            pg_kafka().set("/pipelines/p/state", json!({}))
        }),
        case("V-145", Silent, "kafka with state.bucket", pg_kafka),
        case("V-146", Error, "kafka with a bucket", || {
            pg_kafka().set("/pipelines/p/sink/bucket", json!("lake"))
        }),
        case("V-146", Silent, "kafka without a bucket", pg_kafka),
        case("V-147", Error, "a slash in the topic prefix", || {
            pg_kafka().set("/pipelines/p/sink/prefix", json!("shop/orders"))
        }),
        case("V-147", Error, "a space in the topic prefix", || {
            pg_kafka().set("/pipelines/p/sink/prefix", json!("a b"))
        }),
        case("V-147", Error, "a 201-character topic prefix", || {
            pg_kafka().set("/pipelines/p/sink/prefix", json!("a".repeat(201)))
        }),
        case("V-147", Silent, "a 200-character topic prefix", || {
            pg_kafka().set("/pipelines/p/sink/prefix", json!("a".repeat(200)))
        }),
        case("V-147", Silent, "a dotted topic prefix", || {
            pg_kafka().set("/pipelines/p/sink/prefix", json!("prod.shop"))
        }),
        case("V-148", Error, "compression brotli", || {
            kafka("compression", json!("brotli"))
        }),
        case("V-148", Error, "protocol tls", || {
            kafka("security_protocol", json!("tls"))
        }),
        case("V-148", Error, "mechanism gssapi", || {
            pg_kafka().set("/pipelines/p/sink/kafka/sasl/mechanism", json!("gssapi"))
        }),
        case("V-148", Error, "protocol sasl", || {
            kafka("security_protocol", json!("sasl"))
        }),
        case("V-148", Silent, "compression lz4", || {
            kafka("compression", json!("lz4"))
        }),
        case("V-149", Error, "the default sasl_ssl without sasl", || {
            pg_kafka().del("/pipelines/p/sink/kafka/sasl")
        }),
        case("V-149", Error, "sasl with plaintext", || {
            kafka("security_protocol", json!("plaintext"))
        }),
        case("V-149", Silent, "plaintext without sasl", || {
            kafka("security_protocol", json!("plaintext")).del("/pipelines/p/sink/kafka/sasl")
        }),
        case("V-149", Error, "tls with plaintext", || {
            kafka("security_protocol", json!("plaintext"))
                .del("/pipelines/p/sink/kafka/sasl")
                .set(
                    "/pipelines/p/sink/kafka/tls",
                    json!({ "ca": "/etc/kafka/ca.pem" }),
                )
        }),
        case("V-149", Error, "a user pair and a credentials file", || {
            pg_kafka().set(
                "/pipelines/p/sink/kafka/sasl/credentials_file",
                json!("/etc/kafka/creds"),
            )
        }),
        case("V-149", Error, "tls with sasl_plaintext", || {
            kafka("security_protocol", json!("sasl_plaintext")).set(
                "/pipelines/p/sink/kafka/tls",
                json!({ "ca": "/etc/kafka/ca.pem" }),
            )
        }),
        case("V-149", Error, "a cert without its key", || {
            kafka("security_protocol", json!("ssl"))
                .del("/pipelines/p/sink/kafka/sasl")
                .set("/pipelines/p/sink/kafka/tls", json!({ "cert": "/c.pem" }))
        }),
        case("V-149", Error, "sasl without a password", || {
            kafka("security_protocol", json!("sasl_plaintext")).set(
                "/pipelines/p/sink/kafka/sasl",
                json!({ "mechanism": "scram-sha-512", "user": "cdc" }),
            )
        }),
        case("V-149", Silent, "sasl_plaintext with scram", || {
            kafka("security_protocol", json!("sasl_plaintext")).set(
                "/pipelines/p/sink/kafka/sasl",
                json!({ "mechanism": "scram-sha-512", "user": "cdc", "password": "${PW}" }),
            )
        }),
        case("V-152", Warning, "plain over sasl_plaintext", || {
            kafka("security_protocol", json!("sasl_plaintext"))
                .set("/pipelines/p/sink/kafka/sasl/mechanism", json!("plain"))
        }),
        case("V-152", Silent, "plain over sasl_ssl", || {
            kafka(
                "sasl",
                json!({ "mechanism": "plain", "user": "cdc", "password": "${PW}" }),
            )
        }),
        case(
            "V-152",
            Silent,
            "the default scram over sasl_plaintext",
            || kafka("security_protocol", json!("sasl_plaintext")),
        ),
        case("V-153", Error, "an unknown placeholder", || {
            kafka("topic", json!("{prefix}.{db}.{table}"))
        }),
        case("V-153", Error, "an unclosed placeholder", || {
            kafka("topic", json!("{prefix}.{table"))
        }),
        case("V-153", Error, "a slash", || {
            kafka("topic", json!("cdc/{table}"))
        }),
        case("V-153", Error, "the reserved name", || {
            kafka("topic", json!("{prefix}._data_avalanche_x"))
        }),
        case("V-153", Silent, "one topic for every table", || {
            kafka("topic", json!("cdc.events"))
        }),
        case("V-153", Silent, "a topic per schema", || {
            kafka("topic", json!("{prefix}.{schema}"))
        }),
        case(
            "V-154",
            Error,
            "a markers topic without the reserved name",
            || kafka("markers_topic", json!("cdc.markers")),
        ),
        case("V-154", Silent, "a markers topic of its own", || {
            kafka("markers_topic", json!("cdc._data_avalanche_markers.orders"))
        }),
        case("V-155", Error, "two pipelines on one markers topic", || {
            let mut b = pg_kafka();
            let p = b["pipelines"]["p"].clone();
            b = b.set("/pipelines/q", p).set("/pipelines/q/id", json!("q"));
            b.set("/pipelines/q/sink/prefix", json!("p"))
                .set("/pipelines/q/source/postgres/slot", json!("q_slot"))
                .set("/pipelines/q/source/postgres/publication", json!("q_pub"))
        }),
        case(
            "V-155",
            Error,
            "one markers topic, the brokers in another order",
            || two_kafka_pipelines(json!(["k1:9092", "k2:9092"]), json!(["k2:9092", "k1:9092"])),
        ),
        case(
            "V-155",
            Error,
            "one markers topic, one broker in common",
            || two_kafka_pipelines(json!(["k1:9092", "k2:9092"]), json!(["k3:9092", "k2:9092"])),
        ),
        case(
            "V-155",
            Error,
            "one markers topic, a broker's host in capitals",
            || two_kafka_pipelines(json!(["k1:9092"]), json!(["K1:9092"])),
        ),
        case(
            "V-155",
            Silent,
            "one markers topic, no broker in common",
            || two_kafka_pipelines(json!(["k1:9092"]), json!(["k2:9092"])),
        ),
        case("V-155", Silent, "one host, another port", || {
            two_kafka_pipelines(json!(["k1:9092"]), json!(["k1:9093"]))
        }),
        case("V-155", Silent, "two pipelines, two markers topics", || {
            let mut b = pg_kafka();
            let p = b["pipelines"]["p"].clone();
            b = b.set("/pipelines/q", p).set("/pipelines/q/id", json!("q"));
            b.set("/pipelines/q/source/postgres/slot", json!("q_slot"))
                .set("/pipelines/q/source/postgres/publication", json!("q_pub"))
        }),
        case("V-150", Error, "transactional.id in properties", || {
            kafka("properties", json!({ "transactional.id": "other" }))
        }),
        case("V-150", Error, "acks in properties", || {
            kafka("properties", json!({ "acks": "1" }))
        }),
        case("V-150", Error, "an ssl key in properties", || {
            kafka(
                "properties",
                json!({ "ssl.endpoint.identification.algorithm": "none" }),
            )
        }),
        case("V-150", Error, "TLS verification off in properties", || {
            kafka(
                "properties",
                json!({ "enable.ssl.certificate.verification": "false" }),
            )
        }),
        case(
            "V-150",
            Error,
            "bootstrap.servers's alias in properties",
            || kafka("properties", json!({ "metadata.broker.list": "x:1" })),
        ),
        case("V-150", Error, "acks's alias in properties", || {
            kafka("properties", json!({ "request.required.acks": "1" }))
        }),
        case(
            "V-150",
            Error,
            "enable.auto.commit's alias in properties",
            || kafka("properties", json!({ "auto.commit.enable": "true" })),
        ),
        case("V-150", Error, "a plugin in properties", || {
            kafka("properties", json!({ "plugin.library.paths": "x" }))
        }),
        case("V-150", Silent, "client.id in properties", || {
            kafka("properties", json!({ "client.id": "cdc" }))
        }),
        case("V-150", Silent, "linger.ms in properties", || {
            kafka("properties", json!({ "linger.ms": "5" }))
        }),
        case("V-151", Error, "a 512-byte message limit", || {
            kafka("max_message_bytes", json!(512))
        }),
        case(
            "V-151",
            Silent,
            "librdkafka's largest message limit",
            || kafka("max_message_bytes", json!(1_000_000_000)),
        ),
        case("V-151", Error, "a message limit over librdkafka's", || {
            kafka("max_message_bytes", json!(1_000_000_001))
        }),
        case("V-151", Error, "a 20-minute transaction", || {
            kafka("transaction_timeout", json!("20m"))
        }),
        case("V-151", Error, "an hour-long transaction", || {
            kafka("transaction_timeout", json!("1h"))
        }),
        case("V-151", Error, "zero partitions", || {
            kafka("partitions", json!(0))
        }),
        case("V-151", Silent, "a 4MiB limit and 3 partitions", || {
            kafka("max_message_bytes", json!("4MiB"))
                .set("/pipelines/p/sink/kafka/partitions", json!(3))
        }),
        // enumerations
        case("V-015", Error, "cloud gcp", || {
            pg_delta().set("/globals/cloud", json!("gcp"))
        }),
        case("V-015", Silent, "cloud google", || {
            pg_delta().set("/globals/cloud", json!("google"))
        }),
        case("V-016", Error, "api auth ldap", || {
            pg_delta().set("/globals/api/auth", json!("ldap"))
        }),
        case("V-016", Silent, "api auth none", || {
            pg_delta().set("/globals/api/auth", json!("none"))
        }),
        case("V-017", Error, "broken filter", || {
            pg_delta().set("/globals/log/level", json!("info,[="))
        }),
        case("V-017", Silent, "per-module filter", || {
            pg_delta().set(
                "/globals/log/level",
                json!("info,data_avalanche_config=debug"),
            )
        }),
        case("V-018", Error, "format xml", || {
            pg_delta().set("/globals/log/format", json!("xml"))
        }),
        case("V-018", Silent, "format pretty", || {
            pg_delta().set("/globals/log/format", json!("pretty"))
        }),
        case("V-019", Error, "source oracle", || {
            pg_delta().set("/pipelines/p/source/type", json!("oracle"))
        }),
        case("V-019", Silent, "source postgres", || {
            pg_delta().set("/pipelines/p/source/type", json!("postgres"))
        }),
        case("V-020", Error, "ssl_mode strict", || {
            pg_delta().set("/pipelines/p/source/ssl_mode", json!("strict"))
        }),
        case("V-020", Silent, "ssl_mode verify-full", || {
            pg_delta().set("/pipelines/p/source/ssl_mode", json!("verify-full"))
        }),
        // §13 intro (spec c591bdb): a diagnostic for a `defaults` value has locus config and a
        // `defaults.…` path, whatever V-020's own (pipeline) Locus column says.
        case(
            "V-020",
            Error,
            "ssl_mode invalid in defaults: config locus",
            || pg_delta().set("/defaults/source/ssl_mode", json!("nope")),
        ),
        case("V-021", Error, "replication_type position", || {
            mysql_delta().set(
                "/pipelines/p/source/mysql/replication_type",
                json!("position"),
            )
        }),
        case("V-021", Silent, "replication_type binlog", || {
            mysql_delta().set(
                "/pipelines/p/source/mysql/replication_type",
                json!("binlog"),
            )
        }),
        case("V-022", Error, "mode sometimes", || {
            pg_delta().set("/pipelines/p/tables/snapshots/mode", json!("sometimes"))
        }),
        case("V-022", Error, "override value", || {
            pg_delta().set(
                "/pipelines/p/tables/snapshots/overrides",
                json!({"public.orders": "sometimes"}),
            )
        }),
        case("V-022", Silent, "mode dump_initial", || {
            pg_delta().set("/pipelines/p/tables/snapshots/mode", json!("dump_initial"))
        }),
        case("V-023", Error, "strategy append", || {
            pg_iceberg().set("/pipelines/p/sink/iceberg/strategy", json!("append"))
        }),
        case("V-023", Silent, "strategy cow", || {
            pg_iceberg().set("/pipelines/p/sink/iceberg/strategy", json!("cow"))
        }),
        case("V-025", Error, "rest auth basic", || {
            pg_iceberg().set(
                "/pipelines/p/sink/iceberg/catalog/rest/auth",
                json!("basic"),
            )
        }),
        case("V-025", Silent, "rest auth none", || {
            pg_iceberg().set("/pipelines/p/sink/iceberg/catalog/rest/auth", json!("none"))
        }),
        case("V-080", Error, "toast refetch", || {
            pg_delta().set("/pipelines/p/source/toast_strategy", json!("refetch"))
        }),
        case("V-080", Silent, "toast re_query", || {
            pg_delta().set("/pipelines/p/source/toast_strategy", json!("re_query"))
        }),
        case("V-081", Error, "detection catalog", || {
            mysql_delta().set(
                "/pipelines/p/source/mysql/tinyint1_detection",
                json!("catalog"),
            )
        }),
        case("V-081", Silent, "detection none", || {
            mysql_delta().set(
                "/pipelines/p/source/mysql/tinyint1_detection",
                json!("none"),
            )
        }),
        case("V-082", Error, "overflow truncate", || {
            pg_delta().set(
                "/pipelines/p/tables/numeric_overflow_action",
                json!("truncate"),
            )
        }),
        case("V-082", Silent, "overflow error", || {
            pg_delta().set(
                "/pipelines/p/tables/numeric_overflow_action",
                json!("error"),
            )
        }),
        case("V-083", Error, "sink hudi", || {
            pg_delta().set("/pipelines/p/sink/type", json!("hudi"))
        }),
        case(
            "V-083",
            Silent,
            "sink iceberg is valid config in v1",
            pg_iceberg,
        ),
        case("V-095", Error, "discovery consul", || {
            pg_delta().set("/globals/cluster/discovery", json!("consul"))
        }),
        case("V-095", Silent, "discovery static", || {
            pg_delta().set("/globals/cluster/discovery", json!("static"))
        }),
        case("V-102", Error, "slot_management external", || {
            pg_delta().set(
                "/pipelines/p/source/postgres/slot_management",
                json!("external"),
            )
        }),
        case("V-102", Error, "slot_on_orphan adopt", || {
            pg_delta().set(
                "/pipelines/p/source/postgres/slot_on_orphan",
                json!("adopt"),
            )
        }),
        case("V-102", Silent, "adopt_resnapshot", || {
            pg_delta().set(
                "/pipelines/p/source/postgres/slot_on_orphan",
                json!("adopt_resnapshot"),
            )
        }),
        case("V-105", Error, "purge ignore", || {
            mysql_delta().set(
                "/pipelines/p/source/mysql/binlog_purge_action",
                json!("ignore"),
            )
        }),
        case("V-105", Silent, "purge re_snapshot", || {
            mysql_delta().set(
                "/pipelines/p/source/mysql/binlog_purge_action",
                json!("re_snapshot"),
            )
        }),
        case("V-123", Error, "source change ignore", || {
            pg_delta().set(
                "/pipelines/p/source/postgres/source_change_action",
                json!("ignore"),
            )
        }),
        case("V-123", Silent, "source change re_snapshot", || {
            pg_delta().set(
                "/pipelines/p/source/postgres/source_change_action",
                json!("re_snapshot"),
            )
        }),
        case("V-114", Error, "ntz as date", || {
            pg_delta().set("/pipelines/p/sink/delta/timestamp_ntz_as", json!("date"))
        }),
        case("V-114", Silent, "ntz as string", || {
            pg_delta().set("/pipelines/p/sink/delta/timestamp_ntz_as", json!("string"))
        }),
        // ranges
        case("V-026", Error, "tokens 0", || {
            pg_delta().set("/globals/cluster/tokens", json!(0))
        }),
        case("V-026", Error, "tokens 4097", || {
            pg_delta().set("/globals/cluster/tokens", json!(4097))
        }),
        case("V-026", Warning, "tokens 32", || {
            pg_delta().set("/globals/cluster/tokens", json!(32))
        }),
        case("V-026", Silent, "tokens 256", || {
            pg_delta().set("/globals/cluster/tokens", json!(256))
        }),
        case("V-027", Error, "parallelism 0", || {
            pg_delta().set("/pipelines/p/tables/snapshots/parallelism", json!(0))
        }),
        case("V-027", Silent, "parallelism 1", || {
            pg_delta().set("/pipelines/p/tables/snapshots/parallelism", json!(1))
        }),
        case("V-072", Error, "margin 0.6", || {
            pg_delta().set("/globals/cluster/lease_safety_margin", json!(0.6))
        }),
        case("V-072", Warning, "margin 0.4", || {
            pg_delta().set("/globals/cluster/lease_safety_margin", json!(0.4))
        }),
        case("V-072", Silent, "margin 0.15", || {
            pg_delta().set("/globals/cluster/lease_safety_margin", json!(0.15))
        }),
        case("V-074", Error, "handoffs 0", || {
            pg_delta().set("/globals/cluster/max_concurrent_handoffs", json!(0))
        }),
        case("V-074", Error, "takeovers 0", || {
            pg_delta().set("/globals/cluster/max_concurrent_takeovers", json!(0))
        }),
        case("V-074", Silent, "takeovers 1", || {
            pg_delta().set("/globals/cluster/max_concurrent_takeovers", json!(1))
        }),
        case("V-122", Error, "gossip interval 0s", || {
            pg_delta().set("/globals/cluster/memberlist/gossip_interval", json!("0s"))
        }),
        case("V-122", Error, "push pull interval 0s", || {
            pg_delta().set(
                "/globals/cluster/memberlist/push_pull_interval",
                json!("0s"),
            )
        }),
        case("V-122", Error, "gossip nodes 0", || {
            pg_delta().set("/globals/cluster/memberlist/gossip_nodes", json!(0))
        }),
        case("V-122", Error, "retransmit factor 0", || {
            pg_delta().set("/globals/cluster/memberlist/retransmit_factor", json!(0))
        }),
        case("V-122", Error, "probe timeout at the interval", || {
            pg_delta().set("/globals/cluster/memberlist/probe_timeout", json!("1s"))
        }),
        case(
            "V-122",
            Error,
            "probe interval below the default timeout",
            || pg_delta().set("/globals/cluster/memberlist/probe_interval", json!("400ms")),
        ),
        case("V-122", Silent, "probe timeout below the interval", || {
            pg_delta().set(
                "/globals/cluster/memberlist",
                json!({"probe_interval": "2s", "probe_timeout": "1500ms", "gossip_nodes": 1}),
            )
        }),
        case("V-097", Error, "ratio 1.5", || {
            pg_delta().set(
                "/globals/tracing",
                json!({"otlp_endpoint": "http://otel:4317", "sample_ratio": 1.5}),
            )
        }),
        case("V-097", Silent, "ratio 1", || {
            pg_delta().set(
                "/globals/tracing",
                json!({"otlp_endpoint": "http://otel:4317", "sample_ratio": 1}),
            )
        }),
        case("V-126", Error, "header name with a space", || {
            pg_delta().set(
                "/globals/tracing",
                json!({"otlp_endpoint": "https://otel:4318", "headers": {"x tenant": "a"}}),
            )
        }),
        case("V-126", Error, "header value with a newline", || {
            pg_delta().set(
                "/globals/tracing",
                json!({"otlp_endpoint": "https://otel:4318", "headers": {"authorization": "Bearer a\nx-evil: 1"}}),
            )
        }),
        case("V-126", Error, "a prometheus header with a newline", || {
            pg_delta().set(
                "/globals/console/prometheus",
                json!({"url": "https://prom", "headers": {"x-scope-orgid": "a\nb"}}),
            )
        }),
        case("V-128", Error, "a short session key", || {
            pg_delta().set("/globals/console/session_key", json!("too-short"))
        }),
        case("V-128", Silent, "a 32-byte session key", || {
            pg_delta().set(
                "/globals/console/session_key",
                json!("0123456789abcdef0123456789abcdef"),
            )
        }),
        case("V-129", Error, "a public_url with a query", || {
            pg_delta().set(
                "/globals/console/public_url",
                json!("https://cdc.example.com/?x=1"),
            )
        }),
        case("V-129", Error, "a public_url without a scheme", || {
            pg_delta().set("/globals/console/public_url", json!("cdc.example.com"))
        }),
        case("V-129", Error, "a public_url under a path", || {
            pg_delta().set(
                "/globals/console/public_url",
                json!("https://cdc.example.com/console"),
            )
        }),
        case("V-129", Error, "a public_url under the path /ui/", || {
            pg_delta().set(
                "/globals/console/public_url",
                json!("https://cdc.example.com/ui/"),
            )
        }),
        case("V-129", Error, "a public_url with the path //", || {
            pg_delta().set(
                "/globals/console/public_url",
                json!("https://cdc.example.com//"),
            )
        }),
        case(
            "V-129",
            Silent,
            "a public_url with a trailing slash alone",
            || {
                pg_delta().set(
                    "/globals/console/public_url",
                    json!("https://cdc.example.com/"),
                )
            },
        ),
        case("V-129", Error, "a public_url with a user", || {
            pg_delta().set("/globals/console/public_url", json!("https://u@h/"))
        }),
        case(
            "V-129",
            Error,
            "a public_url with a user and a password",
            || pg_delta().set("/globals/console/public_url", json!("https://u:p@h")),
        ),
        case(
            "V-129",
            Error,
            "a public_url under a path, its scheme upper-case",
            || {
                pg_delta().set(
                    "/globals/console/public_url",
                    json!("HTTPS://cdc.example.com/console"),
                )
            },
        ),
        case("V-129", Silent, "a public_url with a port", || {
            pg_delta().set(
                "/globals/console/public_url",
                json!("https://cdc.example.com:8443"),
            )
        }),
        case("V-130", Error, "a prometheus url without a scheme", || {
            pg_delta().set("/globals/console/prometheus", json!({"url": "prom:9090"}))
        }),
        case("V-130", Silent, "a prometheus url", || {
            pg_delta().set(
                "/globals/console/prometheus",
                json!({"url": "http://prometheus.observability:9090"}),
            )
        }),
        case("V-137", Error, "a prometheus block without url", || {
            pg_delta().set("/globals/console/prometheus", json!({"bearer_token": "t"}))
        }),
        case("V-137", Error, "basic without a password", || {
            pg_delta().set(
                "/globals/console/prometheus",
                json!({"url": "https://prom", "basic": {"user": "u"}}),
            )
        }),
        case(
            "V-137",
            Silent,
            "a prometheus block with url and basic",
            || {
                pg_delta().set(
                    "/globals/console/prometheus",
                    json!({"url": "https://prom", "basic": {"user": "u", "password": "p"}}),
                )
            },
        ),
        case("V-138", Error, "an advertise_url with a path", || {
            pg_delta().set(
                "/globals/api/advertise_url",
                json!("https://cdc-0.cdc.ns.svc:8080/api"),
            )
        }),
        case("V-138", Error, "an advertise_url without a scheme", || {
            pg_delta().set("/globals/api/advertise_url", json!("cdc-0.cdc.ns.svc:8080"))
        }),
        case("V-138", Error, "an advertise_url with credentials", || {
            pg_delta().set(
                "/globals/api/advertise_url",
                json!("https://u:p@cdc-0:8080"),
            )
        }),
        case(
            "V-138",
            Silent,
            "an advertise_url of a host and port",
            || {
                pg_delta().set(
                    "/globals/api/advertise_url",
                    json!("https://cdc-0.cdc.ns.svc:8080/"),
                )
            },
        ),
        case(
            "V-138",
            Error,
            "an advertise_url with an empty host",
            || pg_delta().set("/globals/api/advertise_url", json!("https://:8080")),
        ),
        case(
            "V-138",
            Error,
            "an advertise_url with a non-numeric port",
            || pg_delta().set("/globals/api/advertise_url", json!("http://cdc-0.cdc:abc")),
        ),
        case(
            "V-138",
            Silent,
            "an advertise_url of an IPv6 host and port",
            || pg_delta().set("/globals/api/advertise_url", json!("http://[::1]:8080")),
        ),
        case(
            "V-138",
            Silent,
            "an advertise_url of an IPv6 host alone",
            || pg_delta().set("/globals/api/advertise_url", json!("http://[::1]")),
        ),
        case("V-138", Silent, "an advertise_url over plain http", || {
            pg_delta().set("/globals/api/advertise_url", json!("http://cdc-0.cdc:8080"))
        }),
        case("V-138", Error, "an advertise_url with a query", || {
            pg_delta().set(
                "/globals/api/advertise_url",
                json!("https://cdc-0:8080?x=1"),
            )
        }),
        case("V-138", Error, "an advertise_url with a fragment", || {
            pg_delta().set("/globals/api/advertise_url", json!("https://cdc-0:8080#x"))
        }),
        case(
            "V-138",
            Error,
            "an advertise_url with an empty IPv6 host",
            || pg_delta().set("/globals/api/advertise_url", json!("http://[]:80")),
        ),
        case("V-138", Error, "an advertise_url with two ports", || {
            pg_delta().set("/globals/api/advertise_url", json!("http://a:1:2"))
        }),
        case(
            "V-138",
            Error,
            "an advertise_url over 255 characters",
            || {
                pg_delta().set(
                    "/globals/api/advertise_url",
                    json!(format!("https://{}.cdc:8443", "a".repeat(250))),
                )
            },
        ),
        case(
            "V-138",
            Silent,
            "an advertise_url of 255 characters",
            || {
                pg_delta().set(
                    "/globals/api/advertise_url",
                    json!(format!("https://{}.cdc:8443", "a".repeat(255 - 18))),
                )
            },
        ),
        case("V-131", Error, "basic and a bearer token", || {
            pg_delta().set("/globals/console/prometheus", json!({"url": "https://prom", "basic": {"user": "u", "password": "p"}, "bearer_token": "t"}))
        }),
        case("V-131", Error, "a reserved label", || {
            pg_delta().set(
                "/globals/console/prometheus",
                json!({"url": "https://prom", "extra_labels": {"__name__": "x"}}),
            )
        }),
        case("V-131", Error, "a label with a dash", || {
            pg_delta().set(
                "/globals/console/prometheus",
                json!({"url": "https://prom", "extra_labels": {"k8s-cluster": "x"}}),
            )
        }),
        case("V-131", Silent, "a bearer token and labels", || {
            pg_delta().set("/globals/console/prometheus", json!({"url": "https://prom", "bearer_token": "t", "extra_labels": {"cluster": "prod-eu", "_env": "p"}}))
        }),
        case("V-132", Error, "a session_ttl of a minute", || {
            pg_delta().set("/globals/console/session_ttl", json!("1m"))
        }),
        case("V-132", Error, "a history kept 31 days", || {
            pg_delta().set("/globals/console/history", json!({"retention": "31d"}))
        }),
        case("V-132", Error, "events kept 12 hours", || {
            pg_delta().set("/globals/console/events", json!({"retention": "12h"}))
        }),
        case("V-139", Error, "lag rising over 30 seconds", || {
            pg_delta().set(
                "/globals/console/attention",
                json!({"lag_rising_over": "30s"}),
            )
        }),
        case("V-139", Error, "a WAL share of 0", || {
            pg_delta().set("/globals/console/attention", json!({"wal_share": 0}))
        }),
        case("V-139", Error, "a WAL share over 1", || {
            pg_delta().set("/globals/console/attention", json!({"wal_share": 1.5}))
        }),
        case("V-139", Error, "16 MiB without a limit", || {
            pg_delta().set(
                "/globals/console/attention",
                json!({"wal_without_limit": "16MiB"}),
            )
        }),
        case("V-139", Error, "a lease unheld for a second", || {
            pg_delta().set("/globals/console/attention", json!({"unheld_for": "1s"}))
        }),
        case("V-139", Error, "lease losses over two days", || {
            pg_delta().set(
                "/globals/console/attention",
                json!({"lease_losses_within": "2d"}),
            )
        }),
        case("V-139", Silent, "the low bounds", || {
            pg_delta().set("/globals/console/attention", json!({"lag_rising_over": "1m", "wal_share": 0.01, "wal_without_limit": "64MiB", "paused_for": "1m", "failed_jobs_within": "1h", "lease_losses_within": "1m", "unheld_for": "5s", "removal_pending_for": "30s"}))
        }),
        case("V-139", Silent, "the high bounds", || {
            pg_delta().set("/globals/console/attention", json!({"lag_rising_over": "1h", "wal_share": 1, "paused_for": "7d", "failed_jobs_within": "30d", "lease_losses_within": "24h", "unheld_for": "10m", "removal_pending_for": "1h"}))
        }),
        case("V-140", Error, "a lag target of 0s", || {
            pg_delta().set("/pipelines/p/lag_target", json!("0s"))
        }),
        case("V-140", Error, "a lag target of 25 hours", || {
            pg_delta().set("/pipelines/p/lag_target", json!("25h"))
        }),
        case("V-140", Error, "defaults lag target 500ms", || {
            pg_delta().set("/defaults/lag_target", json!("500ms"))
        }),
        case("V-140", Silent, "a lag target of 1s", || {
            pg_delta().set("/pipelines/p/lag_target", json!("1s"))
        }),
        case("V-140", Silent, "a lag target of 24 hours", || {
            pg_delta().set("/defaults/lag_target", json!("24h"))
        }),
        case("V-141", Error, "no MERGE at a time", || {
            pg_delta().set("/globals/sink/delta/merge_concurrency", json!(0))
        }),
        case("V-141", Error, "1025 MERGEs at a time", || {
            pg_delta().set("/globals/sink/delta/merge_concurrency", json!(1025))
        }),
        case("V-141", Silent, "one MERGE at a time", || {
            pg_delta().set("/globals/sink/delta/merge_concurrency", json!(1))
        }),
        case("V-141", Silent, "1024 MERGEs at a time", || {
            pg_delta().set("/globals/sink/delta/merge_concurrency", json!(1024))
        }),
        case("V-141", Silent, "auto", || {
            pg_delta().set("/globals/sink/delta/merge_concurrency", json!("auto"))
        }),
        case("V-141", Silent, "off", || {
            pg_delta().set("/globals/sink/delta/merge_concurrency", json!("off"))
        }),
        case("V-132", Silent, "the bounds", || {
            pg_delta().set("/globals/console", json!({"session_ttl": "7d", "history": {"retention": "1h"}, "events": {"retention": "400d"}}))
        }),
        case("V-126", Silent, "a bearer header", || {
            pg_delta().set(
                "/globals/tracing",
                json!({"otlp_endpoint": "https://otel:4318", "headers": {"authorization": "Bearer t0k", "x-scope-orgid": "shop"}}),
            )
        }),
        case("V-101", Error, "account with a dash", || {
            pg_delta().set("/globals/azure/account_name", json!("my-account"))
        }),
        case("V-101", Error, "account too short", || {
            pg_delta().set("/globals/azure/account_name", json!("ab"))
        }),
        case("V-101", Silent, "account name", || {
            pg_delta().set("/globals/azure/account_name", json!("lakeaccount01"))
        }),
        case("V-104", Error, "lag 32MiB", || {
            pg_delta().set(
                "/pipelines/p/source/postgres/max_wal_lag_bytes",
                json!("32MiB"),
            )
        }),
        case("V-104", Silent, "lag 64MiB", || {
            pg_delta().set(
                "/pipelines/p/source/postgres/max_wal_lag_bytes",
                json!("64MiB"),
            )
        }),
        case("V-104", Silent, "lag null", || {
            pg_delta().set(
                "/pipelines/p/source/postgres/max_wal_lag_bytes",
                json!(null),
            )
        }),
        case("V-107", Error, "transform monthly", || {
            pg_iceberg().set(
                "/pipelines/p/tables/partitioning",
                json!({"public.orders": [{"column": "_ts", "transform": "monthly"}]}),
            )
        }),
        case("V-107", Error, "bucket without n", || {
            pg_iceberg().set(
                "/pipelines/p/tables/partitioning",
                json!({"public.orders": [{"column": "id", "transform": "bucket"}]}),
            )
        }),
        case("V-107", Error, "width on identity", || {
            pg_iceberg().set(
                "/pipelines/p/tables/partitioning",
                json!({"public.orders": [{"column": "id", "transform": "identity", "width": 4}]}),
            )
        }),
        case("V-107", Silent, "bucket 16 and truncate 4", || {
            pg_iceberg().set(
                "/pipelines/p/tables/partitioning",
                json!({"public.orders": [{"column": "id", "transform": "bucket", "n": 16}, {"column": "sku", "transform": "truncate", "width": 4}]}),
            )
        }),
        case("V-108", Error, "chunk 0", || {
            pg_delta().set("/pipelines/p/tables/snapshots/chunk_size", json!(0))
        }),
        case("V-108", Warning, "chunk 2000000", || {
            pg_delta().set("/pipelines/p/tables/snapshots/chunk_size", json!(2_000_000))
        }),
        case("V-108", Silent, "chunk 1000000", || {
            pg_delta().set("/pipelines/p/tables/snapshots/chunk_size", json!(1_000_000))
        }),
        case("V-109", Error, "batch rows 0", || {
            pg_delta().set("/pipelines/p/sink/max_transaction_batch_rows", json!(0))
        }),
        case("V-109", Warning, "batch rows 500", || {
            pg_delta().set("/pipelines/p/sink/max_transaction_batch_rows", json!(500))
        }),
        case("V-109", Silent, "batch rows 1000", || {
            pg_delta().set("/pipelines/p/sink/max_transaction_batch_rows", json!(1000))
        }),
        case("V-110", Error, "buffer 8MiB", || {
            pg_delta().set(
                "/pipelines/p/sink/max_transaction_buffer_bytes",
                json!("8MiB"),
            )
        }),
        case("V-110", Silent, "buffer 16MiB", || {
            pg_delta().set(
                "/pipelines/p/sink/max_transaction_buffer_bytes",
                json!("16MiB"),
            )
        }),
        case("V-111", Error, "capacity 0", || {
            pg_delta().set("/pipelines/p/sink/buffer_capacity_rows", json!(0))
        }),
        case("V-111", Silent, "capacity 1", || {
            pg_delta().set("/pipelines/p/sink/buffer_capacity_rows", json!(1))
        }),
        case("V-118", Error, "snapshot timeout 5s", || {
            pg_delta().set("/pipelines/p/source/timeouts/snapshot", json!("5s"))
        }),
        case("V-118", Error, "snapshot timeout 0s", || {
            pg_delta().set("/pipelines/p/source/timeouts/snapshot", json!("0s"))
        }),
        case("V-118", Silent, "snapshot timeout 10s", || {
            pg_delta().set("/pipelines/p/source/timeouts/snapshot", json!("10s"))
        }),
        case("V-121", Error, "mysql heartbeat 0s", || {
            mysql_delta().set("/pipelines/p/source/mysql/heartbeat", json!("0s"))
        }),
        case("V-121", Error, "mysql heartbeat 500ms", || {
            mysql_delta().set("/pipelines/p/source/mysql/heartbeat", json!("500ms"))
        }),
        case("V-121", Error, "mysql heartbeat 4294968s", || {
            mysql_delta().set("/pipelines/p/source/mysql/heartbeat", json!("4294968s"))
        }),
        case("V-121", Silent, "mysql heartbeat 1s", || {
            mysql_delta().set("/pipelines/p/source/mysql/heartbeat", json!("1s"))
        }),
        case("V-121", Silent, "mysql heartbeat 4294967s", || {
            mysql_delta().set("/pipelines/p/source/mysql/heartbeat", json!("4294967s"))
        }),
        case("V-121", Error, "defaults mysql heartbeat 0s", || {
            mysql_delta().set("/defaults/source/mysql/heartbeat", json!("0s"))
        }),
        case("V-119", Error, "merge memory 1MiB", || {
            pg_delta().set("/pipelines/p/sink/delta/merge_memory_limit", json!("1MiB"))
        }),
        case("V-119", Silent, "merge memory 16MiB", || {
            pg_delta().set("/pipelines/p/sink/delta/merge_memory_limit", json!("16MiB"))
        }),
        case("V-119", Silent, "merge memory null", || {
            pg_delta().set("/pipelines/p/sink/delta/merge_memory_limit", json!(null))
        }),
        case("V-118", Error, "snapshot timeout 9999ms", || {
            pg_delta().set("/pipelines/p/source/timeouts/snapshot", json!("9999ms"))
        }),
        case("V-118", Error, "defaults snapshot timeout 5s", || {
            pg_delta().set("/defaults/source/timeouts/snapshot", json!("5s"))
        }),
        case(
            "V-118",
            Error,
            "defaults 5s, pipeline overrides to 20s",
            || {
                pg_delta()
                    .set("/defaults/source/timeouts/snapshot", json!("5s"))
                    .set("/pipelines/p/source/timeouts/snapshot", json!("20s"))
            },
        ),
        case("V-112", Error, "no attempts", || {
            pg_iceberg().set(
                "/pipelines/p/sink/iceberg/catalog/retry/max_attempts",
                json!(0),
            )
        }),
        case("V-112", Error, "base above default max", || {
            pg_iceberg().set(
                "/pipelines/p/sink/iceberg/catalog/retry/base_backoff",
                json!("1m"),
            )
        }),
        case("V-112", Silent, "base equals max", || {
            pg_iceberg().set(
                "/pipelines/p/sink/iceberg/catalog/retry",
                json!({"base_backoff": "5s", "max_backoff": "5s"}),
            )
        }),
        // reserved values and v1 rejections
        case("V-075", Error, "kubernetes lock", || {
            pg_delta().set("/globals/cluster/lock_backend", json!("kubernetes"))
        }),
        case("V-075", Silent, "storage lock", || {
            pg_delta().set("/globals/cluster/lock_backend", json!("storage"))
        }),
        case("V-088", Error, "unity catalog", || {
            pg_delta().set("/pipelines/p/sink/delta/catalog/type", json!("unity"))
        }),
        case("V-088", Silent, "no catalog", || {
            pg_delta().set("/pipelines/p/sink/delta/catalog/type", json!("none"))
        }),
        case("V-089", Error, "append", || {
            pg_delta().set("/pipelines/p/sink/write_mode", json!("append"))
        }),
        case("V-089", Silent, "changelog", || {
            pg_delta().set("/pipelines/p/sink/write_mode", json!("changelog"))
        }),
        case("V-089", Silent, "mirror", || {
            pg_delta().set("/pipelines/p/sink/write_mode", json!("mirror"))
        }),
        case("V-142", Error, "orc", || {
            pg_object().set("/pipelines/p/sink/object_store/encoding", json!("orc"))
        }),
        case("V-142", Silent, "csv", || {
            pg_object().set("/pipelines/p/sink/object_store/encoding", json!("csv"))
        }),
        case("V-143", Error, "brotli", || {
            pg_object().set(
                "/pipelines/p/sink/object_store/compression",
                json!("brotli"),
            )
        }),
        case("V-092", Error, "column mapping name", || {
            pg_delta().set("/pipelines/p/sink/delta/column_mapping", json!("name"))
        }),
        case("V-092", Silent, "column mapping none", || {
            pg_delta().set("/pipelines/p/sink/delta/column_mapping", json!("none"))
        }),
        case("V-115", Error, "hive block", || {
            catalog(json!({"hive": {"url": "thrift://hms:9083"}}))
        }),
        case("V-115", Silent, "glue block", || {
            catalog(json!({"glue": {"name": "123456789012"}}))
        }),
        case("V-116", Error, "rest sigv4", || {
            pg_iceberg().set(
                "/pipelines/p/sink/iceberg/catalog/rest/auth",
                json!("sigv4"),
            )
        }),
        case("V-116", Silent, "rest bearer", || {
            pg_iceberg()
                .set(
                    "/pipelines/p/sink/iceberg/catalog/rest/auth",
                    json!("bearer"),
                )
                .set("/pipelines/p/sink/iceberg/catalog/rest/token", json!("t"))
        }),
    ]
}

/// Pipelines `p` and `q` on one markers topic (`q` takes `p`'s prefix), `p` on `p_brokers` and
/// `q` on `q_brokers`.
fn two_kafka_pipelines(p_brokers: Value, q_brokers: Value) -> Value {
    let mut b = pg_kafka();
    let p = b["pipelines"]["p"].clone();
    b = b.set("/pipelines/q", p).set("/pipelines/q/id", json!("q"));
    b.set("/pipelines/q/sink/prefix", json!("p"))
        .set("/pipelines/q/source/postgres/slot", json!("q_slot"))
        .set("/pipelines/q/source/postgres/publication", json!("q_pub"))
        .set("/pipelines/p/sink/kafka/brokers", p_brokers)
        .set("/pipelines/q/sink/kafka/brokers", q_brokers)
}
