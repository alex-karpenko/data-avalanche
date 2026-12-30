//! The E2E suite's Kafka client (M20g): test-infra's broker and schema registry, read as a
//! consumer reads them (`read_committed`), and each test's topics deleted at its cleanup, a failed one's at its next start.

use std::collections::BTreeMap;
use std::time::Duration;

use rdkafka::admin::{AdminClient, AdminOptions, ResourceSpecifier};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};
use serde_json::Value;

use crate::harness::{E2e, KAFKA, eventually};

/// test-infra's Connect (profile `connect`), its REST API.
pub const CONNECT: &str = "http://127.0.0.1:58083";

/// test-infra's schema registry.
pub const REGISTRY: &str = "http://127.0.0.1:58081";

/// test-infra's schema registry as its other containers reach it (Debezium's converters).
pub const REGISTRY_IN_DOCKER: &str = "http://schema-registry:8081";

/// test-infra's broker as its other containers reach it (Debezium).
pub const KAFKA_IN_DOCKER: &str = "kafka:19094";

/// test-infra's broker and registry containers.
pub const KAFKA_CONTAINER: &str = "data-avalanche-test-kafka-1";
pub const REGISTRY_CONTAINER: &str = "data-avalanche-test-schema-registry-1";

/// `docker <args>`, which must succeed: its output.
pub fn docker(args: &[&str]) -> String {
    let out = std::process::Command::new("docker")
        .args(args)
        .output()
        .expect("docker runs");
    assert!(
        out.status.success(),
        "docker {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// `kafka-acls.sh <args>` in test-infra's broker, on its PLAINTEXT listener (whose principal,
/// `ANONYMOUS`, is a super user: `kafka-tls.sh`).
///
/// # Panics
/// When the broker runs without an authorizer (started from a checkout before M21d), saying so.
pub fn acls(args: &[&str]) {
    let out = std::process::Command::new("docker")
        .args([
            "exec",
            KAFKA_CONTAINER,
            "/opt/kafka/bin/kafka-acls.sh",
            "--bootstrap-server",
            "localhost:59092",
        ])
        .args(args)
        .output()
        .expect("docker runs");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !text.contains("SecurityDisabledException"),
        "test-infra's kafka runs without an authorizer: start it again from a checkout with M21d's kafka-tls.sh"
    );
    assert!(out.status.success(), "kafka-acls.sh {args:?}: {text}");
}

/// The registry stopped until dropped, on every path out of the test; dropped, it is started
/// again and answers.
pub struct RegistryDown;

impl RegistryDown {
    pub fn new() -> Self {
        docker(&["stop", REGISTRY_CONTAINER]);
        Self
    }
}

impl Drop for RegistryDown {
    fn drop(&mut self) {
        // Dropped while a test's assertion unwinds, a panic here would abort the whole binary:
        // then best effort, and say what failed.
        let unwinding = std::thread::panicking();
        let started = std::process::Command::new("docker")
            .args(["start", REGISTRY_CONTAINER])
            .output();
        if !started.as_ref().is_ok_and(|o| o.status.success()) {
            let message = format!("the registry's container didn't start: {started:?}");
            if unwinding {
                eprintln!("{message}");
                return;
            }
            panic!("{message}");
        }
        for _ in 0..120 {
            let up = std::process::Command::new("curl")
                .args(["-sf", &format!("{REGISTRY}/subjects")])
                .stdout(std::process::Stdio::null())
                .status()
                .is_ok_and(|s| s.success());
            if up {
                return;
            }
            std::thread::sleep(Duration::from_millis(500));
        }
        if unwinding {
            eprintln!("the registry doesn't answer after its start");
        } else {
            panic!("the registry doesn't answer after its start");
        }
    }
}

/// A message's key and value, as bytes; `None` for a null.
pub type Raw = (Option<Vec<u8>>, Option<Vec<u8>>);

fn client() -> ClientConfig {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", KAFKA);
    c
}

/// `topic`'s committed messages, in order; none while it doesn't exist. test-infra's broker
/// gives a new topic one partition, so the order is the sink's. A read that doesn't reach the
/// partition's end in time is read again, never returned short: after three, it fails loudly.
pub fn raw(topic: &str) -> Vec<Raw> {
    for attempt in 1..=3 {
        if let Some(messages) = read_once(topic) {
            return messages;
        }
        eprintln!("{topic}: no end in 20 s (read {attempt} of 3)");
    }
    panic!("{topic}: no end in 20 s, three times");
}

/// One read of `topic` from the beginning; `None` if no end came in 20 s.
fn read_once(topic: &str) -> Option<Vec<Raw>> {
    let consumer: BaseConsumer = client()
        .set("group.id", "e2e")
        .set("enable.auto.commit", "false")
        .set("isolation.level", "read_committed")
        .set("enable.partition.eof", "true")
        .create()
        .expect("a consumer");
    let meta = consumer
        .fetch_metadata(Some(topic), Duration::from_secs(10))
        .expect("the broker's metadata");
    match meta.topics().first() {
        Some(t) if t.error().is_none() && !t.partitions().is_empty() => {
            assert_eq!(t.partitions().len(), 1, "{topic}: one partition");
        }
        _ => return Some(vec![]),
    }
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, 0, Offset::Beginning)
        .expect("partition 0");
    consumer.assign(&tpl).expect("assigned");
    let mut out = vec![];
    loop {
        match consumer.poll(Duration::from_secs(20)) {
            None => return None,
            Some(Err(KafkaError::PartitionEOF(_))) => return Some(out),
            Some(Err(e)) => panic!("{topic}: {e}"),
            Some(Ok(m)) => out.push((m.key().map(<[u8]>::to_vec), m.payload().map(<[u8]>::to_vec))),
        }
    }
}

/// The messages `topic` holds over all its partitions, by their high watermarks: a count for a
/// topic written without transactions (Debezium's), whose offsets hold no commit markers. `0`
/// while it doesn't exist.
pub fn count(topic: &str) -> i64 {
    let consumer: BaseConsumer = client().create().expect("a client");
    let meta = consumer
        .fetch_metadata(Some(topic), Duration::from_secs(10))
        .expect("the broker's metadata");
    let Some(t) = meta.topics().first().filter(|t| t.error().is_none()) else {
        return 0;
    };
    t.partitions()
        .iter()
        .map(|p| {
            let (low, high) = consumer
                .fetch_watermarks(topic, p.id(), Duration::from_secs(10))
                .expect("the watermarks");
            high - low
        })
        .sum()
}

/// A JSON message's key or value without its schema (`sink.kafka.schemas` is on by default).
pub fn payload(bytes: &[u8]) -> Value {
    let v: Value = serde_json::from_slice(bytes).expect("a JSON message");
    v["payload"].clone()
}

/// `topic`'s JSON messages as (key, value) payloads, in order; a tombstone's value `None`.
pub fn json(topic: &str) -> Vec<(Value, Option<Value>)> {
    raw(topic)
        .into_iter()
        .map(|(k, v)| {
            (
                payload(&k.expect("a keyed message")),
                v.as_deref().map(payload),
            )
        })
        .collect()
}

/// A changelog topic's events as (`op`, `id`), in order; tombstones left out.
pub fn events(e: &E2e, table: &str) -> Vec<(String, i64)> {
    json(&e.topic(table))
        .into_iter()
        .filter_map(|(k, v)| {
            let op = v?["op"].as_str().expect("an op").to_owned();
            Some((op, k["id"].as_i64().expect("an id")))
        })
        .collect()
}

/// An upsert topic as a compacting reader keeps it: each key's last value, `None` after a
/// tombstone.
pub fn last(topic: &str) -> BTreeMap<i64, Option<Value>> {
    json(topic)
        .into_iter()
        .map(|(k, v)| (k["id"].as_i64().expect("an id"), v))
        .collect()
}

/// `topic`'s `cleanup.policy`, as the broker describes it.
pub async fn cleanup_policy(topic: &str) -> String {
    let admin: AdminClient<DefaultClientContext> = client().create().expect("an admin client");
    let described = admin
        .describe_configs([&ResourceSpecifier::Topic(topic)], &AdminOptions::new())
        .await
        .expect("the topic described");
    let config = described
        .into_iter()
        .next()
        .expect("one resource")
        .expect("the topic's settings");
    config
        .get("cleanup.policy")
        .and_then(|c| c.value.clone())
        .expect("a cleanup.policy")
}

/// Whether `name`, a topic, a subject or a connector, is of a run of `test`: its prefix is
/// `e2e_<test>_<12 hex digits>` ([`E2e::topic_prefix`]), and no other test's.
fn of_a_run(name: &str, test: &str) -> bool {
    name.strip_prefix("e2e_")
        .and_then(|n| n.strip_prefix(test))
        .and_then(|n| n.strip_prefix('_'))
        .is_some_and(|n| {
            let run = n.bytes().take_while(u8::is_ascii_hexdigit).count();
            run == 12 && matches!(n.as_bytes().get(12), None | Some(b'.' | b'_' | b'-'))
        })
}

/// Deletes what failed runs of `test` left: their Debezium connectors first, since a running one
/// creates its topics again, then their topics and subjects. The E2E runs never overlap, so any
/// is a leftover when a test starts ([`E2e::new`]).
pub async fn delete_leftovers(test: &str) {
    delete_connectors_where(|c| of_a_run(c, test)).await;
    delete_topics_where(|t| of_a_run(t, test)).await;
    delete_subjects_where(|s| of_a_run(s, test)).await;
}

/// Deletes the connectors of test-infra's Connect that `which` picks, and waits until they're
/// gone. Nothing when Connect doesn't answer: it runs no connector then.
async fn delete_connectors_where(which: impl Fn(&str) -> bool) {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("an HTTP client");
    let Ok(listed) = http.get(format!("{CONNECT}/connectors")).send().await else {
        return;
    };
    let Ok(text) = listed.text().await else {
        return;
    };
    let Ok(connectors) = serde_json::from_str::<Vec<String>>(&text) else {
        return;
    };
    for name in connectors.iter().filter(|c| which(c)) {
        let url = format!("{CONNECT}/connectors/{name}");
        let _ = http.delete(&url).send().await;
        eventually(
            "the leftover connector is gone",
            Duration::from_secs(30),
            async || {
                http.get(&url)
                    .send()
                    .await
                    .is_ok_and(|r| r.status() == reqwest::StatusCode::NOT_FOUND)
            },
        )
        .await;
    }
}

/// Deletes every topic whose name starts with `prefix`: a test's tables' and its markers topic
/// ([`E2e::cleanup`]).
pub async fn delete_topics(prefix: &str) {
    delete_topics_where(|t| t.starts_with(prefix)).await;
}

async fn delete_topics_where(which: impl Fn(&str) -> bool) {
    let consumer: BaseConsumer = client().create().expect("a client");
    let meta = consumer
        .fetch_metadata(None, Duration::from_secs(10))
        .expect("the broker's metadata");
    let topics: Vec<String> = meta
        .topics()
        .iter()
        .map(|t| t.name().to_owned())
        .filter(|t| which(t))
        .collect();
    if topics.is_empty() {
        return;
    }
    let admin: AdminClient<DefaultClientContext> = client().create().expect("an admin client");
    let names: Vec<&str> = topics.iter().map(String::as_str).collect();
    for r in admin
        .delete_topics(&names, &AdminOptions::new())
        .await
        .expect("the topics deleted")
    {
        match r {
            // Already gone, or being deleted.
            Ok(_) | Err((_, RDKafkaErrorCode::UnknownTopicOrPartition)) => {}
            Err((t, e)) => panic!("{t} isn't deleted: {e}"),
        }
    }
}

/// Deletes every registry subject whose name starts with `prefix` (a topic's `-key` and
/// `-value`): soft, then permanently, so a run leaves none behind. What the registry doesn't
/// answer or doesn't know is left: a test that never used it has none.
pub async fn delete_subjects(prefix: &str) {
    delete_subjects_where(|s| s.starts_with(prefix)).await;
}

async fn delete_subjects_where(which: impl Fn(&str) -> bool) {
    let http = reqwest::Client::new();
    let Ok(listed) = http.get(format!("{REGISTRY}/subjects")).send().await else {
        return;
    };
    let Ok(text) = listed.text().await else {
        return;
    };
    let Ok(subjects) = serde_json::from_str::<Vec<String>>(&text) else {
        return;
    };
    for subject in subjects.iter().filter(|s| which(s)) {
        for suffix in ["", "?permanent=true"] {
            let _ = http
                .delete(format!("{REGISTRY}/subjects/{subject}{suffix}"))
                .send()
                .await;
        }
    }
}

/// A registry GET's answer, as JSON.
pub async fn registry(path: &str) -> Value {
    let text = reqwest::get(format!("{REGISTRY}{path}"))
        .await
        .expect("the registry answers")
        .text()
        .await
        .expect("its answer");
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("{path}: {e}: {text}"))
}

#[cfg(test)]
mod tests {
    use super::of_a_run;

    #[test]
    fn a_leftover_is_of_the_test_s_own_runs() {
        for name in [
            "e2e_ksrc_0123456789ab.e2e_ksrc.items",
            "e2e_ksrc_0123456789ab_out.e2e_ksrc.items-value",
            "e2e_ksrc_0123456789ab._data_avalanche_markers",
            // Debezium's record of the DDL, on MySQL and MariaDB.
            "e2e_ksrc_0123456789ab_history",
            "e2e_ksrc_0123456789ab-x",
            "e2e_ksrc_0123456789ab",
        ] {
            assert!(of_a_run(name, "ksrc"), "{name}");
        }
        for name in [
            "e2e_ksrc_up_0123456789ab.e2e_ksrc_up.items",
            "e2e_ksrcs_0123456789ab.x.items",
            "e2e_ksrc_0123456789abc.x.items",
            "e2e_ksrc_0123.x.items",
            "shop.public.orders",
            "_schemas",
        ] {
            assert!(!of_a_run(name, "ksrc"), "{name}");
        }
    }
}
