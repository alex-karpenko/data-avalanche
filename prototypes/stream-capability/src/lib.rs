//! Capability probes; the code is in `tests/`, gated by features (see Cargo.toml).

/// Helpers for the Kafka probes (K1, K2, ...): the three brokers of `compose.yaml`.
#[cfg(feature = "kafka")]
pub mod kafka {
    use std::time::Duration;

    use anyhow::{Result, anyhow};
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use rdkafka::client::DefaultClientContext;
    use rdkafka::config::ClientConfig;
    use rdkafka::consumer::BaseConsumer;
    use rdkafka::producer::FutureProducer;

    /// `(name, bootstrap address)` of the three brokers in `compose.yaml`.
    pub const BROKERS: [(&str, &str); 3] = [
        ("kafka-44", "localhost:59244"),
        ("kafka-39", "localhost:59239"),
        ("redpanda", "localhost:59226"),
    ];

    /// A transactional, idempotent producer (`acks=all`, `murmur2_random`).
    pub fn producer(brokers: &str, txn_id: &str) -> Result<FutureProducer> {
        Ok(ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set("partitioner", "murmur2_random")
            .set("transactional.id", txn_id)
            .set("transaction.timeout.ms", "60000")
            .create()?)
    }

    /// A consumer with a unique group, no auto-commit; `isolation` is `read_committed` or
    /// `read_uncommitted`. Probes assign partitions directly.
    pub fn consumer(brokers: &str, isolation: &str) -> Result<BaseConsumer> {
        Ok(ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", format!("probe-{}", uuid_like()))
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .set("isolation.level", isolation)
            .create()?)
    }

    /// A unique-enough suffix for names (nanoseconds since the epoch, hex).
    pub fn uuid_like() -> String {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        format!("{n:x}")
    }

    /// Topics a probe created; deleted on `Drop`, so a failed probe leaves none behind.
    pub struct Topics {
        brokers: String,
        names: Vec<String>,
    }

    impl Topics {
        /// Creates each `(name, partitions)` topic (replication factor 1).
        pub async fn create(brokers: &str, topics: &[(&str, i32)]) -> Result<Self> {
            let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
                .set("bootstrap.servers", brokers)
                .create()?;
            let new: Vec<NewTopic> = topics
                .iter()
                .map(|(n, p)| NewTopic::new(n, *p, TopicReplication::Fixed(1)))
                .collect();
            let guard = Self {
                brokers: brokers.to_string(),
                names: topics.iter().map(|(n, _)| n.to_string()).collect(),
            };
            let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(30)));
            for r in admin.create_topics(new.iter(), &opts).await? {
                r.map_err(|(t, e)| anyhow!("create {t}: {e}"))?;
            }
            Ok(guard)
        }
    }

    impl Drop for Topics {
        fn drop(&mut self) {
            let brokers = self.brokers.clone();
            let names = self.names.clone();
            // Drop can't await: finish on a plain thread with its own runtime.
            let _ = std::thread::spawn(move || {
                let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                else {
                    return;
                };
                rt.block_on(async {
                    let Ok(admin) = ClientConfig::new()
                        .set("bootstrap.servers", &brokers)
                        .create::<AdminClient<DefaultClientContext>>()
                    else {
                        return;
                    };
                    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
                    let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(30)));
                    let _ = admin.delete_topics(&refs, &opts).await;
                });
            })
            .join();
        }
    }
}
