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

    /// A topic to create: `(name, partitions, topic configs)`.
    pub type TopicSpec<'a> = (&'a str, i32, &'a [(&'a str, &'a str)]);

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

    /// Like [`producer`], with config overrides applied last (e.g. `transaction.timeout.ms`).
    pub fn producer_with(
        brokers: &str,
        txn_id: &str,
        overrides: &[(&str, &str)],
    ) -> Result<FutureProducer> {
        let mut c = ClientConfig::new();
        c.set("bootstrap.servers", brokers)
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set("partitioner", "murmur2_random")
            .set("transactional.id", txn_id)
            .set("transaction.timeout.ms", "60000");
        for (k, v) in overrides {
            c.set(*k, *v);
        }
        Ok(c.create()?)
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

    /// Every `(key, value)` of partition 0, read from the beginning up to the partition's high
    /// watermark (the last stable offset for `read_committed`), fetched first. The end is judged by
    /// the consumer's position, so aborted and control records, which the consumer doesn't
    /// return, still count. A 30 s deadline that passes first is an error. Also returns the time
    /// from assign to the end.
    pub fn read_records(
        brokers: &str,
        isolation: &str,
        topic: &str,
    ) -> Result<(Vec<(String, String)>, Duration)> {
        use rdkafka::consumer::Consumer;
        use rdkafka::{Message, Offset, TopicPartitionList};
        let t = Duration::from_secs(30);
        let c = consumer(brokers, isolation)?;
        let (_, high) = c.fetch_watermarks(topic, 0, t)?;
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(topic, 0, Offset::Beginning)?;
        let start = std::time::Instant::now();
        c.assign(&tpl)?;
        let mut out = Vec::new();
        let mut next = 0i64;
        while next < high {
            if start.elapsed() > t {
                return Err(anyhow!(
                    "{isolation} read of {topic} stopped at {next} before the watermark {high}"
                ));
            }
            if let Some(m) = c.poll(Duration::from_millis(200)) {
                let m = m?;
                out.push((
                    String::from_utf8_lossy(m.key().unwrap_or_default()).into_owned(),
                    String::from_utf8_lossy(m.payload().unwrap_or_default()).into_owned(),
                ));
                next = next.max(m.offset() + 1);
            }
            if let Ok(pos) = c.position()
                && let Some(Offset::Offset(o)) = pos.elements().first().map(|e| e.offset())
            {
                next = next.max(o);
            }
        }
        Ok((out, start.elapsed()))
    }

    /// Topics a probe created; deleted on `Drop`, so a failed probe leaves none behind.
    pub struct Topics {
        brokers: String,
        names: Vec<String>,
    }

    impl Topics {
        /// Creates each `(name, partitions)` topic (replication factor 1).
        pub async fn create(brokers: &str, topics: &[(&str, i32)]) -> Result<Self> {
            let with: Vec<TopicSpec> = topics.iter().map(|(n, p)| (*n, *p, &[][..])).collect();
            Self::create_with(brokers, &with).await
        }

        /// Creates each `(name, partitions, topic configs)` topic (replication factor 1).
        pub async fn create_with(brokers: &str, topics: &[TopicSpec<'_>]) -> Result<Self> {
            let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
                .set("bootstrap.servers", brokers)
                .create()?;
            let new: Vec<NewTopic> = topics
                .iter()
                .map(|(n, p, cfg)| {
                    let mut t = NewTopic::new(n, *p, TopicReplication::Fixed(1));
                    for (k, v) in cfg.iter() {
                        t = t.set(k, v);
                    }
                    t
                })
                .collect();
            let guard = Self {
                brokers: brokers.to_string(),
                names: topics.iter().map(|(n, _, _)| n.to_string()).collect(),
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
