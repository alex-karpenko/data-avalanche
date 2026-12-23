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

/// Helpers for probe K7: Debezium Connect's REST API, raw topic reads, the registry's subjects,
/// and cleanup by name prefix (every K7 name starts with `k7`).
#[cfg(feature = "k7")]
pub mod k7 {
    use std::time::Duration;

    use anyhow::{Result, anyhow, bail};
    use rdkafka::admin::{AdminClient, AdminOptions};
    use rdkafka::client::DefaultClientContext;
    use rdkafka::config::ClientConfig;
    use serde_json::{Value, json};

    pub const CONNECT: &str = "http://localhost:58083";
    pub const REGISTRY: &str = "http://localhost:58081";
    /// Kafka 4.4 from the host; Connect and the registry reach it as `kafka-44:19092`.
    pub const BROKER: &str = "localhost:59244";

    /// A Kafka message: key and value, `None` for a null (a tombstone's value).
    pub type Message = (Option<Vec<u8>>, Option<Vec<u8>>);

    /// A message's headers, in order: each name and its value (`None` for a null).
    pub type Headers = Vec<(String, Option<Vec<u8>>)>;

    /// Kafka Connect's REST API.
    pub struct Connect {
        http: reqwest::Client,
    }

    impl Default for Connect {
        fn default() -> Self {
            Self::new()
        }
    }

    impl Connect {
        pub fn new() -> Self {
            Self {
                http: reqwest::Client::new(),
            }
        }

        /// Creates connector `name` stopped, clears the offsets a connector of that name left in
        /// Connect's offset topic (a resumed MySQL connector would read the binlog from there),
        /// then resumes it.
        pub async fn start(&self, name: &str, config: Value) -> Result<()> {
            // What an earlier run left; a failure shows in the create below.
            let _ = self.remove(name).await;
            let r = self
                .http
                .post(format!("{CONNECT}/connectors"))
                .json(&json!({ "name": name, "config": config, "initial_state": "STOPPED" }))
                .send()
                .await?;
            if !r.status().is_success() {
                bail!("create {name}: {} {}", r.status(), r.text().await?);
            }
            self.reset_offsets(name).await?;
            let r = self
                .http
                .put(format!("{CONNECT}/connectors/{name}/resume"))
                .send()
                .await?;
            if !r.status().is_success() {
                bail!("resume {name}: {} {}", r.status(), r.text().await?);
            }
            Ok(())
        }

        /// `DELETE …/offsets`, retried while the connector is still stopping.
        async fn reset_offsets(&self, name: &str) -> Result<()> {
            let mut last = String::new();
            for _ in 0..30 {
                let r = self
                    .http
                    .delete(format!("{CONNECT}/connectors/{name}/offsets"))
                    .send()
                    .await?;
                if r.status().is_success() {
                    return Ok(());
                }
                last = format!("{} {}", r.status(), r.text().await?);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            bail!("reset the offsets of {name}: {last}")
        }

        /// Waits until the connector and its task run; a failed task is an error with its trace.
        pub async fn wait_running(&self, name: &str, timeout: Duration) -> Result<()> {
            let deadline = tokio::time::Instant::now() + timeout;
            loop {
                let s: Value = self
                    .http
                    .get(format!("{CONNECT}/connectors/{name}/status"))
                    .send()
                    .await?
                    .json()
                    .await?;
                let tasks = s["tasks"].as_array().cloned().unwrap_or_default();
                if let Some(t) = tasks.iter().find(|t| t["state"] == "FAILED") {
                    bail!("{name}'s task failed: {}", t["trace"]);
                }
                if s["connector"]["state"] == "RUNNING"
                    && !tasks.is_empty()
                    && tasks.iter().all(|t| t["state"] == "RUNNING")
                {
                    return Ok(());
                }
                if tokio::time::Instant::now() > deadline {
                    bail!("{name} not running after {timeout:?}: {s}");
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }

        /// Stops the connector, clears its offsets and deletes it; a connector that doesn't
        /// exist is left alone. Every step is tried, its outcome printed; a failed one fails the
        /// removal at the end.
        pub async fn remove(&self, name: &str) -> Result<()> {
            let url = format!("{CONNECT}/connectors/{name}");
            if !self.http.get(&url).send().await?.status().is_success() {
                return Ok(());
            }
            let _ = self.http.put(format!("{url}/stop")).send().await;
            let reset = self.reset_offsets(name).await;
            if let Err(e) = &reset {
                println!("cleanup: {e}");
            }
            let r = self.http.delete(&url).send().await?;
            println!("cleanup DELETE connector {name}: {}", r.status());
            if !r.status().is_success() {
                bail!("delete connector {name}: {}", r.status());
            }
            reset
        }

        /// The state of the connector's task (`RUNNING`, `FAILED`, …; `NONE` before it has one)
        /// and, for a failed one, its trace.
        pub async fn task_state(&self, name: &str) -> Result<(String, Option<String>)> {
            let s: Value = self
                .http
                .get(format!("{CONNECT}/connectors/{name}/status"))
                .send()
                .await?
                .json()
                .await?;
            let Some(t) = s["tasks"].as_array().and_then(|t| t.first()) else {
                return Ok(("NONE".into(), None));
            };
            let state = t["state"].as_str().unwrap_or("NONE").to_string();
            let trace = t["trace"].as_str().map(str::to_string);
            Ok((state, trace))
        }

        /// The connectors whose name starts with `prefix`.
        pub async fn named(&self, prefix: &str) -> Result<Vec<String>> {
            let all: Vec<String> = self
                .http
                .get(format!("{CONNECT}/connectors"))
                .send()
                .await?
                .json()
                .await?;
            Ok(all.into_iter().filter(|n| n.starts_with(prefix)).collect())
        }
    }

    /// Every message of `topic`'s partition 0, read once its high watermark reaches `at_least`
    /// and has stayed put for 3 s more (Debezium has nothing more to send), within `timeout`.
    /// Fewer than `at_least` by then is an error that says how many arrived.
    pub async fn read_topic(topic: &str, at_least: i64, timeout: Duration) -> Result<Vec<Message>> {
        let read = read_topic_headers(topic, at_least, timeout).await?;
        Ok(read.into_iter().map(|(m, _)| m).collect())
    }

    /// [`read_topic`], each message with its headers.
    pub async fn read_topic_headers(
        topic: &str,
        at_least: i64,
        timeout: Duration,
    ) -> Result<Vec<(Message, Headers)>> {
        let topic = topic.to_string();
        tokio::task::spawn_blocking(move || read_blocking(&topic, at_least, timeout)).await?
    }

    /// A topic's state while `read_topic` waits for it.
    enum Mark {
        /// Not created yet (Debezium creates it with its first message).
        Missing,
        High(i64),
        /// A metadata or watermark error, retried until the timeout.
        Failed(String),
    }

    /// `topic`'s high watermark. A topic of more than one partition is an error: the reads are
    /// of partition 0.
    fn watermark(c: &rdkafka::consumer::BaseConsumer, topic: &str, t: Duration) -> Result<Mark> {
        use rdkafka::consumer::Consumer;
        use rdkafka::types::RDKafkaRespErr;
        let md = match c.fetch_metadata(Some(topic), t) {
            Ok(md) => md,
            Err(e) => return Ok(Mark::Failed(format!("metadata: {e}"))),
        };
        let Some(m) = md.topics().iter().find(|m| m.name() == topic) else {
            return Ok(Mark::Missing);
        };
        match m.error() {
            Some(RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART) => {
                return Ok(Mark::Missing);
            }
            Some(e) => return Ok(Mark::Failed(format!("metadata: {e:?}"))),
            None => {}
        }
        match m.partitions().len() {
            0 => Ok(Mark::Missing),
            1 => Ok(match c.fetch_watermarks(topic, 0, t) {
                Ok((_, high)) => Mark::High(high),
                Err(e) => Mark::Failed(format!("watermarks: {e}")),
            }),
            n => bail!("{topic} has {n} partitions; the probe reads partition 0 only"),
        }
    }

    fn read_blocking(
        topic: &str,
        at_least: i64,
        timeout: Duration,
    ) -> Result<Vec<(Message, Headers)>> {
        use rdkafka::consumer::{BaseConsumer, Consumer};
        use rdkafka::message::Headers as _;
        use rdkafka::{Message as _, Offset, TopicPartitionList};
        let c: BaseConsumer = crate::kafka::consumer(BROKER, "read_committed")?;
        let start = std::time::Instant::now();
        let t = Duration::from_secs(10);
        let (mut high, mut last_error) = (-1, None);
        loop {
            match watermark(&c, topic, t)? {
                Mark::High(h) if h >= at_least => {
                    std::thread::sleep(Duration::from_secs(3));
                    match watermark(&c, topic, t)? {
                        Mark::High(again) if again == h => {
                            high = h;
                            break;
                        }
                        Mark::Failed(e) => last_error = Some(e),
                        _ => {}
                    }
                }
                Mark::High(h) => high = h,
                Mark::Missing => {}
                Mark::Failed(e) => last_error = Some(e),
            }
            if start.elapsed() > timeout {
                let last = last_error
                    .map(|e| format!("; last error: {e}"))
                    .unwrap_or_default();
                bail!("{topic}: {high} messages after {timeout:?}, expected {at_least}{last}");
            }
            std::thread::sleep(Duration::from_millis(500));
        }
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(topic, 0, Offset::Beginning)?;
        c.assign(&tpl)?;
        let mut out = Vec::new();
        let mut next = 0i64;
        while next < high {
            if start.elapsed() > timeout + Duration::from_secs(30) {
                bail!("{topic}: read stopped at {next} before the watermark {high}");
            }
            if let Some(m) = c.poll(Duration::from_millis(200)) {
                let m = m?;
                let headers = m
                    .headers()
                    .map(|h| {
                        h.iter()
                            .map(|h| (h.key.to_string(), h.value.map(<[u8]>::to_vec)))
                            .collect()
                    })
                    .unwrap_or_default();
                out.push((
                    (m.key().map(<[u8]>::to_vec), m.payload().map(<[u8]>::to_vec)),
                    headers,
                ));
                next = next.max(m.offset() + 1);
            }
        }
        Ok(out)
    }

    fn admin() -> Result<AdminClient<DefaultClientContext>> {
        Ok(ClientConfig::new()
            .set("bootstrap.servers", BROKER)
            .create()?)
    }

    /// The topics whose name starts with `prefix`.
    pub fn topics(prefix: &str) -> Result<Vec<String>> {
        let md = admin()?
            .inner()
            .fetch_metadata(None, Duration::from_secs(10))?;
        Ok(md
            .topics()
            .iter()
            .map(|t| t.name().to_string())
            .filter(|n| n.starts_with(prefix))
            .collect())
    }

    /// Deletes every topic whose name starts with `prefix`, each printed; fails at the end if a
    /// deletion did.
    pub async fn delete_topics(prefix: &str) -> Result<()> {
        let names = topics(prefix)?;
        if names.is_empty() {
            return Ok(());
        }
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(30)));
        let mut failed = Vec::new();
        for r in admin()?.delete_topics(&refs, &opts).await? {
            match r {
                Ok(t) => println!("cleanup: deleted topic {t}"),
                Err((t, e)) => {
                    println!("cleanup: delete topic {t}: {e}");
                    failed.push(t);
                }
            }
        }
        match failed.is_empty() {
            true => Ok(()),
            false => bail!("topics not deleted: {failed:?}"),
        }
    }

    /// The registry's latest schema of `subject`, with its id; `None` when there is none.
    pub async fn subject_schema(subject: &str) -> Result<Option<(u32, String)>> {
        let r = reqwest::get(format!("{REGISTRY}/subjects/{subject}/versions/latest")).await?;
        if r.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let body: Value = r.json().await?;
        let id = body["id"]
            .as_u64()
            .ok_or_else(|| anyhow!("{subject}: {body}"))?;
        let schema = body["schema"]
            .as_str()
            .ok_or_else(|| anyhow!("{subject}: {body}"))?;
        Ok(Some((id as u32, schema.to_string())))
    }

    /// Registers `schema` (Avro, as JSON text) under `subject`; returns the registry's id.
    pub async fn register_schema(subject: &str, schema: &str) -> Result<u32> {
        let r = reqwest::Client::new()
            .post(format!("{REGISTRY}/subjects/{subject}/versions"))
            .header("content-type", "application/vnd.schemaregistry.v1+json")
            .json(&json!({ "schema": schema }))
            .send()
            .await?;
        let status = r.status();
        let body: Value = r.json().await?;
        let id = body["id"]
            .as_u64()
            .ok_or_else(|| anyhow!("register {subject}: {status} {body}"))?;
        Ok(u32::try_from(id)?)
    }

    /// Whether consumer group `group` has committed `records` on `topic`, a topic of one
    /// partition written in one transaction from offset 0: its committed offset is `records`, one
    /// past the last record. (The high watermark is one further, past the transaction's commit
    /// marker, which a consumer's committed offset doesn't pass.) And the `committed/records`
    /// text, with the watermark.
    pub fn group_at_end(group: &str, topic: &str, records: i64) -> Result<(bool, String)> {
        use rdkafka::consumer::{BaseConsumer, Consumer};
        use rdkafka::{Offset, TopicPartitionList};
        let t = Duration::from_secs(10);
        // Not subscribed: it reads the group's committed offsets without joining it.
        let c: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", BROKER)
            .set("group.id", group)
            .set("enable.auto.commit", "false")
            .create()?;
        let md = c.fetch_metadata(Some(topic), t)?;
        let partitions = md
            .topics()
            .iter()
            .find(|m| m.name() == topic)
            .map_or(0, |m| m.partitions().len());
        if partitions != 1 {
            bail!("{topic} has {partitions} partitions; the check is of one");
        }
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition(topic, 0);
        let committed = c.committed_offsets(tpl, t)?;
        let at = match committed.find_partition(topic, 0).map(|e| e.offset()) {
            Some(Offset::Offset(o)) => Some(o),
            _ => None,
        };
        let (_, high) = c.fetch_watermarks(topic, 0, t)?;
        let text = format!(
            "{}/{records} (high watermark {high})",
            at.map_or("none".to_string(), |o| o.to_string())
        );
        Ok((at == Some(records), text))
    }

    /// The consumer groups whose name starts with `prefix` (a sink connector's is
    /// `connect-<name>`).
    pub fn groups(prefix: &str) -> Result<Vec<String>> {
        let c: rdkafka::consumer::BaseConsumer = crate::kafka::consumer(BROKER, "read_committed")?;
        use rdkafka::consumer::Consumer;
        let list = c.fetch_group_list(None, Duration::from_secs(10))?;
        Ok(list
            .groups()
            .iter()
            .map(|g| g.name().to_string())
            .filter(|n| n.starts_with(prefix))
            .collect())
    }

    /// Deletes every consumer group whose name starts with `prefix`, each printed; fails at the
    /// end if a deletion did.
    pub async fn delete_groups(prefix: &str) -> Result<()> {
        let names = groups(prefix)?;
        if names.is_empty() {
            return Ok(());
        }
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(30)));
        let mut failed = Vec::new();
        for r in admin()?.delete_groups(&refs, &opts).await? {
            match r {
                Ok(g) => println!("cleanup: deleted consumer group {g}"),
                Err((g, e)) => {
                    println!("cleanup: delete consumer group {g}: {e}");
                    failed.push(g);
                }
            }
        }
        match failed.is_empty() {
            true => Ok(()),
            false => bail!("consumer groups not deleted: {failed:?}"),
        }
    }

    /// The subjects whose name starts with `prefix`, soft-deleted ones included.
    pub async fn subjects(prefix: &str) -> Result<Vec<String>> {
        let all: Vec<String> = reqwest::get(format!("{REGISTRY}/subjects?deleted=true"))
            .await?
            .json()
            .await?;
        Ok(all.into_iter().filter(|s| s.starts_with(prefix)).collect())
    }

    /// Deletes every subject whose name starts with `prefix`, soft then permanently, each
    /// printed; fails at the end if a permanent deletion did.
    pub async fn delete_subjects(prefix: &str) -> Result<()> {
        let http = reqwest::Client::new();
        let mut failed = Vec::new();
        for s in subjects(prefix).await? {
            for suffix in ["", "?permanent=true"] {
                let r = http
                    .delete(format!("{REGISTRY}/subjects/{s}{suffix}"))
                    .send()
                    .await;
                match &r {
                    Ok(r) => println!("cleanup DELETE {s}{suffix}: {}", r.status()),
                    Err(e) => println!("cleanup DELETE {s}{suffix} failed: {e}"),
                }
                // The soft delete of a subject already soft-deleted is a 404: only the permanent
                // one counts.
                if !suffix.is_empty() && !r.is_ok_and(|r| r.status().is_success()) {
                    failed.push(s.clone());
                }
            }
        }
        match failed.is_empty() {
            true => Ok(()),
            false => bail!("subjects not deleted: {failed:?}"),
        }
    }
}
