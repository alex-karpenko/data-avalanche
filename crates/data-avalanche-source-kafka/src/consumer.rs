//! The consumer's settings and the broker reads around it (probe K8): metadata, watermarks, the
//! cluster id, the message at an offset. librdkafka's calls block, so they run on tokio's
//! blocking pool.

use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use data_avalanche_core::SourceError;
use data_avalanche_kafka::KafkaClient;
use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::statistics::Statistics;
use rdkafka::{Message, Offset, TopicPartitionList};

/// A partition's offsets as the broker last reported them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Marks {
    /// The oldest offset the log holds.
    pub low: u64,
    /// The end of the log.
    pub high: u64,
    /// The end a `read_committed` reader may read to.
    pub stable: u64,
}

/// The statistics librdkafka reports (`statistics.interval.ms`): each partition's [`Marks`].
#[derive(Debug, Default)]
pub(crate) struct Stats {
    pub marks: BTreeMap<(String, u32), Marks>,
}

/// The stream consumer's context: it keeps the last statistics for the source's detail.
#[derive(Clone, Default)]
pub(crate) struct StatsContext(pub Arc<Mutex<Stats>>);

impl ClientContext for StatsContext {
    fn stats(&self, s: Statistics) {
        let mut marks = BTreeMap::new();
        for (topic, t) in &s.topics {
            for (p, part) in &t.partitions {
                // librdkafka's internal partition is -1; offsets it doesn't know are negative.
                let (Ok(p), Ok(low), Ok(high), Ok(stable)) = (
                    u32::try_from(*p),
                    u64::try_from(part.lo_offset),
                    u64::try_from(part.hi_offset),
                    u64::try_from(part.ls_offset),
                ) else {
                    continue;
                };
                marks.insert((topic.clone(), p), Marks { low, high, stable });
            }
        }
        if let Ok(mut st) = self.0.lock() {
            st.marks = marks;
        }
    }
}

impl ConsumerContext for StatsContext {}

/// The consumer's settings: the client's, then the source's own (config V-166 refuses these in
/// `properties`). The group is never joined (manual `assign`; librdkafka needs one for `assign`
/// at all, probe K8a); offsets are committed to it only when asked. `auto.offset.reset=error`
/// makes a lost position an error, never a jump (K8b).
pub(crate) fn config(client: &KafkaClient, group: &str, stats: Option<Duration>) -> ClientConfig {
    let mut c = client.config();
    c.set("group.id", group)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "error")
        .set("isolation.level", "read_committed")
        .set("enable.partition.eof", "false");
    if let Some(every) = stats {
        c.set("statistics.interval.ms", every.as_millis().to_string());
    }
    c
}

/// An authentication or authorization failure: the pipeline halts.
fn denied(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        RDKafkaErrorCode::Authentication
            | RDKafkaErrorCode::SaslAuthenticationFailed
            | RDKafkaErrorCode::TopicAuthorizationFailed
            | RDKafkaErrorCode::GroupAuthorizationFailed
            | RDKafkaErrorCode::ClusterAuthorizationFailed
    )
}

/// A broker failure as the pipeline handles it: an authentication or authorization failure
/// halts (`Permanent`); a lost position is `PositionUnreachable` (K8b's `AutoOffsetReset`);
/// anything else is retried (`Transient`).
pub(crate) fn classify(e: &KafkaError, what: &str) -> SourceError {
    match e.rdkafka_error_code() {
        Some(code) if denied(code) => SourceError::Permanent(format!("{what}: {e}")),
        Some(RDKafkaErrorCode::AutoOffsetReset) => SourceError::PositionUnreachable {
            position: what.to_owned(),
            detail: e.to_string(),
        },
        _ => SourceError::Transient(format!("{what}: {e}")),
    }
}

/// Whether a read's error is one librdkafka recovers from by itself: a non-fatal error event
/// (a broker down, `_TRANSPORT`; a name that doesn't resolve, `_RESOLVE`), which a poll returns
/// as any other. The read goes on; whether the cluster answers is the heartbeat's read to tell
/// (`retained`). A lost position, a denial and a fatal error aren't.
pub(crate) fn recovers(e: &KafkaError) -> bool {
    matches!(e, KafkaError::MessageConsumption(code)
        if *code != RDKafkaErrorCode::AutoOffsetReset && !denied(*code))
}

/// A consumer that is dropped on tokio's blocking pool. rdkafka's `Drop` of a consumer with a
/// group closes its queue and polls until it is closed (about 100 ms against a live broker),
/// which would block the runtime's thread. Without a runtime it is dropped where it is.
pub(crate) struct Detached<T: Send + 'static>(Option<T>);

impl<T: Send + 'static> Detached<T> {
    pub fn new(inner: T) -> Self {
        Self(Some(inner))
    }

    /// Drops the consumer on the blocking pool and waits for it to close.
    pub async fn close(mut self) {
        if let Some(inner) = self.0.take() {
            let _ = tokio::task::spawn_blocking(move || drop(inner)).await;
        }
    }
}

impl<T: Send + 'static> Deref for Detached<T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.0.as_ref().expect("a consumer not yet dropped")
    }
}

impl<T: Send + 'static> Drop for Detached<T> {
    fn drop(&mut self) {
        let Some(inner) = self.0.take() else { return };
        match tokio::runtime::Handle::try_current() {
            Ok(rt) => drop(rt.spawn_blocking(move || drop(inner))),
            Err(_) => drop(inner),
        }
    }
}

/// Runs a blocking broker call on tokio's blocking pool.
pub(crate) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, SourceError> + Send + 'static,
) -> Result<T, SourceError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| SourceError::Transient(format!("a broker call ended: {e}")))?
}

/// The broker-side facts of a control consumer: topics, partitions, watermarks, the cluster id.
#[derive(Clone)]
pub(crate) struct Control {
    pub consumer: Arc<Detached<BaseConsumer>>,
    pub timeout: Duration,
}

impl Control {
    pub fn new(cfg: &ClientConfig, timeout: Duration) -> Result<Self, SourceError> {
        let consumer: BaseConsumer = cfg
            .create()
            .map_err(|e| SourceError::Permanent(format!("the Kafka client: {e}")))?;
        Ok(Self {
            consumer: Arc::new(Detached::new(consumer)),
            timeout,
        })
    }

    /// Every topic the cluster has, each with its partitions; `only` asks for one topic.
    pub async fn topics(
        &self,
        only: Option<String>,
    ) -> Result<BTreeMap<String, Vec<u32>>, SourceError> {
        let (c, t) = (Arc::clone(&self.consumer), self.timeout);
        blocking(move || {
            let md = c
                .fetch_metadata(only.as_deref(), t)
                .map_err(|e| classify(&e, "read the cluster's topics"))?;
            Ok(md
                .topics()
                .iter()
                .filter(|t| t.error().is_none())
                .map(|t| {
                    let ps = t
                        .partitions()
                        .iter()
                        .filter_map(|p| u32::try_from(p.id()).ok())
                        .collect();
                    (t.name().to_owned(), ps)
                })
                .collect())
        })
        .await
    }

    /// The cluster's id (`None` when it doesn't say).
    pub async fn cluster_id(&self) -> Result<Option<String>, SourceError> {
        let (c, t) = (Arc::clone(&self.consumer), self.timeout);
        blocking(move || Ok(c.client().fetch_cluster_id(t))).await
    }

    /// `(low, end)` of each `(topic, partition)`: the oldest offset kept, and the end a
    /// `read_committed` reader reads to (its high watermark is the last stable offset, K8e).
    pub async fn watermarks(
        &self,
        partitions: Vec<(String, u32)>,
    ) -> Result<BTreeMap<(String, u32), (u64, u64)>, SourceError> {
        let (c, t) = (Arc::clone(&self.consumer), self.timeout);
        blocking(move || {
            let mut out = BTreeMap::new();
            for (topic, p) in partitions {
                let (lo, hi) = c
                    .fetch_watermarks(&topic, p as i32, t)
                    .map_err(|e| classify(&e, &format!("read {topic}/{p}'s offsets")))?;
                out.insert(
                    (topic, p),
                    (
                        u64::try_from(lo).unwrap_or(0),
                        u64::try_from(hi).unwrap_or(0),
                    ),
                );
            }
            Ok(out)
        })
        .await
    }
}

/// The first message at or after `offset` of `(topic, partition)`, read by a consumer of its own
/// (`cfg`): `(offset, timestamp)`; `None` when none comes before `wait` (the log ends sooner).
pub(crate) async fn message_at(
    cfg: ClientConfig,
    topic: String,
    partition: u32,
    offset: u64,
    wait: Duration,
) -> Result<Option<(u64, Option<i64>)>, SourceError> {
    blocking(move || {
        let c: BaseConsumer = cfg
            .create()
            .map_err(|e| SourceError::Permanent(format!("the Kafka client: {e}")))?;
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&topic, partition as i32, Offset::Offset(offset as i64))
            .map_err(|e| classify(&e, "assign"))?;
        c.assign(&tpl).map_err(|e| classify(&e, "assign"))?;
        let end = Instant::now() + wait;
        while Instant::now() < end {
            match c.poll(Duration::from_millis(100)) {
                Some(Ok(m)) => {
                    return Ok(Some((
                        u64::try_from(m.offset()).unwrap_or(0),
                        m.timestamp().to_millis(),
                    )));
                }
                Some(Err(e)) if recovers(&e) => {
                    tracing::warn!("reading {topic}/{partition}: {e}: librdkafka retries");
                }
                Some(Err(e)) => return Err(classify(&e, &format!("read {topic}/{partition}"))),
                None => {}
            }
        }
        Ok(None)
    })
    .await
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread::{self, ThreadId};

    use super::*;

    #[test]
    fn only_what_librdkafka_recovers_from_is_read_past() {
        use KafkaError::{MessageConsumption, MessageConsumptionFatal, MetadataFetch};
        use RDKafkaErrorCode as C;
        for code in [
            C::BrokerTransportFailure,
            C::Resolve,
            C::AllBrokersDown,
            C::UnknownTopicOrPartition,
        ] {
            assert!(recovers(&MessageConsumption(code)), "{code:?}");
        }
        assert!(!recovers(&MessageConsumption(C::AutoOffsetReset)));
        for code in [
            C::Authentication,
            C::SaslAuthenticationFailed,
            C::TopicAuthorizationFailed,
            C::GroupAuthorizationFailed,
            C::ClusterAuthorizationFailed,
        ] {
            assert!(!recovers(&MessageConsumption(code)), "{code:?}");
        }
        assert!(!recovers(&MessageConsumptionFatal(
            C::BrokerTransportFailure
        )));
        assert!(!recovers(&MetadataFetch(C::BrokerTransportFailure)));
    }

    /// Where a [`Probe`] was dropped, and whether its signal came.
    type Dropped = Arc<Mutex<Option<(ThreadId, bool)>>>;

    /// A value whose drop blocks until a signal comes (5 s at most), recording the thread it
    /// was dropped on and whether the signal came.
    struct Probe {
        signal: mpsc::Receiver<()>,
        dropped: Dropped,
    }

    impl Drop for Probe {
        fn drop(&mut self) {
            let came = self.signal.recv_timeout(Duration::from_secs(5)).is_ok();
            *self.dropped.lock().unwrap() = Some((thread::current().id(), came));
        }
    }

    fn probe() -> (Detached<Probe>, mpsc::Sender<()>, Dropped) {
        let (tx, rx) = mpsc::channel();
        let dropped = Arc::default();
        let p = Probe {
            signal: rx,
            dropped: Arc::clone(&dropped),
        };
        (Detached::new(p), tx, dropped)
    }

    async fn dropped(at: &Mutex<Option<(ThreadId, bool)>>) -> (ThreadId, bool) {
        for _ in 0..600 {
            if let Some(d) = *at.lock().unwrap() {
                return d;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("never dropped");
    }

    /// On a current-thread runtime the signal comes from a task of the same runtime: it runs
    /// only while the drop (or the close) blocks another thread, not the runtime's.
    #[tokio::test]
    async fn a_consumer_is_dropped_off_the_runtime_s_thread() {
        let here = thread::current().id();
        let (d, tx, at) = probe();
        let signal = tokio::spawn(async move { tx.send(()).is_ok() });
        drop(d);
        signal.await.unwrap();
        let (on, came) = dropped(&at).await;
        assert!(came, "the runtime's task ran while the drop blocked");
        assert_ne!(on, here);

        let (d, tx, at) = probe();
        let signal = tokio::spawn(async move { tx.send(()).is_ok() });
        d.close().await;
        signal.await.unwrap();
        let (on, came) = *at
            .lock()
            .unwrap()
            .as_ref()
            .expect("closed when close returns");
        assert!(came, "the runtime's task ran while the close blocked");
        assert_ne!(on, here);
    }

    /// Without a runtime the drop runs where it is.
    #[test]
    fn without_a_runtime_a_consumer_is_dropped_in_place() {
        let (d, tx, at) = probe();
        tx.send(()).unwrap();
        drop(d);
        assert_eq!(*at.lock().unwrap(), Some((thread::current().id(), true)));
    }
}
