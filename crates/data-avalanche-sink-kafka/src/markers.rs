//! The markers topic's read: partition 0 from its start to its high watermark, committed
//! records only.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use data_avalanche_core::{SinkError, TableRef};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};

use crate::error::Errors;
use crate::record::{MarkerRecord, parse_marker_key};
use crate::sink::{KafkaSink, OffRuntime, blocking, permanent, transient};

/// How long the read waits before it asks again for the partition's watermarks.
const WATERMARK_WAIT: Duration = Duration::from_millis(100);

impl KafkaSink {
    /// The markers topic's records, read to its high watermark, committed only: the last per
    /// table. `Transient` while an open transaction holds the read back past the timeout.
    pub(crate) async fn read_markers(&self) -> Result<BTreeMap<TableRef, MarkerRecord>, SinkError> {
        #[cfg(test)]
        self.markers_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let topic = self.config.markers_topic();
        if !self.exists(&topic).await? {
            return Ok(BTreeMap::new());
        }
        let consumer = self.markers_consumer("read_committed")?;
        // A `read_committed` client's offsets query answers the last stable offset.
        let watcher = self.markers_consumer("read_uncommitted")?;
        let errors = self.errors.clone();
        let pipeline = self.config.pipeline_id.clone();
        let deadline = Instant::now() + self.markers_timeout();
        blocking(move || {
            let (low, high) = watermarks(&watcher, &topic, &errors, deadline)?;
            drop(watcher);
            read_to(&consumer, &topic, (low, high), &pipeline, &errors, deadline)
        })
        .await?
    }

    fn markers_consumer(
        &self,
        isolation: &str,
    ) -> Result<OffRuntime<BaseConsumer<Errors>>, SinkError> {
        self.config
            .consumer()
            .set("isolation.level", isolation)
            .create_with_context(self.errors.clone())
            .map(OffRuntime::new)
            .map_err(|e| permanent(self.errors.reason("the Kafka consumer's settings", &e)))
    }
}

/// Reads partition 0 of the markers topic from its start to its high watermark (`low` and
/// `high` are its watermarks): `pipeline`'s records, the last per table (another pipeline's are
/// skipped: config V-155 refuses a shared markers topic, but another deployment's config may not
/// know of this one).
///
/// The high watermark, not the end a `read_committed` consumer reports: that end is the last
/// stable offset, which any open transaction on the partition holds back (librdkafka reports
/// it without waiting). This pipeline's own was ended by its `init_transactions`; another's
/// would hide this pipeline's later records, and the read would give a stale marker.
fn read_to(
    consumer: &BaseConsumer<Errors>,
    topic: &str,
    (low, high): (i64, i64),
    pipeline: &str,
    errors: &Errors,
    deadline: Instant,
) -> Result<BTreeMap<TableRef, MarkerRecord>, SinkError> {
    let mut out = BTreeMap::new();
    if high <= low {
        return Ok(out);
    }
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, 0, Offset::Beginning)
        .and_then(|()| consumer.assign(&tpl))
        .map_err(|e| transient(errors.reason(&format!("reading {topic}"), &e)))?;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(transient(format!(
                "reading {topic}: offset {high} wasn't reached: an open transaction holds the read back (another pipeline's, on a shared markers topic?)"
            )));
        }
        match consumer.poll(left) {
            None => {}
            // The end a `read_committed` consumer sees; past an open transaction, more follows
            // once it ends. Control records (a transaction's end) move the position too.
            Some(Err(KafkaError::PartitionEOF(0))) => {
                if position(consumer, topic, errors)? >= high {
                    return Ok(out);
                }
            }
            Some(Err(e)) => {
                return Err(transient(errors.reason(&format!("reading {topic}"), &e)));
            }
            Some(Ok(m)) => {
                let Some((owner, table)) = m.key().and_then(parse_marker_key) else {
                    tracing::warn!(
                        topic,
                        offset = m.offset(),
                        "a record that names no table, skipped"
                    );
                    continue;
                };
                if owner != pipeline {
                    tracing::debug!(
                        topic,
                        offset = m.offset(),
                        owner,
                        "another pipeline's marker, skipped"
                    );
                    continue;
                }
                match m.payload() {
                    None => {
                        out.remove(&table);
                    }
                    Some(v) => {
                        let r = MarkerRecord::parse(v)
                            .map_err(|e| permanent(format!("table {table}: {e}")))?;
                        out.insert(table, r);
                    }
                }
            }
        }
    }
}

/// Partition 0's low and high watermarks (`watcher` reads uncommitted: the high one is the
/// offset after the last record), asked again on a failure until `deadline` (a topic just
/// created can have no leader yet).
fn watermarks(
    watcher: &BaseConsumer<Errors>,
    topic: &str,
    errors: &Errors,
    deadline: Instant,
) -> Result<(i64, i64), SinkError> {
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match watcher.fetch_watermarks(topic, 0, left) {
            Ok(w) => return Ok(w),
            Err(e) if left <= WATERMARK_WAIT => {
                return Err(transient(
                    errors.reason(&format!("the watermarks of {topic}"), &e),
                ));
            }
            Err(_) => std::thread::sleep(WATERMARK_WAIT),
        }
    }
}

/// The consumer's position in partition 0: the offset after the last record it was given.
fn position(
    consumer: &BaseConsumer<Errors>,
    topic: &str,
    errors: &Errors,
) -> Result<i64, SinkError> {
    let tpl = consumer
        .position()
        .map_err(|e| transient(errors.reason(&format!("the position in {topic}"), &e)))?;
    Ok(match tpl.find_partition(topic, 0).map(|p| p.offset()) {
        Some(Offset::Offset(n)) => n,
        _ => -1,
    })
}
