//! The markers topic's read: partition 0 from its start to its end, committed records only.

use std::collections::BTreeMap;
use std::time::Instant;

use data_avalanche_core::{SinkError, TableRef};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};

use crate::error::Errors;
use crate::record::{MarkerRecord, parse_marker_key};
use crate::sink::{CALL_TIMEOUT, KafkaSink, blocking, permanent, transient};

impl KafkaSink {
    /// The markers topic's records, read to its end, committed only: the last per table.
    pub(crate) async fn read_markers(&self) -> Result<BTreeMap<TableRef, MarkerRecord>, SinkError> {
        let topic = self.config.markers_topic();
        if !self.exists(&topic).await? {
            return Ok(BTreeMap::new());
        }
        let consumer: BaseConsumer<Errors> = self
            .config
            .consumer()
            .create_with_context(self.errors.clone())
            .map_err(|e| permanent(self.errors.reason("the Kafka consumer's settings", &e)))?;
        let errors = self.errors.clone();
        let pipeline = self.config.pipeline_id.clone();
        blocking(move || read_to_end(&consumer, &topic, &pipeline, &errors)).await?
    }
}

/// Reads partition 0 of the markers topic from its start to its end: `pipeline`'s records, the
/// last per table (another pipeline's are skipped: config V-155 refuses a shared markers topic,
/// but another deployment's config may not know of this one).
fn read_to_end(
    consumer: &BaseConsumer<Errors>,
    topic: &str,
    pipeline: &str,
    errors: &Errors,
) -> Result<BTreeMap<TableRef, MarkerRecord>, SinkError> {
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, 0, Offset::Beginning)
        .and_then(|()| consumer.assign(&tpl))
        .map_err(|e| transient(errors.reason(&format!("reading {topic}"), &e)))?;
    let deadline = Instant::now() + CALL_TIMEOUT;
    let mut out = BTreeMap::new();
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(transient(format!(
                "reading {topic}: its end wasn't reached in {CALL_TIMEOUT:?} (an open transaction holds it?)"
            )));
        }
        match consumer.poll(left) {
            None => {}
            Some(Err(KafkaError::PartitionEOF(0))) => return Ok(out),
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
