//! The sink's topic administration: whether a topic exists, creating one and waiting until it
//! shows, its `cleanup.policy`, and the markers topic's own checks.

use std::time::{Duration, Instant};

use data_avalanche_core::SinkError;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, ResourceSpecifier, TopicReplication};
use rdkafka::client::{Client, ClientContext};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};

use crate::error::{Class, Errors, classify};
use crate::sink::{CALL_TIMEOUT, KafkaSink, OffRuntime, blocking, permanent, transient};

/// How long the sink waits before it asks again for a topic just created.
const VISIBLE_WAIT: Duration = Duration::from_millis(100);

impl KafkaSink {
    /// An admin client, dropped on the blocking pool (its drop joins its thread).
    pub(crate) fn admin(&self) -> Result<OffRuntime<AdminClient<Errors>>, SinkError> {
        self.config
            .client()
            .create_with_context(self.errors.clone())
            .map(OffRuntime::new)
            .map_err(|e| permanent(self.errors.reason("the Kafka admin client's settings", &e)))
    }

    pub(crate) fn admin_options() -> AdminOptions {
        AdminOptions::new()
            .request_timeout(Some(CALL_TIMEOUT))
            .operation_timeout(Some(CALL_TIMEOUT))
    }

    /// Whether `topic` exists (the metadata, no auto-creation): it is listed without an error.
    pub(crate) async fn exists(&self, topic: &str) -> Result<bool, SinkError> {
        let admin = self.admin()?;
        let name = topic.to_owned();
        let found = blocking(move || topic_in(admin.inner(), &name, CALL_TIMEOUT))
            .await?
            .map_err(|e| transient(self.errors.reason(&format!("the metadata of {topic}"), &e)))?;
        Ok(matches!(found, TopicMeta::Partitions(_)))
    }

    /// Creates `topic` (another's creation first is fine), then waits until the metadata shows
    /// it: just after a create, a broker can still answer that it doesn't know the topic, and
    /// describe its config as empty (measured, V7).
    pub(crate) async fn create(&self, topic: NewTopic<'_>) -> Result<(), SinkError> {
        let name = topic.name.to_owned();
        let results = self
            .admin()?
            .create_topics(&[topic], &Self::admin_options())
            .await
            .map_err(|e| transient(self.errors.reason(&format!("creating {name}"), &e)))?;
        for r in results {
            match r {
                Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
                Err((_, code)) => {
                    use RDKafkaErrorCode as C;
                    let e = KafkaError::AdminOp(code);
                    let reason = self.errors.reason(&format!("creating topic {name}"), &e);
                    // A broker's refusal of the topic's settings won't change on a retry.
                    let refused = matches!(
                        code,
                        C::PolicyViolation
                            | C::InvalidConfig
                            | C::InvalidReplicationFactor
                            | C::InvalidPartitions
                    );
                    return Err(if refused || classify(&e) == Class::Permanent {
                        permanent(reason)
                    } else {
                        transient(reason)
                    });
                }
            }
        }
        let deadline = Instant::now() + CALL_TIMEOUT;
        while !self.exists(&name).await? {
            if Instant::now() >= deadline {
                return Err(transient(format!(
                    "topic {name} was created but isn't in the metadata after {CALL_TIMEOUT:?}"
                )));
            }
            tokio::time::sleep(VISIBLE_WAIT).await;
        }
        Ok(())
    }

    /// The topic's `cleanup.policy`. Every topic has one (the broker's default at least): an
    /// answer without it is a broker that doesn't know the topic yet, so it is asked again.
    pub(crate) async fn cleanup_policy(&self, topic: &str) -> Result<String, SinkError> {
        let deadline = Instant::now() + CALL_TIMEOUT;
        loop {
            let results = self
                .admin()?
                .describe_configs(&[ResourceSpecifier::Topic(topic)], &Self::admin_options())
                .await
                .map_err(|e| {
                    transient(self.errors.reason(&format!("the config of {topic}"), &e))
                })?;
            let resource = results
                .into_iter()
                .next()
                .ok_or_else(|| transient(format!("the config of {topic}: no answer")))?
                .map_err(|code| {
                    transient(self.errors.reason(
                        &format!("the config of {topic}"),
                        &KafkaError::AdminOp(code),
                    ))
                })?;
            if let Some(policy) = resource.get("cleanup.policy").and_then(|e| e.value.clone()) {
                return Ok(policy);
            }
            if Instant::now() >= deadline {
                return Err(transient(format!(
                    "the config of {topic}: no cleanup.policy after {CALL_TIMEOUT:?}"
                )));
            }
            tokio::time::sleep(VISIBLE_WAIT).await;
        }
    }

    /// The markers topic: created compacted with one partition, or checked to be compacted and
    /// not deleting too (a table's marker must outlive any retention).
    pub(crate) async fn ensure_markers_topic(&self) -> Result<(), SinkError> {
        let topic = self.config.markers_topic();
        if !self.exists(&topic).await? {
            if !self.config.create_topics {
                return Err(permanent(format!(
                    "the markers topic {topic} doesn't exist and sink.kafka.create_topics is false: create it with one partition and cleanup.policy=compact"
                )));
            }
            let rf = self.config.replication_factor.map_or(-1, |r| r as i32);
            self.create(
                NewTopic::new(&topic, 1, TopicReplication::Fixed(rf))
                    .set("cleanup.policy", "compact"),
            )
            .await?;
        }
        let policy = self.cleanup_policy(&topic).await?;
        if !is_compact(&policy) || deletes(&policy) {
            return Err(permanent(format!(
                "the markers topic {topic} has cleanup.policy={policy}: it must be compact, without delete, or a table's marker would age out with the topic's retention"
            )));
        }
        Ok(())
    }
}

/// A topic as the cluster's metadata lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TopicMeta {
    /// Not listed, or listed as `UnknownTopicOrPartition`: the cluster doesn't hold it.
    Absent,
    /// Listed with another error (`TopicAuthorizationFailed`, `LeaderNotAvailable`, …).
    Failed(RDKafkaErrorCode),
    /// Its partitions' ids.
    Partitions(Vec<i32>),
}

/// `topic` in the metadata `client` fetches (a blocking call, at most `timeout`).
pub(crate) fn topic_in<C: ClientContext>(
    client: &Client<C>,
    topic: &str,
    timeout: Duration,
) -> Result<TopicMeta, KafkaError> {
    let md = client.fetch_metadata(Some(topic), timeout)?;
    let Some(t) = md.topics().iter().find(|t| t.name() == topic) else {
        return Ok(TopicMeta::Absent);
    };
    Ok(topic_meta(
        t.error().map(RDKafkaErrorCode::from),
        t.partitions().iter().map(|p| p.id()).collect(),
    ))
}

/// A listed topic's class from its metadata error: only `UnknownTopicOrPartition` means the
/// cluster doesn't hold it, another error leaves the topic's state unknown (M1).
fn topic_meta(error: Option<RDKafkaErrorCode>, partitions: Vec<i32>) -> TopicMeta {
    match error {
        None => TopicMeta::Partitions(partitions),
        Some(RDKafkaErrorCode::UnknownTopicOrPartition) => TopicMeta::Absent,
        Some(code) => TopicMeta::Failed(code),
    }
}

/// Whether a `cleanup.policy` value includes `compact`.
pub(crate) fn is_compact(policy: &str) -> bool {
    policy.split(',').any(|p| p.trim() == "compact")
}

/// Whether a `cleanup.policy` value includes `delete`: records age out with the retention.
fn deletes(policy: &str) -> bool {
    policy.split(',').any(|p| p.trim() == "delete")
}

/// The warning an upsert topic's `cleanup.policy` calls for, if any. An upsert topic is meant
/// to be compacted only. One that isn't compacted is still right for a consumer that reads it
/// from the start, and grows; one that also deletes drops the rows unchanged for longer than
/// its retention (D-M20f.4).
pub(crate) fn upsert_topic_warning(topic: &str, policy: &str) -> Option<String> {
    if !is_compact(policy) {
        return Some(format!(
            "the upsert topic {topic} isn't compacted (cleanup.policy {policy:?}): it keeps every row's every version; set cleanup.policy=compact"
        ));
    }
    deletes(policy).then(|| {
        format!(
            "the upsert topic {topic} also deletes (cleanup.policy {policy:?}): rows unchanged for longer than its retention.ms age out; set cleanup.policy=compact"
        )
    })
}

#[cfg(test)]
mod topic_meta_tests {
    use super::*;

    #[test]
    fn only_an_unknown_topic_is_absent() {
        use RDKafkaErrorCode as C;
        assert_eq!(
            topic_meta(None, vec![0, 1]),
            TopicMeta::Partitions(vec![0, 1])
        );
        assert_eq!(
            topic_meta(Some(C::UnknownTopicOrPartition), vec![]),
            TopicMeta::Absent
        );
        for code in [C::TopicAuthorizationFailed, C::LeaderNotAvailable] {
            assert_eq!(topic_meta(Some(code), vec![]), TopicMeta::Failed(code));
        }
    }
}
