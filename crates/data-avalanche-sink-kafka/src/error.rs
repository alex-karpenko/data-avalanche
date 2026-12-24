//! What a librdkafka error means for the sink (D-M20c.5, probes K2, K4, K5, V6), and the client
//! context that keeps the client's own last error: a wrong password, a missing certificate, an
//! untrusted CA or no broker at all reach `init_transactions` only as a timeout, so the reason
//! the sink reports carries the client's error beside it.

use std::sync::{Arc, Mutex};

use rdkafka::client::ClientContext;
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::consumer::ConsumerContext;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{DeliveryResult, ProducerContext};

/// The sink's clients' context: it logs librdkafka's errors and keeps the last one.
#[derive(Debug, Clone, Default)]
pub struct Errors(Arc<Mutex<Option<String>>>);

impl Errors {
    /// `what` failed with `e`, and the client's last error, if it had one.
    #[cfg_attr(not(test), expect(dead_code, reason = "Task 4's sink calls it"))]
    pub(crate) fn reason(&self, what: &str, e: &KafkaError) -> String {
        match self.0.lock().expect("not poisoned").as_deref() {
            Some(last) => format!("{what}: {e} (the client's last error: {last})"),
            None => format!("{what}: {e}"),
        }
    }

    /// Forgets the last error, so the next reason is the next failure's.
    #[cfg_attr(not(test), expect(dead_code, reason = "Task 4's sink calls it"))]
    pub(crate) fn clear(&self) {
        *self.0.lock().expect("not poisoned") = None;
    }
}

impl ClientContext for Errors {
    fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        match level {
            RDKafkaLogLevel::Emerg
            | RDKafkaLogLevel::Alert
            | RDKafkaLogLevel::Critical
            | RDKafkaLogLevel::Error => {
                tracing::error!(target: "librdkafka", "{fac}: {log_message}")
            }
            RDKafkaLogLevel::Warning => {
                tracing::warn!(target: "librdkafka", "{fac}: {log_message}")
            }
            _ => tracing::debug!(target: "librdkafka", "{fac}: {log_message}"),
        }
    }

    fn error(&self, error: KafkaError, reason: &str) {
        tracing::warn!(target: "librdkafka", "{error}: {reason}");
        *self.0.lock().expect("not poisoned") = Some(reason.to_owned());
    }
}

impl ProducerContext for Errors {
    type DeliveryOpaque = ();
    fn delivery(&self, _: &DeliveryResult<'_>, _: Self::DeliveryOpaque) {}
}

impl ConsumerContext for Errors {}

/// What the sink does after a failed call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(test), expect(dead_code, reason = "Task 4's sink calls it"))]
pub(crate) enum Class {
    /// A newer producer with our transactional id has fenced ours (K2): `CommitOutcome::Fenced`.
    /// A transaction that outlived `transaction_timeout` ends the same way (K4); the caller
    /// tells the two apart by the transaction's age.
    Fenced,
    /// Retrying won't help: the table halts (`MessageSizeTooLarge`, K5; an authorization; a
    /// topic that isn't there).
    Permanent,
    /// Anything else: the producer is rebuilt (`init_transactions` ends whatever transaction
    /// was open), the markers read again, and the append retried.
    Transient,
}

/// The error's code, wherever librdkafka put it.
#[cfg_attr(not(test), expect(dead_code, reason = "Task 4's sink calls it"))]
fn code(e: &KafkaError) -> Option<RDKafkaErrorCode> {
    match e {
        KafkaError::Transaction(t) => Some(t.code()),
        e => e.rdkafka_error_code(),
    }
}

#[cfg_attr(not(test), expect(dead_code, reason = "Task 4's sink calls it"))]
pub(crate) fn classify(e: &KafkaError) -> Class {
    classify_code(code(e))
}

/// [`classify`] by the code alone (a producer's fatal error has no `KafkaError`).
#[cfg_attr(not(test), expect(dead_code, reason = "Task 4's sink calls it"))]
pub(crate) fn classify_code(code: Option<RDKafkaErrorCode>) -> Class {
    use RDKafkaErrorCode as C;
    match code {
        Some(C::Fenced | C::ProducerFenced | C::InvalidProducerEpoch) => Class::Fenced,
        Some(
            C::MessageSizeTooLarge
            | C::TopicAuthorizationFailed
            | C::ClusterAuthorizationFailed
            | C::TransactionalIdAuthorizationFailed
            | C::UnknownTopicOrPartition,
        ) => Class::Permanent,
        _ => Class::Transient,
    }
}

#[cfg(test)]
mod tests {
    use rdkafka::error::RDKafkaErrorCode as C;

    use super::*;

    #[test]
    fn a_late_send_and_a_fenced_commit_are_fencing() {
        assert_eq!(
            classify(&KafkaError::MessageProduction(C::InvalidProducerEpoch)),
            Class::Fenced
        );
        assert_eq!(
            classify(&KafkaError::MessageProduction(C::ProducerFenced)),
            Class::Fenced
        );
    }

    #[test]
    fn a_size_or_a_permission_halts_and_the_rest_retries() {
        for c in [
            C::MessageSizeTooLarge,
            C::TopicAuthorizationFailed,
            C::TransactionalIdAuthorizationFailed,
            C::UnknownTopicOrPartition,
        ] {
            assert_eq!(
                classify(&KafkaError::MessageProduction(c)),
                Class::Permanent,
                "{c:?}"
            );
        }
        assert_eq!(
            classify(&KafkaError::MessageProduction(C::MessageTimedOut)),
            Class::Transient
        );
        assert_eq!(
            classify(&KafkaError::Global(C::AllBrokersDown)),
            Class::Transient
        );
    }

    #[test]
    fn the_cluster_and_the_fence_codes_classify() {
        assert_eq!(classify_code(Some(C::Fenced)), Class::Fenced);
        assert_eq!(
            classify_code(Some(C::ClusterAuthorizationFailed)),
            Class::Permanent
        );
        // `RDKafkaError` has no public constructor, so `KafkaError::Transaction` can't be built
        // here: `classify_code` is tested with the codes `code()` unwraps from it.
        assert_eq!(classify_code(Some(C::ProducerFenced)), Class::Fenced);
        assert_eq!(
            classify_code(Some(C::TopicAuthorizationFailed)),
            Class::Permanent
        );
        assert_eq!(classify_code(None), Class::Transient);
    }

    #[test]
    fn a_reason_carries_the_clients_last_error() {
        let errors = Errors::default();
        let e = KafkaError::Global(C::OperationTimedOut);
        assert!(!errors.reason("init", &e).contains("last error"));
        errors.error(
            KafkaError::Global(C::Authentication),
            "SASL authentication error: invalid credentials",
        );
        let r = errors.reason("init", &e);
        assert!(r.contains("invalid credentials"), "{r}");
        errors.clear();
        assert!(!errors.reason("init", &e).contains("last error"));
    }
}
