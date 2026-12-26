//! Kafka positions (DA-SRC-43, `Sources_and_Sinks_Expansion.md` §7): the next offset of each
//! partition of each topic a stream reads. Offsets are ordered only within their partition, so
//! one position covers another pointwise, like a GTID set.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use thiserror::Error;

/// The longest topic name Kafka allows.
pub const TOPIC_NAME_MAX: usize = 249;

/// One partition's place: the offset of the next message to read, and the timestamp of the
/// message before it, the last one the stream read. A start reads that message again to tell the
/// topic is still the one the stream read (probe K8g): a topic deleted and created again restarts
/// its offsets, and a timestamp that differs says so. `None` when the stream has read no message
/// of the partition since it stood there (a start at the partition's end). Past a transaction's
/// commit marker the offset moves on and the fingerprint stays the last message's: the start's
/// read then finds the marker, which decides nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionOffset {
    pub next: u64,
    /// Milliseconds since the Unix epoch, the message's own timestamp.
    pub fingerprint: Option<i64>,
}

impl PartitionOffset {
    /// The position after the message at `offset`, whose timestamp is `timestamp`.
    pub fn after(offset: u64, timestamp: Option<i64>) -> Self {
        Self {
            next: offset + 1,
            fingerprint: timestamp,
        }
    }
}

/// A Kafka stream position: each partition's [`PartitionOffset`], by topic. A partition it
/// doesn't name is at offset 0: nothing read. Text: `<topic>/<partition>=<next>[@<timestamp>]`,
/// comma-separated, in topic and partition order (`orders/0=42@1798274027656,orders/1=7`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct KafkaOffsets(BTreeMap<String, BTreeMap<u32, PartitionOffset>>);

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid Kafka position {input:?}: {reason}")]
pub struct KafkaOffsetsParseError {
    pub input: String,
    pub reason: String,
}

impl KafkaOffsets {
    pub fn new() -> Self {
        Self::default()
    }

    /// The next offset of `(topic, partition)`; 0 when the position doesn't name it.
    pub fn next(&self, topic: &str, partition: u32) -> u64 {
        self.get(topic, partition).map_or(0, |p| p.next)
    }

    pub fn get(&self, topic: &str, partition: u32) -> Option<&PartitionOffset> {
        self.0.get(topic).and_then(|t| t.get(&partition))
    }

    /// Sets `(topic, partition)`'s place.
    pub fn set(&mut self, topic: &str, partition: u32, at: PartitionOffset) {
        self.0
            .entry(topic.to_owned())
            .or_default()
            .insert(partition, at);
    }

    /// The partitions of `topic` the position names.
    pub fn topic(&self, topic: &str) -> Option<&BTreeMap<u32, PartitionOffset>> {
        self.0.get(topic)
    }

    /// The topics the position names, in order.
    pub fn topics(&self) -> impl Iterator<Item = &str> {
        self.0.keys().map(String::as_str)
    }

    /// Every `(topic, partition, place)`, in order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, u32, &PartitionOffset)> {
        self.0
            .iter()
            .flat_map(|(t, ps)| ps.iter().map(move |(p, o)| (t.as_str(), *p, o)))
    }

    pub fn is_empty(&self) -> bool {
        self.0.values().all(BTreeMap::is_empty)
    }

    /// The position with only `topics`' partitions.
    pub fn only<'a>(&self, topics: impl IntoIterator<Item = &'a str>) -> Self {
        let mut out = Self::new();
        for t in topics {
            if let Some(ps) = self.0.get(t) {
                out.0.insert(t.to_owned(), ps.clone());
            }
        }
        out
    }

    /// True when every partition of `other` is at or before its place here.
    pub fn covers(&self, other: &Self) -> bool {
        other.iter().all(|(t, p, o)| self.next(t, p) >= o.next)
    }

    /// Each partition at the later of the two places (a fingerprint goes with its offset). At
    /// the same offset a fingerprint only `other` has is taken: the stream learned the message's
    /// timestamp after it reached the offset (a replay's last message).
    pub fn union(&self, other: &Self) -> Self {
        let mut out = self.clone();
        for (t, p, o) in other.iter() {
            let take = match out.get(t, p) {
                None => true,
                Some(a) => {
                    a.next < o.next
                        || (a.next == o.next && a.fingerprint.is_none() && o.fingerprint.is_some())
                }
            };
            if take {
                out.set(t, p, *o);
            }
        }
        out
    }

    /// Each partition at the earlier of the two places: a partition only one side names is at 0
    /// on the other, so it is left out.
    pub fn intersect(&self, other: &Self) -> Self {
        let mut out = Self::new();
        for (t, p, a) in self.iter() {
            if let Some(b) = other.get(t, p) {
                out.set(t, p, if b.next < a.next { *b } else { *a });
            }
        }
        out
    }
}

/// Why `name` can't be a Kafka topic's name: longer than [`TOPIC_NAME_MAX`], empty, `.` or `..`,
/// or with a character other than ASCII letters, digits, `.`, `_` and `-`. No character is
/// replaced, as Debezium's are: two names would become one.
pub fn topic_name_error(name: &str) -> Option<String> {
    if name.is_empty() || name == "." || name == ".." {
        return Some(format!("{name:?} isn't a Kafka topic name"));
    }
    if name.len() > TOPIC_NAME_MAX {
        return Some(format!(
            "{name:?} is longer than Kafka's {TOPIC_NAME_MAX} characters"
        ));
    }
    name.chars()
        .find(|c| !(c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')))
        .map(|c| {
            format!(
                "{name:?} has {c:?}, which a Kafka topic name can't (letters, digits, '.', '_' \
                 and '-' only)"
            )
        })
}

impl fmt::Display for KafkaOffsets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut first = true;
        for (t, p, o) in self.iter() {
            if !first {
                f.write_str(",")?;
            }
            first = false;
            write!(f, "{t}/{p}={}", o.next)?;
            if let Some(ts) = o.fingerprint {
                write!(f, "@{ts}")?;
            }
        }
        Ok(())
    }
}

impl FromStr for KafkaOffsets {
    type Err = KafkaOffsetsParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let err = |reason: &str| KafkaOffsetsParseError {
            input: s.to_owned(),
            reason: reason.to_owned(),
        };
        let mut out = Self::new();
        if s.is_empty() {
            return Ok(out);
        }
        for entry in s.split(',') {
            let (topic, rest) = entry
                .split_once('/')
                .ok_or_else(|| err("an entry without '/'"))?;
            if topic_name_error(topic).is_some() {
                return Err(err("a topic name Kafka doesn't allow"));
            }
            let (partition, place) = rest
                .split_once('=')
                .ok_or_else(|| err("an entry without '='"))?;
            let partition: u32 = partition
                .parse()
                .map_err(|_| err("a partition that isn't a number"))?;
            let (next, fingerprint) = match place.split_once('@') {
                Some((n, ts)) => (
                    n,
                    Some(
                        ts.parse()
                            .map_err(|_| err("a timestamp that isn't a number"))?,
                    ),
                ),
                None => (place, None),
            };
            let next = next
                .parse()
                .map_err(|_| err("an offset that isn't a number"))?;
            if out.get(topic, partition).is_some() {
                return Err(err("a partition named twice"));
            }
            out.set(topic, partition, PartitionOffset { next, fingerprint });
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pos(s: &str) -> KafkaOffsets {
        s.parse().unwrap()
    }

    #[test]
    fn the_text_round_trips_in_topic_and_partition_order() {
        let p = pos("b/0=1,a/1=7,a/0=42@1798274027656");
        assert_eq!(p.to_string(), "a/0=42@1798274027656,a/1=7,b/0=1");
        assert_eq!(pos(&p.to_string()), p);
        assert_eq!(pos(""), KafkaOffsets::new());
        assert_eq!(KafkaOffsets::new().to_string(), "");
    }

    #[test]
    fn bad_text_is_refused() {
        for bad in [
            "a",
            "a/x=1",
            "a/0=x",
            "a/0=1@x",
            "a b/0=1",
            "a/0=1,a/0=2",
            "/0=1",
        ] {
            assert!(bad.parse::<KafkaOffsets>().is_err(), "{bad}");
        }
    }

    #[test]
    fn covers_is_pointwise_and_an_absent_partition_is_at_zero() {
        let a = pos("t/0=5,t/1=3");
        assert!(a.covers(&pos("t/0=5")));
        assert!(a.covers(&pos("t/0=4,t/1=3")));
        assert!(!a.covers(&pos("t/0=6")));
        assert!(!a.covers(&pos("t/2=1")));
        assert!(a.covers(&pos("t/2=0")));
        assert!(a.covers(&KafkaOffsets::new()));
        assert!(!pos("t/0=1,u/0=9").covers(&pos("t/0=2")));
    }

    #[test]
    fn union_takes_the_later_place_and_its_fingerprint() {
        let u = pos("t/0=5@50,t/1=3@30").union(&pos("t/0=4@40,t/1=9@90,u/0=1"));
        assert_eq!(u, pos("t/0=5@50,t/1=9@90,u/0=1"));
        // A partition at offset 0 that only the other side names joins it.
        assert_eq!(pos("t/0=5").union(&pos("t/1=0")), pos("t/0=5,t/1=0"));
    }

    /// At the same offset, a fingerprint the position lacks is taken; one it has stays.
    #[test]
    fn union_takes_a_fingerprint_at_the_same_offset() {
        assert_eq!(
            pos("t/0=5,t/1=3").union(&pos("t/0=5@50")),
            pos("t/0=5@50,t/1=3")
        );
        assert_eq!(pos("t/0=5@50").union(&pos("t/0=5@60")), pos("t/0=5@50"));
        assert_eq!(pos("t/0=5@50").union(&pos("t/0=5")), pos("t/0=5@50"));
    }

    #[test]
    fn intersect_takes_the_earlier_place_and_drops_what_one_side_lacks() {
        let i = pos("t/0=5@50,t/1=3@30,u/0=2").intersect(&pos("t/0=4@40,t/1=9@90"));
        assert_eq!(i, pos("t/0=4@40,t/1=3@30"));
    }

    #[test]
    fn a_topic_name_follows_kafka_s_rules() {
        assert_eq!(topic_name_error("shop.public.orders"), None);
        assert_eq!(topic_name_error(&"a".repeat(TOPIC_NAME_MAX)), None);
        for bad in ["", ".", "..", "a b", "a/b", "é"] {
            assert!(topic_name_error(bad).is_some(), "{bad:?}");
        }
        let long = topic_name_error(&"a".repeat(TOPIC_NAME_MAX + 1)).unwrap();
        assert!(long.contains("249"), "{long}");
    }
}
