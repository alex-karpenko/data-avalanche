//! K1, K2 (M20b, DA-SINK-17): Kafka transactions and producer fencing, on Kafka 4.4, Kafka 3.9
//! and Redpanda (`compose.yaml`):
//!
//! - K1: a `read_committed` consumer sees only committed records; `read_uncommitted` sees the
//!   aborted ones too.
//! - K2: a new producer with the same `transactional.id` fences the old one: the old one's commit
//!   and late send fail, its records are never visible; a crashed owner's open transaction is
//!   aborted by the next owner's `init_transactions`.
//!
//! Each probe deletes its topics (the `Topics` guard), on success and on failure.
#![cfg(feature = "kafka")]

use std::time::{Duration, Instant};

use anyhow::{Result, anyhow};
use rdkafka::Message;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};
use stream_capability::kafka::{BROKERS, Topics, consumer, producer, uuid_like};

const T: Duration = Duration::from_secs(30);

async fn send(p: &FutureProducer, topic: &str, payload: &str) -> Result<()> {
    p.send(
        FutureRecord::to(topic)
            .partition(0)
            .key("k")
            .payload(payload),
        Duration::from_secs(10),
    )
    .await
    .map(|_| ())
    .map_err(|(e, _)| anyhow!("{e}"))
}

/// The payloads of partition 0, read from the beginning up to the partition's high watermark
/// (for a `read_committed` consumer the last stable offset), fetched before reading. Reaching
/// the end is judged by the consumer's position, so aborted records and control records, which
/// the consumer doesn't return, still count. A deadline that passes first is an error.
fn read_all(brokers: &str, isolation: &str, topic: &str) -> Result<Vec<String>> {
    let c: BaseConsumer = consumer(brokers, isolation)?;
    let (_, high) = c.fetch_watermarks(topic, 0, T)?;
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, 0, Offset::Beginning)?;
    c.assign(&tpl)?;
    let mut out = Vec::new();
    let mut next = 0i64;
    let deadline = Instant::now() + T;
    while next < high {
        if Instant::now() > deadline {
            return Err(anyhow!(
                "{isolation} read of {topic} stopped at {next} before the watermark {high}"
            ));
        }
        if let Some(m) = c.poll(Duration::from_millis(200)) {
            let m = m?;
            out.push(String::from_utf8_lossy(m.payload().unwrap_or_default()).into_owned());
            next = next.max(m.offset() + 1);
        }
        if let Ok(pos) = c.position()
            && let Some(Offset::Offset(o)) = pos.elements().first().map(|e| e.offset())
        {
            next = next.max(o);
        }
    }
    Ok(out)
}

/// The error's code and fatality, as the result lines print them.
fn describe(e: &KafkaError) -> String {
    match e {
        KafkaError::Transaction(t) => format!(
            "{:?} fatal={} requires_abort={}",
            t.code(),
            t.is_fatal(),
            t.txn_requires_abort()
        ),
        other => format!("{other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn k1_read_committed_sees_only_committed_records() -> Result<()> {
    for (name, brokers) in BROKERS {
        let run = uuid_like();
        let topic = format!("k1-{run}");
        let _topics = Topics::create(brokers, &[(&topic, 1)]).await?;
        let p = producer(brokers, &format!("k1-{run}"))?;
        p.init_transactions(T)?;
        p.begin_transaction()?;
        for i in 0..5 {
            send(&p, &topic, &format!("c{i}")).await?;
        }
        p.commit_transaction(T)?;
        p.begin_transaction()?;
        for i in 0..3 {
            send(&p, &topic, &format!("a{i}")).await?;
        }
        p.abort_transaction(T)?;

        let committed = read_all(brokers, "read_committed", &topic)?;
        let uncommitted = read_all(brokers, "read_uncommitted", &topic)?;
        println!(
            "K1 {name}: read_committed={} read_uncommitted={}",
            committed.len(),
            uncommitted.len()
        );
        assert_eq!(committed.len(), 5, "{name}: {committed:?}");
        assert!(committed.iter().all(|s| s.starts_with('c')), "{name}");
        // 5 + 3 records, plus control records which the consumer doesn't return.
        assert_eq!(uncommitted.len(), 8, "{name}: {uncommitted:?}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn k2_a_new_producer_fences_the_old() -> Result<()> {
    for (name, brokers) in BROKERS {
        let run = uuid_like();
        let topic = format!("k2a-{run}");
        let id = format!("k2a-{run}");
        let _topics = Topics::create(brokers, &[(&topic, 1)]).await?;
        let a = producer(brokers, &id)?;
        a.init_transactions(T)?;
        a.begin_transaction()?;
        send(&a, &topic, "a0").await?;
        send(&a, &topic, "a1").await?;
        let b = producer(brokers, &id)?;
        b.init_transactions(T)?;
        let err = a
            .commit_transaction(T)
            .expect_err("A's commit must fail once B has init'd");
        println!("K2 fence {name}: A commit -> {}", describe(&err));
        assert!(
            matches!(err, KafkaError::Transaction(_)),
            "{name}: not a transaction error: {err:?}"
        );
        assert!(
            read_all(brokers, "read_committed", &topic)?.is_empty(),
            "{name}: A's records are visible"
        );
        b.begin_transaction()?;
        send(&b, &topic, "b0").await?;
        b.commit_transaction(T)?;
        let got = read_all(brokers, "read_committed", &topic)?;
        println!("K2 fence {name}: after B commits, read_committed={got:?}");
        assert_eq!(got, vec!["b0".to_string()], "{name}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn k2_a_crash_mid_transaction_is_aborted_by_the_next_owner() -> Result<()> {
    for (name, brokers) in BROKERS {
        let run = uuid_like();
        let topic = format!("k2b-{run}");
        let id = format!("k2b-{run}");
        let _topics = Topics::create(brokers, &[(&topic, 1)]).await?;
        let a = producer(brokers, &id)?;
        a.init_transactions(T)?;
        a.begin_transaction()?;
        send(&a, &topic, "a0").await?;
        send(&a, &topic, "a1").await?;
        std::mem::forget(a); // a crashed process: no abort, no close
        let b = producer(brokers, &id)?;
        let t0 = Instant::now();
        b.init_transactions(T)?;
        let took = t0.elapsed();
        b.begin_transaction()?;
        send(&b, &topic, "b0").await?;
        b.commit_transaction(T)?;
        let got = read_all(brokers, "read_committed", &topic)?;
        println!("K2 crash {name}: B init_transactions took {took:?}; read_committed={got:?}");
        assert_eq!(got, vec!["b0".to_string()], "{name}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn k2_a_fenced_producers_late_send_lands_nowhere() -> Result<()> {
    for (name, brokers) in BROKERS {
        let run = uuid_like();
        let topic = format!("k2c-{run}");
        let id = format!("k2c-{run}");
        let _topics = Topics::create(brokers, &[(&topic, 1)]).await?;
        let a = producer(brokers, &id)?;
        a.init_transactions(T)?;
        a.begin_transaction()?;
        send(&a, &topic, "a0").await?;
        let b = producer(brokers, &id)?;
        b.init_transactions(T)?;
        let late = send(&a, &topic, "a-late").await;
        println!("K2 late send {name}: send -> {late:?}");
        let commit = a.commit_transaction(T);
        println!(
            "K2 late send {name}: commit -> {}",
            commit.as_ref().err().map(describe).unwrap_or("Ok".into())
        );
        assert!(late.is_err(), "{name}: the late send succeeded");
        assert!(commit.is_err(), "{name}: the late commit succeeded");
        // Positive control: B's record is read, and nothing of A's.
        b.begin_transaction()?;
        send(&b, &topic, "b0").await?;
        b.commit_transaction(T)?;
        let got = read_all(brokers, "read_committed", &topic)?;
        println!("K2 late send {name}: read_committed={got:?}");
        assert_eq!(got, vec!["b0".to_string()], "{name}");
    }
    Ok(())
}
