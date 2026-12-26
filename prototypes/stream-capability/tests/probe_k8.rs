//! K8 (M21b, DA-SRC-43): what the Kafka source's consumer rests on, on Kafka 4.4, Kafka 3.9 and
//! Redpanda (`compose.yaml`), with `rdkafka` 0.40 (librdkafka 2.16):
//!
//! - k8a: a consumer with no `group.id`, partitions assigned by hand at stored offsets
//!   (`read_committed`, `auto.offset.reset=error`), reads exactly from them; a resumed one at a
//!   message's `offset + 1` reads the next message, the transaction markers skipped.
//! - k8b: a stored offset below the log's start (records deleted) or past its end: what the
//!   consumer reports.
//! - k8c: the topic deleted and created again under a reading consumer, and at a restart from a
//!   stored offset: what the consumer, the watermarks and the metadata say.
//! - k8d: partitions added to an assigned topic: when the metadata shows them, and that their
//!   messages come only once assigned.
//! - k8e: an open transaction: the high watermark, the last stable offset (statistics), and a
//!   `read_committed` consumer's position.
//! - k8f: the cluster id each broker reports.
//!
//! Each probe deletes its topics (the `Topics` guard), on success and on failure.
#![cfg(feature = "kafka")]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow};
use rdkafka::admin::{AdminClient, AdminOptions, NewPartitions, NewTopic, TopicReplication};
use rdkafka::client::{ClientContext, DefaultClientContext};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::error::KafkaError;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::statistics::Statistics;
use rdkafka::{Message, Offset, TopicPartitionList};
use stream_capability::kafka::{BROKERS, Topics, producer, uuid_like};

const T: Duration = Duration::from_secs(30);

/// A consumer as the source would open one: a group it never joins (manual `assign`, no
/// `subscribe`), no auto-commit, `read_committed`, and `auto.offset.reset=error` so a lost
/// position is an error, not a silent jump.
fn source_consumer(brokers: &str) -> Result<BaseConsumer> {
    Ok(ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", format!("k8-{}", uuid_like()))
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "error")
        .set("isolation.level", "read_committed")
        .create()?)
}

fn admin(brokers: &str) -> Result<AdminClient<DefaultClientContext>> {
    Ok(ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()?)
}

fn opts() -> AdminOptions {
    AdminOptions::new().request_timeout(Some(T))
}

/// Sends `n` committed records, one transaction, to `(topic, partition)`, keys `k<i>`.
async fn send_txn(p: &FutureProducer, topic: &str, partition: i32, from: usize, n: usize) -> Result<()> {
    p.begin_transaction()?;
    for i in from..from + n {
        p.send(
            FutureRecord::to(topic)
                .partition(partition)
                .key(&format!("k{i}"))
                .payload(&format!("v{i}")),
            Duration::from_secs(10),
        )
        .await
        .map_err(|(e, _)| anyhow!("{e}"))?;
    }
    p.commit_transaction(T)?;
    Ok(())
}

/// A non-transactional producer.
fn plain_producer(brokers: &str) -> Result<FutureProducer> {
    Ok(ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .create()?)
}

async fn send_plain(p: &FutureProducer, topic: &str, partition: i32, payload: &str) -> Result<()> {
    p.send(
        FutureRecord::to(topic).partition(partition).key("k").payload(payload),
        Duration::from_secs(10),
    )
    .await
    .map(|_| ())
    .map_err(|(e, _)| anyhow!("{e}"))
}

/// What one poll gave: a message `(partition, offset, payload)`, an error, or nothing.
#[derive(Debug)]
enum Polled {
    Msg(i32, i64, String),
    Err(String),
}

/// Polls for `d`, collecting what comes.
fn poll_for(c: &BaseConsumer, d: Duration) -> Vec<Polled> {
    let end = Instant::now() + d;
    let mut out = Vec::new();
    while Instant::now() < end {
        match c.poll(Duration::from_millis(100)) {
            Some(Ok(m)) => out.push(Polled::Msg(
                m.partition(),
                m.offset(),
                String::from_utf8_lossy(m.payload().unwrap_or_default()).into_owned(),
            )),
            Some(Err(e)) => out.push(Polled::Err(describe(&e))),
            None => {}
        }
    }
    out
}

/// Polls until `n` messages came or `T` passed; errors are collected too.
fn poll_n(c: &BaseConsumer, n: usize) -> Vec<Polled> {
    let end = Instant::now() + T;
    let mut out = Vec::new();
    while Instant::now() < end && out.iter().filter(|p| matches!(p, Polled::Msg(..))).count() < n {
        match c.poll(Duration::from_millis(100)) {
            Some(Ok(m)) => out.push(Polled::Msg(
                m.partition(),
                m.offset(),
                String::from_utf8_lossy(m.payload().unwrap_or_default()).into_owned(),
            )),
            Some(Err(e)) => out.push(Polled::Err(describe(&e))),
            None => {}
        }
    }
    out
}

fn describe(e: &KafkaError) -> String {
    match e.rdkafka_error_code() {
        Some(code) => format!("{code:?}: {e}"),
        None => format!("{e}"),
    }
}

fn msgs(p: &[Polled]) -> Vec<(i32, i64, String)> {
    p.iter()
        .filter_map(|p| match p {
            Polled::Msg(a, b, c) => Some((*a, *b, c.clone())),
            Polled::Err(_) => None,
        })
        .collect()
}

fn errs(p: &[Polled]) -> Vec<String> {
    p.iter()
        .filter_map(|p| match p {
            Polled::Err(e) => Some(e.clone()),
            Polled::Msg(..) => None,
        })
        .collect()
}

fn assign(c: &BaseConsumer, topic: &str, at: &[(i32, Offset)]) -> Result<()> {
    let mut tpl = TopicPartitionList::new();
    for (p, o) in at {
        tpl.add_partition_offset(topic, *p, *o)?;
    }
    c.assign(&tpl)?;
    Ok(())
}

#[tokio::test]
async fn k8a_assign_and_seek_without_a_group() -> Result<()> {
    for (name, brokers) in BROKERS {
        let topic = format!("k8a-{}", uuid_like());
        let _g = Topics::create(brokers, &[(&topic, 3)]).await?;
        let p = producer(brokers, &format!("k8a-{}", uuid_like()))?;
        p.init_transactions(T)?;
        // Two transactions per partition: offsets 0..4 data, 5 marker, 6..10 data, 11 marker.
        for part in 0..3 {
            send_txn(&p, &topic, part, 0, 5).await?;
            send_txn(&p, &topic, part, 5, 5).await?;
        }
        // Without a group.id: can a consumer be assigned at all?
        let groupless: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "error")
            .set("isolation.level", "read_committed")
            .create()?;
        let mut one = TopicPartitionList::new();
        one.add_partition_offset(&topic, 0, Offset::Offset(0))?;
        println!("k8a {name}: assign without a group.id → {:?}", groupless.assign(&one));
        let c = source_consumer(brokers)?;
        // p0 from its start, p1 after its first transaction's last message (offset 4 + 1 = 5,
        // the marker), p2 from offset 7.
        assign(&c, &topic, &[(0, Offset::Offset(0)), (1, Offset::Offset(5)), (2, Offset::Offset(7))])?;
        let got = poll_n(&c, 10 + 5 + 3);
        let m = msgs(&got);
        let first = |part: i32| m.iter().filter(|x| x.0 == part).map(|x| x.1).min();
        let count = |part: i32| m.iter().filter(|x| x.0 == part).count();
        let pos = c.position()?;
        let positions: Vec<(i32, Offset)> =
            pos.elements().iter().map(|e| (e.partition(), e.offset())).collect();
        let (_, hw0) = c.fetch_watermarks(&topic, 0, T)?;
        println!(
            "k8a {name}: assigned (a group never joined); p0 first {:?} count {}, p1 first {:?} count {}, p2 first {:?} count {}; errors {:?}; positions after {:?}; p0 high watermark {hw0}",
            first(0), count(0), first(1), count(1), first(2), count(2), errs(&got), positions
        );
        // Resume: a new consumer at the last p0 message's offset + 1 reads nothing more (only
        // the marker is left), and at offset 4 + 1 the next data message is offset 6.
        let c2 = source_consumer(brokers)?;
        assign(&c2, &topic, &[(0, Offset::Offset(5))])?;
        let resumed = poll_n(&c2, 1);
        let last = m.iter().filter(|x| x.0 == 0).map(|x| x.1).max().unwrap_or(-1);
        let c3 = source_consumer(brokers)?;
        assign(&c3, &topic, &[(0, Offset::Offset(last + 1))])?;
        let after_last = poll_for(&c3, Duration::from_secs(3));
        let pos3: Vec<(i32, Offset)> =
            c3.position()?.elements().iter().map(|e| (e.partition(), e.offset())).collect();
        println!(
            "k8a {name}: resumed at 5 → {:?} (errors {:?}); at last+1 = {} → {:?}, position {:?}",
            msgs(&resumed).first(), errs(&resumed), last + 1, msgs(&after_last), pos3
        );
        // Offsets committed to the never-joined group (for lag tools), then read back.
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&topic, 0, Offset::Offset(3))?;
        let commit = c.commit(&tpl, rdkafka::consumer::CommitMode::Sync);
        let back = c.committed(T).map(|t| t.elements().iter().map(|e| (e.partition(), e.offset())).collect::<Vec<_>>());
        println!("k8a {name}: commit to the group → {commit:?}; committed read back {back:?}");
    }
    Ok(())
}

#[tokio::test]
async fn k8b_offsets_out_of_range() -> Result<()> {
    for (name, brokers) in BROKERS {
        let topic = format!("k8b-{}", uuid_like());
        let _g = Topics::create(brokers, &[(&topic, 1)]).await?;
        let p = plain_producer(brokers)?;
        for i in 0..10 {
            send_plain(&p, &topic, 0, &format!("v{i}")).await?;
        }
        // Delete the records before offset 5: the log now starts at 5.
        let mut del = TopicPartitionList::new();
        del.add_partition_offset(&topic, 0, Offset::Offset(5))?;
        let deleted = admin(brokers)?.delete_records(&del, &opts()).await;
        let c = source_consumer(brokers)?;
        let (lo, hi) = c.fetch_watermarks(&topic, 0, T)?;
        println!("k8b {name}: delete_records to 5 → {:?}; watermarks ({lo}, {hi})", deleted.map(|t| t.elements().iter().map(|e| (e.partition(), e.offset(), e.error().err().map(|x| x.to_string()))).collect::<Vec<_>>()));
        for at in [2i64, hi, hi + 5] {
            let c = source_consumer(brokers)?;
            assign(&c, &topic, &[(0, Offset::Offset(at))])?;
            let got = poll_for(&c, Duration::from_secs(4));
            let pos: Vec<(i32, Offset)> =
                c.position()?.elements().iter().map(|e| (e.partition(), e.offset())).collect();
            println!(
                "k8b {name}: stored {at} (log {lo}..{hi}): messages {:?}, errors {:?}, position {:?}",
                msgs(&got), errs(&got), pos
            );
        }
        // Earliest after a seek past the end: the reset a re-read would do by hand.
        let c = source_consumer(brokers)?;
        assign(&c, &topic, &[(0, Offset::Beginning)])?;
        let got = poll_n(&c, 5);
        println!("k8b {name}: Offset::Beginning → first {:?}, errors {:?}", msgs(&got).first(), errs(&got));
    }
    Ok(())
}

#[tokio::test]
async fn k8c_topic_created_again() -> Result<()> {
    for (name, brokers) in BROKERS {
        let topic = format!("k8c-{}", uuid_like());
        let a = admin(brokers)?;
        let _g = Topics::create(brokers, &[(&topic, 1)]).await?;
        let p = plain_producer(brokers)?;
        for i in 0..10 {
            send_plain(&p, &topic, 0, &format!("old{i}")).await?;
        }
        let c = source_consumer(brokers)?;
        let cluster_before = c.client().fetch_cluster_id(T);
        assign(&c, &topic, &[(0, Offset::Offset(4))])?;
        let before = poll_n(&c, 6);
        // Delete and create it again while the consumer reads.
        a.delete_topics(&[&topic], &opts()).await?;
        let gone = poll_for(&c, Duration::from_secs(5));
        let mut created = None;
        let start = Instant::now();
        while start.elapsed() < T {
            let r = a
                .create_topics(&[NewTopic::new(&topic, 1, TopicReplication::Fixed(1))], &opts())
                .await?;
            match r.into_iter().next() {
                Some(Ok(_)) => {
                    created = Some(start.elapsed());
                    break;
                }
                Some(Err((_, e))) => {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    if start.elapsed() >= T {
                        println!("k8c {name}: create again failed: {e}");
                    }
                }
                None => break,
            }
        }
        for i in 0..3 {
            send_plain(&p, &topic, 0, &format!("new{i}")).await?;
        }
        let after = poll_for(&c, Duration::from_secs(10));
        let (lo, hi) = c.fetch_watermarks(&topic, 0, T)?;
        let cluster_after = c.client().fetch_cluster_id(T);
        let md = c.fetch_metadata(Some(&topic), T)?;
        let md_topic: Vec<String> = md
            .topics()
            .iter()
            .map(|t| format!("{} partitions {} error {:?}", t.name(), t.partitions().len(), t.error()))
            .collect();
        println!(
            "k8c {name}: before: {:?}; while gone: msgs {:?} errors {:?}; created again after {created:?}; after: msgs {:?} errors {:?}; watermarks ({lo}, {hi}); cluster {cluster_before:?} → {cluster_after:?}; metadata {md_topic:?}",
            msgs(&before).len(), msgs(&gone), errs(&gone), msgs(&after), errs(&after)
        );
        // A restart from the stored offset 10 (past the new end) and from 1 (inside it).
        for at in [10i64, 1] {
            let c = source_consumer(brokers)?;
            assign(&c, &topic, &[(0, Offset::Offset(at))])?;
            let got = poll_for(&c, Duration::from_secs(4));
            println!(
                "k8c {name}: restart at stored {at}: msgs {:?} errors {:?}",
                msgs(&got), errs(&got)
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn k8d_partitions_added() -> Result<()> {
    for (name, brokers) in BROKERS {
        let topic = format!("k8d-{}", uuid_like());
        let _g = Topics::create(brokers, &[(&topic, 2)]).await?;
        let c = source_consumer(brokers)?;
        assign(&c, &topic, &[(0, Offset::Beginning), (1, Offset::Beginning)])?;
        let p = plain_producer(brokers)?;
        send_plain(&p, &topic, 0, "p0").await?;
        let _ = poll_n(&c, 1);
        admin(brokers)?
            .create_partitions(&[NewPartitions::new(&topic, 4)], &opts())
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| anyhow!("no result"))?
            .map_err(|(t, e)| anyhow!("{t}: {e}"))?;
        let start = Instant::now();
        let mut seen = None;
        while start.elapsed() < T {
            let md = c.fetch_metadata(Some(&topic), Duration::from_secs(5))?;
            if md.topics().first().map(|t| t.partitions().len()) == Some(4) {
                seen = Some(start.elapsed());
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // A producer learns of new partitions only at its metadata refresh (5 min by default:
        // measured, a 30 s retry never got through); a new one knows them.
        let p = plain_producer(brokers)?;
        let start = Instant::now();
        let mut producer_retries = 0;
        for (part, payload) in [(2, "p2"), (3, "p3")] {
            loop {
                match send_plain(&p, &topic, part, payload).await {
                    Ok(()) => break,
                    Err(_) if start.elapsed() < T => {
                        producer_retries += 1;
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        println!("k8d {name}: the producer sent to the new partitions after {:?} ({producer_retries} retries)", start.elapsed());
        let unassigned = poll_for(&c, Duration::from_secs(3));
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&topic, 2, Offset::Beginning)?;
        tpl.add_partition_offset(&topic, 3, Offset::Beginning)?;
        let inc = c.incremental_assign(&tpl);
        let assigned = poll_n(&c, 2);
        let positions: Vec<(i32, Offset)> =
            c.position()?.elements().iter().map(|e| (e.partition(), e.offset())).collect();
        println!(
            "k8d {name}: 4 partitions in the metadata after {seen:?}; before assigning: msgs {:?}; incremental_assign {inc:?}; after: msgs {:?} errors {:?}; positions {:?}",
            msgs(&unassigned), msgs(&assigned), errs(&assigned), positions
        );
    }
    Ok(())
}

struct Stats(Arc<Mutex<Option<Statistics>>>);

impl ClientContext for Stats {
    fn stats(&self, s: Statistics) {
        *self.0.lock().unwrap() = Some(s);
    }
}
impl ConsumerContext for Stats {}

#[tokio::test]
async fn k8e_an_open_transaction_and_the_last_stable_offset() -> Result<()> {
    for (name, brokers) in BROKERS {
        let topic = format!("k8e-{}", uuid_like());
        let _g = Topics::create(brokers, &[(&topic, 1)]).await?;
        let p = producer(brokers, &format!("k8e-{}", uuid_like()))?;
        p.init_transactions(T)?;
        send_txn(&p, &topic, 0, 0, 3).await?; // offsets 0..2, marker 3
        // An open transaction: offsets 4..8, not committed.
        p.begin_transaction()?;
        for i in 0..5 {
            p.send(
                FutureRecord::to(&topic).partition(0).key("o").payload(&format!("open{i}")),
                Duration::from_secs(10),
            )
            .await
            .map_err(|(e, _)| anyhow!("{e}"))?;
        }
        p.flush(T)?;
        let stats = Arc::new(Mutex::new(None));
        let c: BaseConsumer<Stats> = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", format!("k8e-{}", uuid_like()))
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "error")
            .set("isolation.level", "read_committed")
            .set("statistics.interval.ms", "500")
            .create_with_context(Stats(stats.clone()))?;
        let (lo, hi) = c.fetch_watermarks(&topic, 0, T)?;
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&topic, 0, Offset::Beginning)?;
        c.assign(&tpl)?;
        let mut got = Vec::new();
        let end = Instant::now() + Duration::from_secs(4);
        while Instant::now() < end {
            if let Some(Ok(m)) = c.poll(Duration::from_millis(100)) {
                got.push(m.offset());
            }
        }
        let partition_stats = |s: &Option<Statistics>| {
            s.as_ref().and_then(|s| {
                s.topics.get(&topic).and_then(|t| t.partitions.get(&0)).map(|p| {
                    (p.lo_offset, p.hi_offset, p.ls_offset, p.consumer_lag, p.next_offset)
                })
            })
        };
        let open = partition_stats(&stats.lock().unwrap());
        let pos: Vec<Offset> = c.position()?.elements().iter().map(|e| e.offset()).collect();
        p.commit_transaction(T)?;
        let end = Instant::now() + Duration::from_secs(4);
        while Instant::now() < end {
            if let Some(Ok(m)) = c.poll(Duration::from_millis(100)) {
                got.push(m.offset());
            }
        }
        let committed = partition_stats(&stats.lock().unwrap());
        let (_, hi2) = c.fetch_watermarks(&topic, 0, T)?;
        println!(
            "k8e {name}: open txn: fetch_watermarks ({lo}, {hi}); read {:?}; position {pos:?}; stats (lo, hi, ls, lag, next) {open:?}; after commit: stats {committed:?}, watermark {hi2}",
            got
        );
    }
    Ok(())
}

#[tokio::test]
async fn k8f_cluster_ids() -> Result<()> {
    for (name, brokers) in BROKERS {
        let c = source_consumer(brokers)?;
        let a = c.client().fetch_cluster_id(T);
        let b = source_consumer(brokers)?.client().fetch_cluster_id(T);
        println!("k8f {name}: cluster id {a:?}, a second client {b:?}");
    }
    Ok(())
}

/// The message at `offset`, read by a fresh consumer: `(offset, timestamp)`, `Err` text when the
/// consumer reports an error, `None` when nothing came in 5 s.
fn read_at(brokers: &str, topic: &str, offset: i64) -> Result<Option<std::result::Result<(i64, Option<i64>), String>>> {
    let c = source_consumer(brokers)?;
    assign(&c, topic, &[(0, Offset::Offset(offset))])?;
    let end = Instant::now() + Duration::from_secs(5);
    while Instant::now() < end {
        match c.poll(Duration::from_millis(100)) {
            Some(Ok(m)) => return Ok(Some(Ok((m.offset(), m.timestamp().to_millis())))),
            Some(Err(e)) => return Ok(Some(Err(describe(&e)))),
            None => {}
        }
    }
    Ok(None)
}

#[tokio::test]
async fn k8g_the_fingerprint_of_a_stored_offset() -> Result<()> {
    for (name, brokers) in BROKERS {
        let topic = format!("k8g-{}", uuid_like());
        let a = admin(brokers)?;
        let _g = Topics::create(brokers, &[(&topic, 1)]).await?;
        let p = producer(brokers, &format!("k8g-{}", uuid_like()))?;
        p.init_transactions(T)?;
        for i in 0..5 {
            send_txn(&p, &topic, 0, i * 2, 2).await?;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // The stream read a message at `last` and stored `last + 1`, with its timestamp.
        let c = source_consumer(brokers)?;
        assign(&c, &topic, &[(0, Offset::Beginning)])?;
        let read = poll_n(&c, 7);
        let (_, last, _) = msgs(&read)[6].clone();
        let fingerprint = read_at(brokers, &topic, last)?;
        let again = read_at(brokers, &topic, last)?;
        // Delete it, create it again, and write more than `last + 1` messages, later.
        a.delete_topics(&[&topic], &opts()).await?;
        let start = Instant::now();
        loop {
            let r = a
                .create_topics(&[NewTopic::new(&topic, 1, TopicReplication::Fixed(1))], &opts())
                .await?;
            if matches!(r.first(), Some(Ok(_))) || start.elapsed() > T {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let p2 = producer(brokers, &format!("k8g-{}", uuid_like()))?;
        p2.init_transactions(T)?;
        for i in 0..10 {
            send_txn(&p2, &topic, 0, 100 + i * 2, 2).await?;
        }
        let recreated = read_at(brokers, &topic, last)?;
        println!(
            "k8g {name}: last message read at {last}: fingerprint {fingerprint:?}, read again {again:?}; the topic created again with 20 messages: at {last} → {recreated:?}"
        );
    }
    Ok(())
}
