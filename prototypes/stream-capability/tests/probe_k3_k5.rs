//! K3, K4, K5 (M20b, DA-SINK-17), on Kafka 4.4, Kafka 3.9 and Redpanda (`compose.yaml`):
//!
//! - K3: marker records written in the same transaction as the data, read back from a compacted
//!   topic: only the committed transaction's markers are seen.
//! - K4: a transaction past `transaction.timeout.ms` is aborted by the broker; an open
//!   transaction holds back a `read_committed` reader behind it (the last stable offset).
//! - K5: the message size limits (client and topic), and what compression does to a batch of
//!   Debezium JSON.
//!
//! Each probe deletes its topics (the `Topics` guard), on success and on failure.
#![cfg(feature = "kafka")]

use std::collections::BTreeMap;
use std::process::Command;
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow};
use rdkafka::Message;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};
use stream_capability::kafka::{
    BROKERS, TopicSpec, Topics, consumer, producer, producer_with, read_records, uuid_like,
};

const T: Duration = Duration::from_secs(30);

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

/// A 40-byte JSON marker.
fn marker(txn: u32, i: u32) -> String {
    let base = format!("{{\"txn\":{txn},\"n\":{i:04},\"pad\":\"\"}}");
    let pad = "x".repeat(40 - base.len());
    let m = format!("{{\"txn\":{txn},\"n\":{i:04},\"pad\":\"{pad}\"}}");
    assert_eq!(m.len(), 40);
    m
}

/// Enqueues a record on partition 0 and returns its delivery future.
fn enqueue(
    p: &FutureProducer,
    topic: &str,
    key: &str,
    payload: &str,
) -> Result<rdkafka::producer::DeliveryFuture> {
    p.send_result(
        FutureRecord::to(topic)
            .partition(0)
            .key(key)
            .payload(payload),
    )
    .map_err(|(e, _)| anyhow!("{e}"))
}

async fn delivered(fs: Vec<rdkafka::producer::DeliveryFuture>) -> Result<()> {
    for f in fs {
        f.await?.map_err(|(e, _)| anyhow!("{e}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn k3_markers_commit_with_the_data() -> Result<()> {
    for (name, brokers) in BROKERS {
        let run = uuid_like();
        let markers = format!("k3-markers-{run}");
        let data: Vec<String> = (0..10).map(|i| format!("k3-data{i}-{run}")).collect();
        let mut spec: Vec<TopicSpec> =
            vec![(markers.as_str(), 1, &[("cleanup.policy", "compact")])];
        spec.extend(data.iter().map(|d| (d.as_str(), 1, &[][..])));
        let _topics = Topics::create_with(brokers, &spec).await?;

        let p = producer(brokers, &format!("k3-{run}"))?;
        p.init_transactions(T)?;
        // Transaction 1: 100 records to each data topic and the 1,000 markers, committed.
        p.begin_transaction()?;
        let mut fs = Vec::new();
        for d in &data {
            for i in 0..100 {
                fs.push(enqueue(&p, d, &format!("r{i}"), &format!("v{i}"))?);
            }
        }
        for i in 0..1000 {
            fs.push(enqueue(&p, &markers, &format!("p/t{i:04}"), &marker(1, i))?);
        }
        delivered(fs).await?;
        p.commit_transaction(T)?;
        // Transaction 2: the same keys, new values, aborted.
        p.begin_transaction()?;
        let mut fs = Vec::new();
        for i in 0..1000 {
            fs.push(enqueue(&p, &markers, &format!("p/t{i:04}"), &marker(2, i))?);
        }
        delivered(fs).await?;
        p.abort_transaction(T)?;

        let (recs, took) = read_records(brokers, "read_committed", &markers)?;
        let mut last: BTreeMap<String, String> = BTreeMap::new();
        for (k, v) in &recs {
            last.insert(k.clone(), v.clone());
        }
        let txn1 = last
            .iter()
            .filter(|(k, v)| {
                let i: u32 = k[3..].parse().unwrap();
                **v == marker(1, i)
            })
            .count();
        let (all, _) = read_records(brokers, "read_uncommitted", &markers)?;
        println!(
            "K3 {name}: read_committed {} records, {} keys, {txn1} with txn 1's value; \
             read_uncommitted {} records; read-back {} ms",
            recs.len(),
            last.len(),
            all.len(),
            took.as_millis()
        );
        assert_eq!(recs.len(), 1000, "{name}");
        assert_eq!(last.len(), 1000, "{name}");
        assert_eq!(txn1, 1000, "{name}");
        assert_eq!(
            all.len(),
            2000,
            "{name}: aborted markers visible to uncommitted"
        );
        for d in &data {
            let (r, _) = read_records(brokers, "read_committed", d)?;
            assert_eq!(r.len(), 100, "{name}: {d}");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn k4_a_transaction_past_its_timeout_is_aborted() -> Result<()> {
    // 15 s is the brief's wait; the brokers check for timed-out transactions only every
    // `transaction.abort.timed.out.transaction.cleanup.interval.ms` (10 s by default), so a
    // transaction can outlive its timeout by up to that interval. The first wait is recorded,
    // the second (timeout + two intervals) is asserted.
    for (name, brokers) in BROKERS {
        for (wait, asserted) in [(15u64, false), (30, true)] {
            let run = uuid_like();
            let topic = format!("k4a-{run}");
            let _topics = Topics::create(brokers, &[(&topic, 1)]).await?;
            let p = producer_with(
                brokers,
                &format!("k4a-{run}"),
                &[("transaction.timeout.ms", "10000")],
            )?;
            p.init_transactions(T)?;
            p.begin_transaction()?;
            for i in 0..3 {
                delivered(vec![enqueue(&p, &topic, "k", &format!("v{i}"))?]).await?;
            }
            tokio::time::sleep(Duration::from_secs(wait)).await;
            let r = p.commit_transaction(T);
            match &r {
                Ok(()) => println!("K4 timeout {name}: commit after {wait} s SUCCEEDED"),
                Err(e) => println!(
                    "K4 timeout {name}: commit after {wait} s -> {}",
                    describe(e)
                ),
            }
            if let Err(KafkaError::Transaction(t)) = &r
                && t.txn_requires_abort()
            {
                let _ = p.abort_transaction(T);
            }
            let (got, _) = read_records(brokers, "read_committed", &topic)?;
            println!(
                "K4 timeout {name}: after {wait} s read_committed={} records",
                got.len()
            );
            // Either way the outcome is whole: all three records, or none.
            assert_eq!(got.len(), if r.is_ok() { 3 } else { 0 }, "{name} {wait} s");
            if asserted {
                assert!(r.is_err(), "{name}: the commit past the timeout succeeded");
            }
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn k4_an_open_transaction_stalls_read_committed() -> Result<()> {
    for (name, brokers) in BROKERS {
        let run = uuid_like();
        let topic = format!("k4b-{run}");
        let _topics = Topics::create(brokers, &[(&topic, 1)]).await?;
        let a = producer(brokers, &format!("k4b-a-{run}"))?;
        let b = producer(brokers, &format!("k4b-b-{run}"))?;
        a.init_transactions(T)?;
        b.init_transactions(T)?;
        a.begin_transaction()?;
        delivered(vec![enqueue(&a, &topic, "k", "a0")?]).await?;
        b.begin_transaction()?;
        let fs = (0..5)
            .map(|i| enqueue(&b, &topic, "k", &format!("b{i}")))
            .collect::<Result<Vec<_>>>()?;
        delivered(fs).await?;
        b.commit_transaction(T)?;

        let c: BaseConsumer = consumer(brokers, "read_committed")?;
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&topic, 0, Offset::Beginning)?;
        c.assign(&tpl)?;
        let mut got: Vec<(i64, String)> = Vec::new();
        let stall_start = Instant::now();
        while stall_start.elapsed() < Duration::from_secs(5) {
            if let Some(m) = c.poll(Duration::from_millis(200)) {
                let m = m?;
                got.push((
                    m.offset(),
                    String::from_utf8_lossy(m.payload().unwrap_or_default()).into_owned(),
                ));
            }
        }
        let during = got.len();
        a.commit_transaction(T)?;
        let committed_at = Instant::now();
        let deadline = committed_at + T;
        let mut first_after = None;
        while got.len() < 6 && Instant::now() < deadline {
            if let Some(m) = c.poll(Duration::from_millis(200)) {
                let m = m?;
                first_after.get_or_insert(committed_at.elapsed());
                got.push((
                    m.offset(),
                    String::from_utf8_lossy(m.payload().unwrap_or_default()).into_owned(),
                ));
            }
        }
        println!(
            "K4 stall {name}: {during} records in the first {} ms while A was open; after A's \
             commit the first arrived in {} ms; order {:?}",
            stall_start
                .elapsed()
                .min(Duration::from_secs(5))
                .as_millis(),
            first_after.map_or(-1, |d| d.as_millis() as i64),
            got
        );
        assert_eq!(
            during, 0,
            "{name}: records leaked past the open transaction"
        );
        let payloads: Vec<&str> = got.iter().map(|(_, p)| p.as_str()).collect();
        assert_eq!(payloads, ["a0", "b0", "b1", "b2", "b3", "b4"], "{name}");
        assert!(got.windows(2).all(|w| w[0].0 < w[1].0), "{name}: {got:?}");
    }
    Ok(())
}

/// The sink's producer: idempotent, `acks=all`, `murmur2_random`, transactional id `k5-<run>`,
/// with the probe's size or codec settings, already `init_transactions`'d.
fn k5_producer(brokers: &str, id: &str, overrides: &[(&str, &str)]) -> Result<FutureProducer> {
    let p = producer_with(brokers, id, overrides)?;
    p.init_transactions(T)?;
    Ok(p)
}

fn code(e: &KafkaError) -> String {
    match e {
        KafkaError::MessageProduction(c) => format!("{c:?}"),
        other => format!("{other:?}"),
    }
}

/// Produces one value in its own transaction: committed when delivered, aborted otherwise.
/// `"delivered"`, or the place and code of the failure.
async fn try_send(p: &FutureProducer, topic: &str, value: &[u8]) -> String {
    if let Err(e) = p.begin_transaction() {
        return format!("begin: {e}");
    }
    let r = match p.send_result(FutureRecord::to(topic).partition(0).key("k").payload(value)) {
        Err((e, _)) => format!("refused at produce: {}", code(&e)),
        Ok(f) => match f.await {
            Ok(Ok(_)) => "delivered".to_string(),
            Ok(Err((e, _))) => format!("failed at delivery: {}", code(&e)),
            Err(e) => format!("delivery future: {e}"),
        },
    };
    if r == "delivered" {
        if let Err(e) = p.commit_transaction(T) {
            return format!("commit: {}", describe(&e));
        }
    } else {
        let _ = p.abort_transaction(T);
    }
    r
}

#[tokio::test(flavor = "multi_thread")]
async fn k5_an_oversized_message_is_refused() -> Result<()> {
    for (name, brokers) in BROKERS {
        let run = uuid_like();
        let dflt = format!("k5a-default-{run}");
        let big = format!("k5a-big-{run}");
        let spec: Vec<TopicSpec> = vec![
            (dflt.as_str(), 1, &[]),
            (big.as_str(), 1, &[("max.message.bytes", "4194304")]),
        ];
        let _topics = Topics::create_with(brokers, &spec).await?;
        let value = vec![b'x'; 2 * 1024 * 1024];

        // Defaults everywhere.
        let p = k5_producer(brokers, &format!("k5-{run}"), &[])?;
        let default_result = try_send(&p, &dflt, &value).await;
        // Producer raised, topic at its default: the broker's limit.
        let p4 = k5_producer(
            brokers,
            &format!("k5-{run}-4"),
            &[("message.max.bytes", "4194304")],
        )?;
        let topic_limit = try_send(&p4, &dflt, &value).await;
        // Topic raised, producer at its default: the client's limit.
        let client_limit = try_send(&p, &big, &value).await;
        // Both raised.
        let both = try_send(&p4, &big, &value).await;
        println!(
            "K5 size {name}: 2 MiB, defaults -> {default_result}; producer 4 MiB + default topic \
             -> {topic_limit}; default producer + 4 MiB topic -> {client_limit}; both 4 MiB -> \
             {both}"
        );
        assert!(default_result.contains("MessageSizeTooLarge"), "{name}");
        assert_eq!(both, "delivered", "{name}");
        // Recorded, asserted to be a refusal at least.
        assert_ne!(topic_limit, "delivered", "{name}");
        assert_ne!(client_limit, "delivered", "{name}");
    }
    Ok(())
}

/// A Debezium PostgreSQL `c` event as Kafka Connect's `JsonConverter` writes it with schemas on.
fn debezium_value(i: u64) -> String {
    const COLS: &str = r#"[{"type":"int32","optional":false,"field":"id"},{"type":"int32","optional":false,"field":"customer_id"},{"type":"string","optional":false,"field":"status"},{"type":"bytes","optional":false,"name":"org.apache.kafka.connect.data.Decimal","version":1,"parameters":{"scale":"2"},"field":"amount"},{"type":"string","optional":false,"field":"currency"},{"type":"int16","optional":false,"field":"quantity"},{"type":"string","optional":true,"field":"note"},{"type":"int64","optional":false,"name":"io.debezium.time.MicroTimestamp","version":1,"field":"created_at"},{"type":"int64","optional":true,"name":"io.debezium.time.MicroTimestamp","version":1,"field":"updated_at"},{"type":"boolean","optional":false,"field":"is_paid"},{"type":"double","optional":true,"field":"discount_ratio"},{"type":"string","optional":false,"name":"io.debezium.data.Uuid","version":1,"field":"external_id"}]"#;
    let value_schema = |field: &str| {
        format!(
            r#"{{"type":"struct","fields":{COLS},"optional":true,"name":"shop.public.orders.Value","field":"{field}"}}"#
        )
    };
    let source_schema = r#"{"type":"struct","fields":[{"type":"string","optional":false,"field":"version"},{"type":"string","optional":false,"field":"connector"},{"type":"string","optional":false,"field":"name"},{"type":"int64","optional":false,"field":"ts_ms"},{"type":"string","optional":true,"field":"db"},{"type":"string","optional":false,"field":"schema"},{"type":"string","optional":false,"field":"table"},{"type":"int64","optional":true,"field":"txId"},{"type":"int64","optional":true,"field":"lsn"}],"optional":false,"name":"io.debezium.connector.postgresql.Source","field":"source"}"#;
    let ts = 1_766_500_000_000u64 + i * 7;
    let amount = ["AYag", "Ao8q", "B9Fc", "AV8M"][(i % 4) as usize];
    let status = ["new", "paid", "shipped", "cancelled"][(i % 4) as usize];
    let uuid = format!(
        "{:08x}-{:04x}-4{:03x}-a{:03x}-{:012x}",
        i * 2654435761 % 0xffff_ffff,
        i % 0xffff,
        i % 0xfff,
        (i * 7) % 0xfff,
        i * 40503 + 1
    );
    format!(
        r#"{{"schema":{{"type":"struct","fields":[{before},{after},{source},{{"type":"string","optional":false,"field":"op"}},{{"type":"int64","optional":true,"field":"ts_ms"}}],"optional":false,"name":"shop.public.orders.Envelope"}},"payload":{{"before":null,"after":{{"id":{i},"customer_id":{cust},"status":"{status}","amount":"{amount}","currency":"EUR","quantity":{q},"note":"gift wrap, ring twice","created_at":{cts},"updated_at":null,"is_paid":{paid},"discount_ratio":0.{d},"external_id":"{uuid}"}},"source":{{"version":"3.8.0.Final","connector":"postgresql","name":"shop","ts_ms":{ts},"db":"shop","schema":"public","table":"orders","txId":{tx},"lsn":{lsn}}},"op":"c","ts_ms":{ts2}}}}}"#,
        before = value_schema("before"),
        after = value_schema("after"),
        source = source_schema,
        cust = 1000 + i % 337,
        q = 1 + i % 9,
        cts = (ts - 3000) * 1000,
        paid = i.is_multiple_of(2),
        d = 10 + i % 80,
        tx = 5000 + i / 3,
        lsn = 33_554_432 + i * 312,
        ts2 = ts + 11,
    )
}

/// A topic's partition 0 size in bytes on the broker, from the broker's own tooling in its
/// container (`rdkafka` 0.40 has no `describe_log_dirs`).
fn log_size(broker: &str, topic: &str) -> Result<u64> {
    let container = format!("stream-capability-{broker}-1");
    let out = if broker == "redpanda" {
        Command::new("docker")
            .args(["exec", &container, "rpk", "cluster", "logdirs", "describe"])
            .args(["--format", "json"])
            .output()?
    } else {
        Command::new("docker")
            .args(["exec", &container, "/opt/kafka/bin/kafka-log-dirs.sh"])
            .args([
                "--bootstrap-server",
                &format!("{broker}:19092"),
                "--describe",
            ])
            .output()?
    };
    let text = String::from_utf8_lossy(&out.stdout);
    let needle = if broker == "redpanda" {
        format!(r#""topic":"{topic}","partition":0,"size":"#)
    } else {
        format!(r#""partition":"{topic}-0","size":"#)
    };
    let at = text
        .find(&needle)
        .ok_or_else(|| anyhow!("no size for {topic} in the log dirs of {broker}"))?;
    let digits: String = text[at + needle.len()..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    Ok(digits.parse()?)
}

#[tokio::test(flavor = "multi_thread")]
async fn k5_compression_shrinks_debezium_json() -> Result<()> {
    let values: Vec<String> = (0..1000).map(debezium_value).collect();
    let raw: usize = values.iter().map(String::len).sum();
    println!(
        "K5 values: 1000 Debezium JSON events, {} bytes each on average, {raw} bytes in all",
        raw / 1000
    );
    for (name, brokers) in BROKERS {
        let run = uuid_like();
        let codecs = ["none", "zstd", "lz4", "gzip"];
        let topics: Vec<String> = codecs.iter().map(|c| format!("k5b-{c}-{run}")).collect();
        let spec: Vec<TopicSpec> = topics.iter().map(|t| (t.as_str(), 1, &[][..])).collect();
        let _topics = Topics::create_with(brokers, &spec).await?;
        let mut sizes = Vec::new();
        for (codec, topic) in codecs.iter().zip(&topics) {
            let p = k5_producer(
                brokers,
                &format!("k5-{run}"),
                &[
                    ("compression.type", codec),
                    ("linger.ms", "200"),
                    ("batch.num.messages", "10000"),
                ],
            )?;
            p.begin_transaction()?;
            let fs = values
                .iter()
                .enumerate()
                .map(|(i, v)| enqueue(&p, topic, &format!("{i}"), v))
                .collect::<Result<Vec<_>>>()?;
            delivered(fs).await?;
            p.commit_transaction(T)?;
            // The size is read from the broker's tooling; wait for it to report the data.
            let mut size = 0;
            for _ in 0..10 {
                size = log_size(name, topic).unwrap_or(0);
                if size > 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            let (got, _) = read_records(brokers, "read_committed", topic)?;
            assert_eq!(got.len(), 1000, "{name} {codec}");
            assert_eq!(got[999].1, values[999], "{name} {codec}: round trip");
            sizes.push((*codec, size));
        }
        println!(
            "K5 compression {name}: log bytes {}; as a share of none: {}",
            sizes
                .iter()
                .map(|(c, s)| format!("{c}={s}"))
                .collect::<Vec<_>>()
                .join(" "),
            sizes[1..]
                .iter()
                .map(|(c, s)| format!("{c} {:.1}%", *s as f64 * 100.0 / sizes[0].1 as f64))
                .collect::<Vec<_>>()
                .join(", ")
        );
        assert!(
            sizes[0].1 as usize >= raw,
            "{name}: none is smaller than the values"
        );
        for (c, s) in &sizes[1..] {
            assert!(
                *s < sizes[0].1 / 2,
                "{name}: {c} {s} vs none {}",
                sizes[0].1
            );
        }
    }
    Ok(())
}
