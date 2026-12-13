//! M10's exit (roadmap M10): a running pipeline exports the mandatory catalogue with its labels
//! (System-Overview §Observability catalogue), and its flushes, commits and snapshot chunks
//! reach an OTLP/HTTP collector as traces (config §6.6): Jaeger, from `test-infra/compose.yaml`.

use std::collections::BTreeMap;
use std::time::Duration;

use data_avalanche_testkit::require_it;
use jiff::{SignedDuration, Timestamp};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::harness::{E2e, Options, eventually};

const ITEMS: &str = "CREATE TABLE items (id bigint PRIMARY KEY, doc text);
                     INSERT INTO items VALUES (1, 'a'), (2, 'b');";

const CHANGES: &str = "INSERT INTO items VALUES (3, 'c'); UPDATE items SET doc = 'A' WHERE id = 1; DELETE FROM items WHERE id = 2";

/// A heartbeat every 2 s: the retained log, and with it the source's lag series, is read at
/// each.
fn options() -> Options<'static> {
    Options {
        tables: ", snapshots: { mode: initial }",
        postgres: ", heartbeat: 2s",
        mysql: ", heartbeat: 2s",
        ..Options::default()
    }
}

/// The series of the catalogue a pipeline shows once its snapshot is done and a change of each
/// kind went through, with the labels beyond the pipeline's three; a histogram by its `_count`.
/// Not here: the commit and renewal failures, which only a failure makes, and the source's lag,
/// which depends on the source.
const LIVE: &[(&str, &str)] = &[
    ("data_avalanche_replication_lag_seconds", ""),
    ("data_avalanche_rows_written_total", ""),
    ("data_avalanche_flush_duration_seconds_count", ""),
    ("data_avalanche_flush_rows_count", ""),
    ("data_avalanche_transaction_buffer_bytes", ""),
    ("data_avalanche_source_reconnects_total", ""),
    ("data_avalanche_snapshot_rows_done", ""),
    ("data_avalanche_snapshot_state", r#",state="running""#),
    ("data_avalanche_snapshot_state", r#",state="waiting""#),
    ("data_avalanche_snapshot_chunk_duration_seconds_count", ""),
    (
        "data_avalanche_snapshot_jobs_total",
        r#",outcome="completed""#,
    ),
    ("data_avalanche_snapshot_jobs_total", r#",outcome="failed""#),
    (
        "data_avalanche_snapshot_jobs_total",
        r#",outcome="cancelled""#,
    ),
    ("data_avalanche_reconcile_log_entries", ""),
    ("data_avalanche_reconcile_log_keys", ""),
    (
        "data_avalanche_sink_commit_duration_seconds_count",
        r#",sink_type="delta""#,
    ),
    ("data_avalanche_sink_merge_files_rewritten_total", ""),
    ("data_avalanche_sink_merge_rows_copied_total", ""),
    ("data_avalanche_sink_merge_wait_seconds_total", ""),
    ("data_avalanche_sink_soft_dropped_columns", ""),
    ("data_avalanche_lease_state", r#",state="held""#),
    ("data_avalanche_lease_renew_latency_seconds_count", ""),
    ("data_avalanche_pipeline_status", r#",status="running""#),
    ("data_avalanche_halted_tables", ""),
];

/// The value of the sample `name{<labels><extra>}`, or of the node's `name` when `labels` is
/// empty.
fn sample(text: &str, name: &str, labels: &str, extra: &str) -> Option<f64> {
    let head = if labels.is_empty() {
        format!("{name} ")
    } else {
        format!("{name}{{{labels}{extra}}} ")
    };
    text.lines()
        .find_map(|l| l.strip_prefix(&head))
        .map(|v| v.parse().expect("a sample's value"))
}

/// The rows read per `op` (snapshot, insert, update, delete), in that order.
fn rows_read(text: &str, labels: &str) -> [Option<f64>; 4] {
    ["snapshot", "insert", "update", "delete"].map(|op| {
        sample(
            text,
            "data_avalanche_rows_read_total",
            labels,
            &format!(r#",op="{op}""#),
        )
    })
}

/// Whether the scrape has the source's lag, every series of `LIVE` and the counts of the two
/// rows of the snapshot and the three changed: the table can show them before the metrics do.
fn complete(text: &str, labels: &str, lag: &str) -> bool {
    sample(text, lag, labels, "").is_some()
        && LIVE
            .iter()
            .all(|(name, extra)| sample(text, name, labels, extra).is_some())
        && rows_read(text, labels) == [Some(2.0), Some(1.0), Some(1.0), Some(1.0)]
        && sample(text, "data_avalanche_rows_written_total", labels, "") == Some(5.0)
}

/// The source's lag: the WAL a PostgreSQL slot retains, the age of the last transaction a MySQL
/// stream read (D-M10.4); and the other one, which the pipeline doesn't have.
fn lags(e: &E2e) -> (&'static str, &'static str) {
    if e.source.is_postgres() {
        (
            "data_avalanche_wal_lag_bytes",
            "data_avalanche_binlog_lag_seconds",
        )
    } else {
        (
            "data_avalanche_binlog_lag_seconds",
            "data_avalanche_wal_lag_bytes",
        )
    }
}

#[tokio::test]
async fn a_running_pipeline_exports_the_catalogue() {
    require_it!();
    let e = E2e::new("observed", ITEMS, options()).await;
    let mut p = e.start(&[]);
    p.ready().await;
    e.converged("items").await;
    e.exec(CHANGES).await;
    e.converged("items").await;
    let labels = e.labels();
    let (lag, other) = lags(&e);
    eventually(
        "the scrape has every series and the counts",
        Duration::from_secs(60),
        async || complete(&p.metrics().await, &labels, lag),
    )
    .await;
    let text = p.metrics().await;
    for (name, extra) in LIVE {
        assert!(
            sample(&text, name, &labels, extra).is_some(),
            "{name}{{{labels}{extra}}} isn't scraped:\n{text}"
        );
    }
    for node in [
        "data_avalanche_cluster_members",
        "data_avalanche_owned_pipelines",
        "data_avalanche_config_generation",
        "data_avalanche_ring_generation",
    ] {
        assert!(sample(&text, node, "", "").is_some(), "{node}:\n{text}");
    }
    // The server's binlog expiry, as the pipeline's live figures read it; PostgreSQL has none.
    let expire = sample(&text, "data_avalanche_binlog_expire_seconds", &labels, "");
    if e.source.is_postgres() {
        assert_eq!(expire, None, "{text}");
    } else {
        let live = format!("/v1/pipelines/{}/live", e.test);
        let (code, v) = p.call("GET", &live).await;
        assert_eq!(code, 200, "{v}");
        let read = v["source"]["detail"]["binlog_expire_seconds"].as_f64();
        assert_eq!(expire, read, "{v}\n{text}");
    }

    assert!(
        !text
            .lines()
            .any(|l| l.starts_with(&format!("{other}{{")) || l.starts_with(&format!("{other} "))),
        "{text}"
    );
    assert_eq!(
        rows_read(&text, &labels),
        [Some(2.0), Some(1.0), Some(1.0), Some(1.0)],
        "{text}"
    );
    assert_eq!(
        sample(&text, "data_avalanche_rows_written_total", &labels, ""),
        Some(5.0),
        "the two rows of the snapshot and the three changed"
    );
    let lagged = sample(&text, "data_avalanche_replication_lag_seconds", &labels, "");
    assert!(lagged.is_some_and(|s| s < 60.0), "{text}");
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

const JAEGER_OTLP: &str = "http://127.0.0.1:54318";
const JAEGER_QUERY: u16 = 56686;

/// A span as Jaeger's query API returns it (OTLP JSON), its attributes and its resource's as
/// text.
#[derive(Debug)]
struct Span {
    trace: String,
    id: String,
    parent: String,
    name: String,
    attributes: BTreeMap<String, String>,
    resource: BTreeMap<String, String>,
}

fn attributes(v: &Value) -> BTreeMap<String, String> {
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(|kv| {
            let value = kv["value"].as_object()?.values().next()?;
            let text = value
                .as_str()
                .map_or_else(|| value.to_string(), str::to_owned);
            Some((kv["key"].as_str()?.to_owned(), text))
        })
        .collect()
}

/// `GET path` of Jaeger's query API: the whole answer. HTTP/1.0, so the body runs to the close,
/// never chunked.
async fn get(path: &str) -> Option<String> {
    let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", JAEGER_QUERY))
        .await
        .ok()?;
    let request = format!("GET {path} HTTP/1.0\r\nHost: jaeger\r\n\r\n");
    tcp.write_all(request.as_bytes()).await.ok()?;
    let mut answer = String::new();
    tcp.read_to_string(&mut answer).await.ok()?;
    Some(answer)
}

/// The spans of the traces of `operation` that started since `since` (`GET /api/v3/traces`);
/// none when Jaeger has none, or doesn't answer within 5 s. Jaeger outlives a run, and its query
/// counts whole seconds (so it's asked from 5 s before): a span that started before `since`, an
/// earlier run's of the same pipeline, is left out.
async fn traced(operation: &str, since: Timestamp) -> Vec<Span> {
    let at = |t: Timestamp| t.strftime("%Y-%m-%dT%H:%M:%SZ").to_string();
    let path = format!(
        "/api/v3/traces?query.service_name=data-avalanche&query.operation_name={operation}&query.start_time_min={}&query.start_time_max={}&query.num_traces=100",
        at(since - SignedDuration::from_secs(5)),
        at(Timestamp::now() + SignedDuration::from_secs(5)),
    );
    let Ok(Some(answer)) = tokio::time::timeout(Duration::from_secs(5), get(&path)).await else {
        return Vec::new();
    };
    let Some((_, body)) = answer.split_once("\r\n\r\n") else {
        return Vec::new();
    };
    let Ok(v) = serde_json::from_str::<Value>(body) else {
        return Vec::new();
    };
    let mut spans = Vec::new();
    for rs in v["result"]["resourceSpans"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let resource = attributes(&rs["resource"]["attributes"]);
        for ss in rs["scopeSpans"].as_array().into_iter().flatten() {
            for s in ss["spans"].as_array().into_iter().flatten() {
                let started = s["startTimeUnixNano"]
                    .as_str()
                    .and_then(|n| n.parse::<i128>().ok());
                if started.is_none_or(|n| n < since.as_nanosecond()) {
                    continue;
                }
                spans.push(Span {
                    trace: s["traceId"].as_str().unwrap_or_default().to_owned(),
                    id: s["spanId"].as_str().unwrap_or_default().to_owned(),
                    parent: s["parentSpanId"].as_str().unwrap_or_default().to_owned(),
                    name: s["name"].as_str().unwrap_or_default().to_owned(),
                    attributes: attributes(&s["attributes"]),
                    resource: resource.clone(),
                });
            }
        }
    }
    spans
}

/// The pipeline's root spans named `name`, each with its children.
fn roots<'a>(spans: &'a [Span], name: &str, pipeline: &str) -> Vec<(&'a Span, Vec<&'a Span>)> {
    spans
        .iter()
        .filter(|s| {
            s.name == name
                && s.parent.is_empty()
                && s.attributes.get("pipeline").map(String::as_str) == Some(pipeline)
        })
        .map(|root| {
            let children = spans
                .iter()
                .filter(|s| s.trace == root.trace && s.parent == root.id)
                .collect();
            (root, children)
        })
        .collect()
}

/// Config §6.6: with an endpoint and every trace sampled, a flush is a trace whose root carries
/// the pipeline and whose children are its tables' commits; a snapshot chunk is a trace of its
/// own; the node is the resource's `service.instance.id`. The binary logs in JSON, and a line
/// logged in a flush carries that flush's trace and span ids (DA-OBS-9: the process's global
/// dispatch, end to end).
#[tokio::test]
async fn the_flushes_commits_and_chunks_are_traced_to_the_collector() {
    require_it!();
    let tracing = format!("tracing: {{ otlp_endpoint: \"{JAEGER_OTLP}\", sample_ratio: 1.0 }}");
    let e = E2e::new(
        "traced",
        ITEMS,
        Options {
            globals: &tracing,
            log: r#"{ level: "info,data_avalanche_pipeline::writer=debug", format: json }"#,
            ..options()
        },
    )
    .await;
    let since = Timestamp::now();
    let mut p = e.start(&[]);
    p.ready().await;
    e.converged("items").await;
    e.exec(CHANGES).await;
    e.converged("items").await;
    let committed = |spans: &[Span]| {
        roots(spans, "pipeline.flush", &e.test)
            .iter()
            .any(|(_, commits)| {
                commits.iter().any(|c| {
                    c.name == "sink.commit"
                        && c.attributes.get("outcome").map(String::as_str) == Some("committed")
                        && c.attributes
                            .get("table")
                            .is_some_and(|t| t.ends_with("items"))
                })
            })
    };
    // The spans the wait saw: a second query could time out, or come back without the root.
    let seen = std::cell::RefCell::new(Vec::new());
    eventually(
        "a traced flush and its commit",
        Duration::from_secs(60),
        async || {
            let spans = traced("pipeline.flush", since).await;
            let found = committed(&spans);
            *seen.borrow_mut() = spans;
            found
        },
    )
    .await;
    let flushes = seen.into_inner();
    let (flush, _) = roots(&flushes, "pipeline.flush", &e.test)
        .into_iter()
        .next()
        .expect("a flush root, as the wait saw");
    // DA-OBS-9: the flushes' JSON lines name their traces, and one of them is a trace Jaeger has.
    let traced_flushes: Vec<(String, String)> = roots(&flushes, "pipeline.flush", &e.test)
        .iter()
        .map(|(f, _)| (f.trace.to_ascii_lowercase(), f.id.to_ascii_lowercase()))
        .collect();
    let logged: Vec<(String, String)> = p
        .log()
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| v["message"] == "flush durable" && v["pipeline"] == e.test)
        .filter_map(|v| {
            Some((
                v["trace_id"].as_str()?.to_ascii_lowercase(),
                v["span_id"].as_str()?.to_ascii_lowercase(),
            ))
        })
        .collect();
    assert!(
        logged.iter().any(|ids| traced_flushes.contains(ids)),
        "a logged flush's ids are a traced flush's: logged {logged:?}, traced {traced_flushes:?}"
    );
    assert_eq!(
        flush.resource.get("service.name").map(String::as_str),
        Some("data-avalanche")
    );
    assert_eq!(
        flush
            .resource
            .get("service.instance.id")
            .map(String::as_str),
        Some("n1")
    );
    eventually(
        "a traced snapshot chunk",
        Duration::from_secs(60),
        async || {
            let chunks = traced("snapshot.chunk", since).await;
            roots(&chunks, "snapshot.chunk", &e.test)
                .iter()
                .any(|(c, _)| {
                    c.attributes
                        .get("table")
                        .is_some_and(|t| t.ends_with("items"))
                })
        },
    )
    .await;
    assert!(p.terminate().await.success());
    e.cleanup().await;
}

/// DA-OPS-15: the node that runs a pipeline exports its `lag_target` and, on PostgreSQL, its
/// slot's WAL threshold (`globals.console.attention`) beside the lag and the WAL they bound; a
/// reload of either (class R) reaches the scrape without restarting the pipeline.
#[tokio::test]
async fn the_thresholds_are_exported_and_a_reload_moves_them() {
    require_it!();
    let e = E2e::new(
        "thresholds",
        ITEMS,
        Options {
            tables: ", snapshots: { mode: never }",
            postgres: ", heartbeat: 2s",
            mysql: ", heartbeat: 2s",
            pipeline: "lag_target: 30s",
            globals: "console: { attention: { wal_share: 0.5 } }",
            ..Options::default()
        },
    )
    .await;
    let mut p = e.start(&[]);
    p.ready().await;
    e.streaming().await;
    let labels = e.labels();
    let wal = "data_avalanche_wal_lag_threshold_bytes";
    p.metric(&format!(
        "data_avalanche_lag_target_seconds{{{labels}}} 30.0"
    ))
    .await;
    let before = if e.source.is_postgres() {
        eventually(
            "the slot's threshold, once the slot is read",
            Duration::from_secs(60),
            async || sample(&p.metrics().await, wal, &labels, "").is_some(),
        )
        .await;
        sample(&p.metrics().await, wal, &labels, "")
    } else {
        None
    };
    assert_eq!(
        before.is_some(),
        e.source.is_postgres(),
        "a binlog has no slot to bound"
    );

    let first = e.config();
    let reloaded = first
        .replace("lag_target: 30s", "lag_target: 45s")
        .replace("wal_share: 0.5", "wal_share: 0.25, wal_without_limit: 1GiB");
    assert_ne!(reloaded, first);
    e.write_config(&reloaded);
    let (code, v) = p.reload().await;
    assert_eq!(code, 202, "{v}");
    p.metric(&format!(
        "data_avalanche_lag_target_seconds{{{labels}}} 45.0"
    ))
    .await;
    if before.is_some() {
        // What the server sets, as the pipeline's live figures read it: none ⇒ `wal_without_limit`
        // (1 GiB now), some ⇒ its `wal_share` (a quarter now), as `Attention::wal_threshold`.
        let live = format!("/v1/pipelines/{}/live", e.test);
        let (code, v) = p.call("GET", &live).await;
        assert_eq!(code, 200, "{v}");
        let after = match v["source"]["detail"]["max_slot_wal_keep_size"].as_u64() {
            None => 1u64 << 30,
            Some(limit) => (limit as f64 * 0.25) as u64,
        };
        p.metric(&format!("{wal}{{{labels}}} {after}")).await;
    }
    assert!(
        !p.log().contains("restarted for a reload"),
        "a threshold restarts nothing"
    );
    assert!(p.terminate().await.success());
    e.cleanup().await;
}
