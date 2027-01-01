//! The metrics reference's source (`cargo xtask docs`): every family `/metrics` exports, read
//! from the text of a registry whose every series is set once, so the reference names what the
//! code registers.

use std::time::Duration;

use crate::{
    JobOutcome, LeaseState, Metrics, PipelineLabels, PipelineStatus, Reading, RenewFailure,
    RowsRead, SnapshotState, Suspicion, Totals, Written,
};

/// One metric family as `/metrics` exports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricFamily {
    /// The name a query uses: a counter's with `_total`; a histogram's without its
    /// `_bucket`, `_sum` and `_count`.
    pub name: String,
    /// `counter`, `gauge` or `histogram`.
    pub kind: String,
    pub help: String,
    /// The labels its series carry (a histogram's `le` left out), in the text's order.
    pub labels: Vec<String>,
    /// Whether `table` is among `labels` only with `sink.metrics.per_table`.
    pub per_table: bool,
}

/// A registry with every series set once.
fn sampled(per_table: bool) -> Metrics {
    let m = Metrics::new();
    let p = m.pipeline(
        PipelineLabels {
            pipeline: "p".into(),
            source_host: "h".into(),
            source_db: "d".into(),
            sink_type: "delta".into(),
        },
        per_table,
    );
    p.status(PipelineStatus::Running);
    p.lease(LeaseState::Held);
    p.renew_failed(RenewFailure::Transient);
    p.renewed(Duration::from_millis(1));
    p.wal_lag_bytes(Some(1));
    p.binlog_lag(Some(Duration::from_secs(1)));
    p.binlog_expire_seconds(Some(1));
    p.snapshot_job_ended(JobOutcome::Failed);
    p.snapshot_rows_done(&[("s.t".to_owned(), 1)]);
    p.snapshot_state(&[("s.t".to_owned(), SnapshotState::Running)]);
    p.halted_tables(0);
    p.reconcile_log(0, 0);
    p.replication_lag(Duration::ZERO);
    p.lag_target(Duration::from_secs(60));
    p.wal_lag_threshold_bytes(Some(1));
    p.transaction_buffer_bytes(0);
    p.soft_dropped_columns(0);
    p.flushed(1, Duration::from_millis(1));
    p.committed(
        "s.t",
        Written {
            rows: 1,
            files_rewritten: 1,
            rows_copied: 1,
            merge_wait: Duration::from_millis(1),
            rows_missing: 1,
        },
        Duration::from_millis(1),
    );
    p.commit_failed();
    p.chunk_read(Duration::from_millis(1));
    p.totals(Totals {
        source_reconnects: 1,
        rows_read: RowsRead {
            insert: 1,
            ..RowsRead::default()
        },
    });
    m.owned_by(1);
    m.set_cluster_members(1);
    m.set_config_generation(1);
    m.set_ring_generation(1);
    m.event_written();
    m.event_dropped();
    m.process(&Reading {
        memory_bytes: Some(1),
        memory_limit_bytes: Some(1),
        cpu_seconds: Some(1.0),
        cpu_limit_cores: Some(1.0),
    });
    m.gossip_probe_rtt(Duration::from_millis(1));
    m.gossip_suspicion(Suspicion::Raised);
    m
}

/// The families in `text`, in its order, `per_table` unset.
fn parse(text: &str) -> Vec<MetricFamily> {
    let mut out: Vec<MetricFamily> = Vec::new();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let (name, help) = rest.split_once(' ').unwrap_or((rest, ""));
            out.push(MetricFamily {
                name: name.to_owned(),
                kind: String::new(),
                help: help.trim_end_matches('.').to_owned(),
                labels: Vec::new(),
                per_table: false,
            });
        } else if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (_, kind) = rest.split_once(' ').unwrap_or((rest, ""));
            if let Some(f) = out.last_mut() {
                f.kind = kind.to_owned();
            }
        } else if !line.starts_with('#') && !line.is_empty() {
            let Some(f) = out.last_mut() else { continue };
            let end = line.find(['{', ' ']).unwrap_or(line.len());
            if let Some(rest) = line[end..].strip_prefix('{') {
                for kv in rest[..rest.find('}').unwrap_or(rest.len())].split(',') {
                    let k = kv.split('=').next().unwrap_or_default();
                    if k != "le" && !f.labels.iter().any(|l| l == k) {
                        f.labels.push(k.to_owned());
                    }
                }
            }
        }
    }
    for f in &mut out {
        if f.kind == "counter" {
            f.name.push_str("_total");
        }
    }
    out
}

/// Every family [`Metrics`] registers, in the order `/metrics` lists them. `labels` are those
/// with `sink.metrics.per_table` on; `per_table` marks a family that has `table` only then.
pub fn catalogue() -> Vec<MetricFamily> {
    let without = parse(&sampled(false).encode());
    let mut with = parse(&sampled(true).encode());
    for f in &mut with {
        f.per_table = without.iter().find(|w| w.name == f.name).is_some_and(|w| {
            !w.labels.iter().any(|l| l == "table") && f.labels.iter().any(|l| l == "table")
        });
    }
    with
}
