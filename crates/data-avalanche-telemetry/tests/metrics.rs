use std::time::Duration;

use data_avalanche_telemetry::{
    JobOutcome, LeaseState, Metrics, PipelineLabels, PipelineStatus, Reading, RenewFailure,
    RowsRead, SnapshotState, Suspicion, Totals, Written,
};

const L: &str = r#"pipeline="orders",source_host="db1",source_db="shop""#;

fn labels() -> PipelineLabels {
    PipelineLabels {
        pipeline: "orders".into(),
        source_host: "db1".into(),
        source_db: "shop".into(),
        sink_type: "delta".into(),
    }
}

/// The text's sample lines that start with `name`, sorted.
fn samples(text: &str, name: &str) -> Vec<String> {
    let mut lines: Vec<String> = text
        .lines()
        .filter(|l| !l.starts_with('#') && l.starts_with(name))
        .map(str::to_owned)
        .collect();
    lines.sort();
    lines
}

#[test]
fn the_status_and_the_lease_are_one_hot() {
    let m = Metrics::new();
    let p = m.pipeline(labels(), false);
    p.status(PipelineStatus::Running);
    p.status(PipelineStatus::Paused);
    p.lease(LeaseState::Degraded);
    let text = m.encode();
    assert_eq!(
        samples(&text, "data_avalanche_pipeline_status"),
        [
            format!(r#"data_avalanche_pipeline_status{{{L},status="error"}} 0"#),
            format!(r#"data_avalanche_pipeline_status{{{L},status="paused"}} 1"#),
            format!(r#"data_avalanche_pipeline_status{{{L},status="running"}} 0"#),
            format!(r#"data_avalanche_pipeline_status{{{L},status="stopped"}} 0"#),
        ]
    );
    assert_eq!(
        samples(&text, "data_avalanche_lease_state"),
        [
            format!(r#"data_avalanche_lease_state{{{L},state="degraded"}} 1"#),
            format!(r#"data_avalanche_lease_state{{{L},state="held"}} 0"#),
            format!(r#"data_avalanche_lease_state{{{L},state="lost"}} 0"#),
        ]
    );
    assert!(text.ends_with("# EOF\n"), "{text}");
}

#[test]
fn renewals_count_their_failures_and_time_their_successes() {
    let m = Metrics::new();
    let p = m.pipeline(labels(), false);
    p.renew_failed(RenewFailure::Transient);
    p.renew_failed(RenewFailure::Transient);
    p.renewed(Duration::from_millis(20));
    let text = m.encode();
    assert_eq!(
        samples(&text, "data_avalanche_lease_renew_failures_total"),
        [format!(
            r#"data_avalanche_lease_renew_failures_total{{{L},class="transient"}} 2"#
        )]
    );
    assert!(
        text.contains(&format!(
            "data_avalanche_lease_renew_latency_seconds_count{{{L}}} 1"
        )),
        "{text}"
    );
}

/// The node's chart of lease renewals samples the slowest of any pipeline since its last sample
/// (D-M13e.2).
#[test]
fn the_slowest_renewal_since_the_last_sample_is_taken_once() {
    let m = Metrics::new();
    assert_eq!(m.take_slowest_renewal(), None);
    let p = m.pipeline(labels(), false);
    let q = m.pipeline(
        PipelineLabels {
            pipeline: "billing".into(),
            ..labels()
        },
        false,
    );
    p.renewed(Duration::from_millis(20));
    q.renewed(Duration::from_millis(610));
    p.renewed(Duration::from_millis(41));
    assert_eq!(m.take_slowest_renewal(), Some(Duration::from_millis(610)));
    assert_eq!(m.take_slowest_renewal(), None);
    q.renewed(Duration::from_millis(9));
    assert_eq!(m.take_slowest_renewal(), Some(Duration::from_millis(9)));
}

#[test]
fn counters_keep_counting_across_workers() {
    let m = Metrics::new();
    let p = m.pipeline(labels(), false);
    let totals = |n| Totals {
        source_reconnects: n,
        rows_read: RowsRead {
            insert: n,
            update: 2 * n,
            delete: 3 * n,
            snapshot: 5 * n,
        },
    };
    p.totals(totals(2));
    p.totals(totals(3));
    p.worker_ended();
    p.totals(totals(1));
    let text = m.encode();
    assert_eq!(
        samples(&text, "data_avalanche_source_reconnects_total"),
        [format!("data_avalanche_source_reconnects_total{{{L}}} 4")]
    );
    assert_eq!(
        samples(&text, "data_avalanche_rows_read_total"),
        [
            format!(r#"data_avalanche_rows_read_total{{{L},op="delete"}} 12"#),
            format!(r#"data_avalanche_rows_read_total{{{L},op="insert"}} 4"#),
            format!(r#"data_avalanche_rows_read_total{{{L},op="snapshot"}} 20"#),
            format!(r#"data_avalanche_rows_read_total{{{L},op="update"}} 8"#),
        ]
    );
}

#[test]
fn snapshot_rows_are_summed_unless_per_table() {
    let m = Metrics::new();
    let rows = [("public.a".to_owned(), 5), ("public.b".to_owned(), 7)];
    m.pipeline(labels(), false).snapshot_rows_done(&rows);
    assert_eq!(
        samples(&m.encode(), "data_avalanche_snapshot_rows_done"),
        [format!("data_avalanche_snapshot_rows_done{{{L}}} 12")]
    );

    let m = Metrics::new();
    let p = m.pipeline(labels(), true);
    p.snapshot_rows_done(&rows);
    p.snapshot_rows_done(&rows[1..]);
    assert_eq!(
        samples(&m.encode(), "data_avalanche_snapshot_rows_done"),
        [format!(
            r#"data_avalanche_snapshot_rows_done{{{L},table="public.b"}} 7"#
        )],
        "a finished snapshot loses its series"
    );
}

#[test]
fn a_pipeline_the_node_no_longer_owns_loses_its_series_but_its_renew_failures() {
    let m = Metrics::new();
    let p = m.pipeline(labels(), true);
    p.status(PipelineStatus::Running);
    p.lease(LeaseState::Held);
    p.renew_failed(RenewFailure::Conflict);
    p.renew_failed(RenewFailure::Lost);
    p.renewed(Duration::from_millis(5));
    p.wal_lag_bytes(Some(4096));
    p.snapshot_rows_done(&[("public.a".to_owned(), 5)]);
    p.halted_tables(1);
    p.reconcile_log(3, 9);
    p.totals(Totals {
        source_reconnects: 1,
        rows_read: RowsRead {
            insert: 1,
            ..RowsRead::default()
        },
    });
    p.replication_lag(Duration::from_secs(1));
    p.binlog_lag(Some(Duration::from_secs(1)));
    p.binlog_expire_seconds(Some(86_400));
    p.snapshot_job_ended(JobOutcome::Failed);
    p.transaction_buffer_bytes(1);
    p.soft_dropped_columns(1);
    p.snapshot_state(&[("public.a".to_owned(), SnapshotState::Running)]);
    p.flushed(1, Duration::from_millis(1));
    p.committed("public.a", written(1, 1, 1, 1), Duration::from_millis(1));
    p.commit_failed();
    p.chunk_read(Duration::from_millis(1));
    m.owned_by(1);
    m.set_configured_pipelines(2);
    m.controller_restarted();
    m.set_cluster_members(1);
    m.set_ring_generation(3);
    p.remove();
    m.owned_by(-1);
    let text = m.encode();
    // A counter stays: the loss that sent the node to standby is still scraped after it.
    let failures = "data_avalanche_lease_renew_failures_total";
    assert_eq!(
        samples(&text, failures),
        [
            format!(r#"{failures}{{{L},class="conflict"}} 1"#),
            format!(r#"{failures}{{{L},class="lost"}} 1"#),
            format!(r#"{failures}{{{L},class="transient"}} 0"#),
        ]
    );
    assert!(
        !text
            .lines()
            .any(|l| l.contains("orders") && !l.starts_with(failures)),
        "{text}"
    );
    assert!(text.contains("data_avalanche_owned_pipelines 0"), "{text}");
    assert!(
        text.contains("data_avalanche_configured_pipelines 2"),
        "{text}"
    );
    assert!(
        text.contains("data_avalanche_controller_restarts_total 1"),
        "{text}"
    );
    assert!(text.contains("data_avalanche_cluster_members 1"), "{text}");
    assert!(text.contains("data_avalanche_ring_generation 3"), "{text}");
    // Owned again: the count goes on from where it was.
    p.renew_failed(RenewFailure::Lost);
    assert_eq!(
        samples(&m.encode(), &format!("{failures}{{{L},class=\"lost\"")),
        [format!(r#"{failures}{{{L},class="lost"}} 2"#)]
    );
}

#[test]
fn the_gauges_read_what_was_set_last() {
    let m = Metrics::new();
    let p = m.pipeline(labels(), false);
    p.wal_lag_bytes(Some(4096));
    p.halted_tables(2);
    p.reconcile_log(3, 9);
    let text = m.encode();
    for line in [
        format!("data_avalanche_wal_lag_bytes{{{L}}} 4096"),
        format!("data_avalanche_halted_tables{{{L}}} 2"),
        format!("data_avalanche_reconcile_log_entries{{{L}}} 3"),
        format!("data_avalanche_reconcile_log_keys{{{L}}} 9"),
    ] {
        assert!(text.lines().any(|l| l == line), "{line}\n{text}");
    }
    p.wal_lag_bytes(None);
    assert!(!m.encode().contains("data_avalanche_wal_lag_bytes{"));
}

#[test]
fn the_lag_gauges_are_seconds_and_a_binlog_lag_unknown_has_no_series() {
    let m = Metrics::new();
    let p = m.pipeline(labels(), false);
    p.replication_lag(Duration::from_millis(1500));
    p.binlog_lag(Some(Duration::from_secs(7)));
    p.transaction_buffer_bytes(2048);
    p.soft_dropped_columns(2);
    let text = m.encode();
    for line in [
        format!("data_avalanche_replication_lag_seconds{{{L}}} 1.5"),
        format!("data_avalanche_binlog_lag_seconds{{{L}}} 7.0"),
        format!("data_avalanche_transaction_buffer_bytes{{{L}}} 2048"),
        format!("data_avalanche_sink_soft_dropped_columns{{{L}}} 2"),
    ] {
        assert!(text.lines().any(|l| l == line), "{line}\n{text}");
    }
    p.binlog_lag(None);
    assert!(!m.encode().contains("data_avalanche_binlog_lag_seconds{"));
}

/// The thresholds an alert compares the lag and the WAL with (DA-OPS-15): the lag target in
/// seconds; the WAL threshold in bytes, gone while the slot's limit is unknown; both gone with the
/// pipeline.
#[test]
fn the_thresholds_sit_beside_what_they_bound() {
    let m = Metrics::new();
    let p = m.pipeline(labels(), false);
    p.lag_target(Duration::from_secs(90));
    p.wal_lag_threshold_bytes(Some(8 << 30));
    let text = m.encode();
    for line in [
        format!("data_avalanche_lag_target_seconds{{{L}}} 90.0"),
        format!("data_avalanche_wal_lag_threshold_bytes{{{L}}} 8589934592"),
    ] {
        assert!(text.lines().any(|l| l == line), "{line}\n{text}");
    }
    p.wal_lag_threshold_bytes(None);
    assert!(
        !m.encode()
            .contains("data_avalanche_wal_lag_threshold_bytes{")
    );
    p.forget();
    assert!(!m.encode().contains("data_avalanche_lag_target_seconds{"));
}

fn written(rows: u64, files_rewritten: u64, rows_copied: u64, wait_ms: u64) -> Written {
    Written {
        rows,
        files_rewritten,
        rows_copied,
        merge_wait: Duration::from_millis(wait_ms),
        rows_missing: files_rewritten,
    }
}

/// A flush and a commit are observed when they happen: the histograms count each one, the
/// commit's series carry the sink type, a commit's rows and cost add up over the pipeline's
/// tables, and a failed attempt counts once.
#[test]
fn flushes_and_commits_are_timed_and_counted() {
    let m = Metrics::new();
    let p = m.pipeline(labels(), false);
    p.flushed(40, Duration::from_millis(30));
    p.flushed(2, Duration::from_millis(10));
    p.committed(
        "public.a",
        written(25, 3, 100, 1500),
        Duration::from_millis(20),
    );
    p.committed(
        "public.b",
        written(15, 1, 7, 500),
        Duration::from_millis(20),
    );
    p.commit_failed();
    p.chunk_read(Duration::from_millis(8));
    let text = m.encode();
    let s = r#"sink_type="delta""#;
    for line in [
        format!("data_avalanche_flush_duration_seconds_count{{{L}}} 2"),
        format!("data_avalanche_flush_rows_count{{{L}}} 2"),
        format!("data_avalanche_flush_rows_sum{{{L}}} 42.0"),
        format!("data_avalanche_rows_written_total{{{L}}} 40"),
        format!("data_avalanche_sink_merge_files_rewritten_total{{{L}}} 4"),
        format!("data_avalanche_sink_merge_rows_copied_total{{{L}}} 107"),
        format!("data_avalanche_sink_rows_missing_values_total{{{L}}} 4"),
        format!("data_avalanche_sink_merge_wait_seconds_total{{{L}}} 2.0"),
        format!("data_avalanche_sink_commit_duration_seconds_count{{{L},{s}}} 2"),
        format!("data_avalanche_sink_commit_failures_total{{{L},{s}}} 1"),
        format!("data_avalanche_snapshot_chunk_duration_seconds_count{{{L}}} 1"),
    ] {
        assert!(text.lines().any(|l| l == line), "{line}\n{text}");
    }
}

#[test]
fn snapshot_states_are_counted_unless_per_table() {
    let m = Metrics::new();
    let tables = [
        ("public.a".to_owned(), SnapshotState::Running),
        ("public.b".to_owned(), SnapshotState::Waiting),
        ("public.c".to_owned(), SnapshotState::Running),
    ];
    m.pipeline(labels(), false).snapshot_state(&tables);
    assert_eq!(
        samples(&m.encode(), "data_avalanche_snapshot_state"),
        [
            format!(r#"data_avalanche_snapshot_state{{{L},state="running"}} 2"#),
            format!(r#"data_avalanche_snapshot_state{{{L},state="waiting"}} 1"#),
        ]
    );

    let m = Metrics::new();
    let p = m.pipeline(labels(), true);
    p.snapshot_state(&tables);
    p.snapshot_state(&tables[1..2]);
    assert_eq!(
        samples(&m.encode(), "data_avalanche_snapshot_state"),
        [
            format!(r#"data_avalanche_snapshot_state{{{L},table="public.b",state="running"}} 0"#),
            format!(r#"data_avalanche_snapshot_state{{{L},table="public.b",state="waiting"}} 1"#),
        ],
        "a finished snapshot loses its series"
    );
}

/// A renamed pipeline (config §12.3) loses every series under its old name, the renew failures
/// too; what is set next carries the new name. The same labels again change nothing.
#[test]
fn a_relabelled_pipeline_drops_its_old_series() {
    let m = Metrics::new();
    let p = m.pipeline(labels(), false);
    p.status(PipelineStatus::Running);
    p.renew_failed(RenewFailure::Lost);
    p.relabel(labels(), false);
    assert_eq!(
        samples(&m.encode(), "data_avalanche_lease_renew_failures_total"),
        [
            format!(r#"data_avalanche_lease_renew_failures_total{{{L},class="conflict"}} 0"#),
            format!(r#"data_avalanche_lease_renew_failures_total{{{L},class="lost"}} 1"#),
            format!(r#"data_avalanche_lease_renew_failures_total{{{L},class="transient"}} 0"#),
        ],
        "the same labels: nothing changed"
    );
    let renamed = PipelineLabels {
        pipeline: "renamed".into(),
        ..labels()
    };
    p.relabel(renamed, true);
    p.status(PipelineStatus::Running);
    p.snapshot_rows_done(&[("public.a".to_owned(), 5)]);
    let text = m.encode();
    assert!(!text.contains(r#"pipeline="orders""#), "{text}");
    let new = r#"pipeline="renamed",source_host="db1",source_db="shop""#;
    assert!(
        text.lines()
            .any(|l| l == format!(r#"data_avalanche_pipeline_status{{{new},status="running"}} 1"#)),
        "{text}"
    );
    assert!(
        text.lines()
            .any(|l| l
                == format!(r#"data_avalanche_snapshot_rows_done{{{new},table="public.a"}} 5"#)),
        "per_table follows: {text}"
    );
}

/// A pipeline removed from the config loses every series, the renew failures too.
#[test]
fn a_forgotten_pipeline_keeps_no_series() {
    let m = Metrics::new();
    let p = m.pipeline(labels(), false);
    p.status(PipelineStatus::Running);
    p.renew_failed(RenewFailure::Lost);
    p.forget();
    let text = m.encode();
    assert!(!text.contains("orders"), "{text}");
}

/// The config generation this node applies (Clustering §9): a node behind the cluster shows it.
#[test]
fn the_node_reports_its_config_generation() {
    let m = Metrics::new();
    m.set_config_generation(3);
    let text = m.encode();
    assert!(
        text.lines()
            .any(|l| l == "data_avalanche_config_generation 3"),
        "{text}"
    );
}

/// M13b: the process figures under their usual names; a limit only when there is one.
#[test]
fn the_process_series_follow_the_readings() {
    let m = Metrics::new();
    m.process(&Reading {
        memory_bytes: Some(1 << 30),
        memory_limit_bytes: Some(2 << 30),
        cpu_seconds: Some(12.5),
        cpu_limit_cores: Some(2.0),
    });
    m.process(&Reading {
        cpu_seconds: Some(14.0),
        memory_limit_bytes: Some(2 << 30),
        ..Reading::default()
    });
    let text = m.encode();
    assert_eq!(
        samples(&text, "process_resident_memory_bytes"),
        ["process_resident_memory_bytes 1073741824"]
    );
    assert_eq!(
        samples(&text, "process_cpu_seconds_total"),
        ["process_cpu_seconds_total 14.0"]
    );
    assert_eq!(
        samples(&text, "data_avalanche_process_memory_limit_bytes"),
        ["data_avalanche_process_memory_limit_bytes 2147483648"]
    );
    assert!(
        samples(&text, "data_avalanche_process_cpu_limit_cores").is_empty(),
        "no CPU limit in the last reading: {text}"
    );
}

/// M13b: no reading, no process series: a host without them scrapes no bogus zero.
#[test]
fn no_reading_exposes_no_process_series() {
    let m = Metrics::new();
    let text = m.encode();
    assert!(
        samples(&text, "process_resident_memory_bytes").is_empty(),
        "a fresh registry has no memory series: {text}"
    );
    assert!(
        samples(&text, "process_cpu_seconds_total").is_empty(),
        "a fresh registry has no CPU series: {text}"
    );
    m.process(&Reading {
        memory_bytes: None,
        cpu_seconds: None,
        ..Reading::default()
    });
    let text = m.encode();
    assert!(
        samples(&text, "process_resident_memory_bytes").is_empty(),
        "a reading without memory is no memory series: {text}"
    );
    assert!(
        samples(&text, "process_cpu_seconds_total").is_empty(),
        "a reading without CPU is no CPU series: {text}"
    );
}

/// M13b: a probe's round trip, and the suspicions each way.
#[test]
fn the_gossip_series_count() {
    let m = Metrics::new();
    m.gossip_probe_rtt(Duration::from_millis(2));
    m.gossip_suspicion(Suspicion::Raised);
    m.gossip_suspicion(Suspicion::Raised);
    m.gossip_suspicion(Suspicion::Received);
    let text = m.encode();
    assert_eq!(
        samples(&text, "data_avalanche_gossip_probe_rtt_seconds_count"),
        ["data_avalanche_gossip_probe_rtt_seconds_count 1"]
    );
    assert_eq!(
        samples(&text, "data_avalanche_gossip_suspicions_total"),
        [
            "data_avalanche_gossip_suspicions_total{direction=\"raised\"} 2",
            "data_avalanche_gossip_suspicions_total{direction=\"received\"} 1"
        ]
    );
}

/// M13a: the event recorder's two node counters, without labels.
#[test]
fn the_event_counters_count() {
    let m = Metrics::new();
    m.event_written();
    m.event_written();
    m.event_dropped();
    let text = m.encode();
    assert_eq!(
        samples(&text, "data_avalanche_events_written_total"),
        ["data_avalanche_events_written_total 2"]
    );
    assert_eq!(
        samples(&text, "data_avalanche_events_dropped_total"),
        ["data_avalanche_events_dropped_total 1"]
    );
}

/// With `per_table`, the rows written, the MERGE cost and its wait are counted per table, and their sum is
/// the pipeline's; the node losing the pipeline drops every table's series.
#[test]
fn per_table_counts_each_tables_writes_and_their_cost() {
    let m = Metrics::new();
    let p = m.pipeline(labels(), true);
    p.committed(
        "public.a",
        written(25, 3, 100, 250),
        Duration::from_millis(20),
    );
    p.committed(
        "public.b",
        written(15, 1, 7, 500),
        Duration::from_millis(20),
    );
    p.committed("public.a", written(5, 2, 0, 0), Duration::from_millis(20));
    let text = m.encode();
    let name = "data_avalanche_sink_merge_wait_seconds_total";
    assert_eq!(
        samples(&text, name),
        [
            format!(r#"{name}{{{L},table="public.a"}} 0.25"#),
            format!(r#"{name}{{{L},table="public.b"}} 0.5"#),
        ]
    );
    for (name, a, b) in [
        ("data_avalanche_rows_written_total", 30, 15),
        ("data_avalanche_sink_merge_files_rewritten_total", 5, 1),
        ("data_avalanche_sink_merge_rows_copied_total", 100, 7),
        ("data_avalanche_sink_rows_missing_values_total", 5, 1),
    ] {
        assert_eq!(
            samples(&text, name),
            [
                format!(r#"{name}{{{L},table="public.a"}} {a}"#),
                format!(r#"{name}{{{L},table="public.b"}} {b}"#),
            ]
        );
    }
    p.remove();
    let text = m.encode();
    assert!(!text.contains(r#"table="public."#), "{text}");
}

/// The binlog's expiry, in seconds, beside the lag it bounds; unknown, or never expiring, it has
/// no series.
#[test]
fn the_binlog_expiry_sits_beside_the_binlog_lag() {
    let m = Metrics::new();
    let p = m.pipeline(labels(), false);
    p.binlog_expire_seconds(Some(604_800));
    assert_eq!(
        samples(&m.encode(), "data_avalanche_binlog_expire_seconds"),
        [format!(
            "data_avalanche_binlog_expire_seconds{{{L}}} 604800"
        )]
    );
    p.binlog_expire_seconds(None);
    assert!(!m.encode().contains("data_avalanche_binlog_expire_seconds{"));
}

/// The snapshot jobs that ended, by outcome: every outcome is at zero once the node holds the
/// pipeline, so a first failure is an increase; a new owner counts from zero again.
#[test]
fn snapshot_jobs_count_by_outcome_from_zero() {
    let m = Metrics::new();
    let p = m.pipeline(labels(), false);
    p.status(PipelineStatus::Running);
    let jobs = "data_avalanche_snapshot_jobs_total";
    assert_eq!(
        samples(&m.encode(), jobs),
        [
            format!(r#"{jobs}{{{L},outcome="cancelled"}} 0"#),
            format!(r#"{jobs}{{{L},outcome="completed"}} 0"#),
            format!(r#"{jobs}{{{L},outcome="failed"}} 0"#),
        ]
    );
    p.snapshot_job_ended(JobOutcome::Completed);
    p.snapshot_job_ended(JobOutcome::Failed);
    p.snapshot_job_ended(JobOutcome::Failed);
    p.status(PipelineStatus::Paused);
    assert_eq!(
        samples(&m.encode(), jobs),
        [
            format!(r#"{jobs}{{{L},outcome="cancelled"}} 0"#),
            format!(r#"{jobs}{{{L},outcome="completed"}} 1"#),
            format!(r#"{jobs}{{{L},outcome="failed"}} 2"#),
        ]
    );
    p.remove();
    assert!(samples(&m.encode(), jobs).is_empty());
}

/// A counter that first appears at 1 gives `increase()` nothing to count (no `_created`): the
/// failure counters exist at zero before their first failure.
#[test]
fn the_failure_counters_start_at_zero() {
    let m = Metrics::new();
    let suspicions = "data_avalanche_gossip_suspicions_total";
    assert_eq!(
        samples(&m.encode(), suspicions),
        [
            format!(r#"{suspicions}{{direction="raised"}} 0"#),
            format!(r#"{suspicions}{{direction="received"}} 0"#),
        ]
    );
    let p = m.pipeline(labels(), false);
    p.status(PipelineStatus::Running);
    let text = m.encode();
    let renews = "data_avalanche_lease_renew_failures_total";
    assert_eq!(
        samples(&text, renews),
        [
            format!(r#"{renews}{{{L},class="conflict"}} 0"#),
            format!(r#"{renews}{{{L},class="lost"}} 0"#),
            format!(r#"{renews}{{{L},class="transient"}} 0"#),
        ]
    );
    assert_eq!(
        samples(&text, "data_avalanche_sink_commit_failures_total"),
        [format!(
            r#"data_avalanche_sink_commit_failures_total{{{L},sink_type="delta"}} 0"#
        )]
    );
    p.renew_failed(RenewFailure::Lost);
    p.status(PipelineStatus::Running);
    assert!(
        samples(&m.encode(), renews).contains(&format!(r#"{renews}{{{L},class="lost"}} 1"#)),
        "a status turn doesn't reset a count"
    );
    p.forget();
    assert!(samples(&m.encode(), renews).is_empty());
    assert!(samples(&m.encode(), "data_avalanche_sink_commit_failures_total").is_empty());
}
