//! The mandatory catalogue (System-Overview §Observability catalogue): once a pipeline's handle
//! has set each of its series, every mandatory sample is in `/metrics` with exactly its labels.

use std::collections::BTreeSet;
use std::time::Duration;

use data_avalanche_telemetry::{
    JobOutcome, LeaseState, Metrics, PipelineLabels, PipelineStatus, RenewFailure, RowsRead,
    SnapshotState, Totals, Written,
};

const PIPELINE: &[&str] = &["pipeline", "source_host", "source_db"];

/// Every mandatory sample, and the labels it carries beyond the pipeline's three (`None`: a node
/// gauge, no labels at all). A histogram is named by its `_count` sample.
const CATALOGUE: &[(&str, Option<&[&str]>)] = &[
    // Replication
    ("data_avalanche_replication_lag_seconds", Some(&[])),
    ("data_avalanche_rows_read_total", Some(&["op"])),
    ("data_avalanche_rows_written_total", Some(&[])),
    ("data_avalanche_flush_duration_seconds_count", Some(&[])),
    ("data_avalanche_flush_rows_count", Some(&[])),
    ("data_avalanche_transaction_buffer_bytes", Some(&[])),
    // Source health
    ("data_avalanche_wal_lag_bytes", Some(&[])),
    ("data_avalanche_binlog_lag_seconds", Some(&[])),
    ("data_avalanche_binlog_expire_seconds", Some(&[])),
    ("data_avalanche_source_reconnects_total", Some(&[])),
    // Snapshot
    ("data_avalanche_snapshot_rows_done", Some(&[])),
    ("data_avalanche_snapshot_state", Some(&["state"])),
    (
        "data_avalanche_snapshot_chunk_duration_seconds_count",
        Some(&[]),
    ),
    ("data_avalanche_snapshot_jobs_total", Some(&["outcome"])),
    ("data_avalanche_reconcile_log_entries", Some(&[])),
    ("data_avalanche_reconcile_log_keys", Some(&[])),
    // Sink
    (
        "data_avalanche_sink_commit_duration_seconds_count",
        Some(&["sink_type"]),
    ),
    (
        "data_avalanche_sink_commit_failures_total",
        Some(&["sink_type"]),
    ),
    ("data_avalanche_sink_merge_files_rewritten_total", Some(&[])),
    ("data_avalanche_sink_merge_rows_copied_total", Some(&[])),
    ("data_avalanche_sink_rows_missing_values_total", Some(&[])),
    ("data_avalanche_sink_merge_wait_seconds_total", Some(&[])),
    ("data_avalanche_sink_soft_dropped_columns", Some(&[])),
    // Clustering
    ("data_avalanche_lease_state", Some(&["state"])),
    (
        "data_avalanche_lease_renew_failures_total",
        Some(&["class"]),
    ),
    (
        "data_avalanche_lease_renew_latency_seconds_count",
        Some(&[]),
    ),
    ("data_avalanche_cluster_members", None),
    ("data_avalanche_owned_pipelines", None),
    ("data_avalanche_configured_pipelines", None),
    ("data_avalanche_controller_restarts_total", None),
    ("data_avalanche_config_generation", None),
    ("data_avalanche_ring_generation", None),
    // Status
    ("data_avalanche_pipeline_status", Some(&["status"])),
    ("data_avalanche_halted_tables", Some(&[])),
    // Events (Admin_Console §6)
    ("data_avalanche_events_written_total", None),
    ("data_avalanche_events_dropped_total", None),
    // Thresholds (1.1.1, DA-OPS-15)
    ("data_avalanche_lag_target_seconds", Some(&[])),
    ("data_avalanche_wal_lag_threshold_bytes", Some(&[])),
    // Gossip (D-M13b.8); `gossip_suspicions_total{direction}`, a node series with a label of
    // its own, is checked in `metrics.rs`.
    ("data_avalanche_gossip_probe_rtt_seconds_count", None),
];

/// The per-table series `sink.metrics.per_table` adds `table` to, with their other labels.
const PER_TABLE: &[(&str, &[&str])] = &[
    ("data_avalanche_snapshot_rows_done", &["table"]),
    ("data_avalanche_snapshot_state", &["table", "state"]),
    ("data_avalanche_rows_written_total", &["table"]),
    (
        "data_avalanche_sink_merge_files_rewritten_total",
        &["table"],
    ),
    ("data_avalanche_sink_merge_rows_copied_total", &["table"]),
    ("data_avalanche_sink_rows_missing_values_total", &["table"]),
    ("data_avalanche_sink_merge_wait_seconds_total", &["table"]),
];

fn labels() -> PipelineLabels {
    PipelineLabels {
        pipeline: "orders".into(),
        source_host: "db1".into(),
        source_db: "shop".into(),
        sink_type: "delta".into(),
    }
}

/// Each sample name in the text, with the label names of each of its lines.
fn samples(text: &str) -> Vec<(String, BTreeSet<String>)> {
    text.lines()
        .filter(|l| !l.starts_with('#'))
        .map(|l| {
            let name_end = l.find(['{', ' ']).unwrap_or(l.len());
            let names = match l[name_end..].strip_prefix('{') {
                Some(rest) => rest[..rest.find('}').expect("a closed label set")]
                    .split(',')
                    .map(|kv| kv.split('=').next().unwrap().to_owned())
                    .collect(),
                None => BTreeSet::new(),
            };
            (l[..name_end].to_owned(), names)
        })
        .collect()
}

/// Sets every series a pipeline and the node have.
fn everything(per_table: bool) -> Metrics {
    let m = Metrics::new();
    let p = m.pipeline(labels(), per_table);
    p.status(PipelineStatus::Running);
    p.lease(LeaseState::Held);
    p.renew_failed(RenewFailure::Transient);
    p.renewed(Duration::from_millis(5));
    p.wal_lag_bytes(Some(1));
    p.binlog_lag(Some(Duration::from_secs(1)));
    p.binlog_expire_seconds(Some(1));
    p.snapshot_job_ended(JobOutcome::Failed);
    p.snapshot_rows_done(&[("public.a".to_owned(), 5)]);
    p.snapshot_state(&[("public.a".to_owned(), SnapshotState::Running)]);
    p.halted_tables(0);
    p.reconcile_log(0, 0);
    p.replication_lag(Duration::ZERO);
    p.lag_target(Duration::from_secs(60));
    p.wal_lag_threshold_bytes(Some(1));
    p.transaction_buffer_bytes(0);
    p.soft_dropped_columns(0);
    p.flushed(1, Duration::from_millis(1));
    p.committed(
        "public.a",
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
    m.set_configured_pipelines(1);
    m.controller_restarted();
    m.set_config_generation(1);
    m.set_ring_generation(1);
    m.gossip_probe_rtt(Duration::from_millis(1));
    m
}

#[test]
fn every_mandatory_series_is_exported_with_its_labels() {
    let found = samples(&everything(false).encode());
    for (name, extra) in CATALOGUE {
        let want: BTreeSet<String> = match extra {
            Some(extra) => PIPELINE
                .iter()
                .chain(*extra)
                .map(|s| (*s).to_owned())
                .collect(),
            None => BTreeSet::new(),
        };
        let lines: Vec<_> = found.iter().filter(|(n, _)| n == name).collect();
        assert!(!lines.is_empty(), "{name} isn't exported");
        for (_, labels) in lines {
            assert_eq!(labels, &want, "{name}");
        }
    }
}

#[test]
fn per_table_adds_the_table_label_to_the_per_table_series_only() {
    let found = samples(&everything(true).encode());
    for (name, extra) in PER_TABLE {
        let want: BTreeSet<String> = PIPELINE
            .iter()
            .chain(*extra)
            .map(|s| (*s).to_owned())
            .collect();
        let lines: Vec<_> = found.iter().filter(|(n, _)| n == name).collect();
        assert!(!lines.is_empty(), "{name} isn't exported");
        for (_, labels) in lines {
            assert_eq!(labels, &want, "{name}");
        }
    }
    let tabled: BTreeSet<&str> = found
        .iter()
        .filter(|(_, l)| l.contains("table"))
        .map(|(n, _)| n.as_str())
        .collect();
    assert_eq!(
        tabled,
        PER_TABLE.iter().map(|(n, _)| *n).collect::<BTreeSet<_>>(),
        "no other series takes the table label"
    );
}

/// Each series the text names (`data_avalanche_…`), with the labels its selector matches on.
fn selectors(text: &str) -> Vec<(String, Vec<String>)> {
    let mut found = Vec::new();
    let mut rest = text;
    while let Some(at) = rest.find("data_avalanche_") {
        rest = &rest[at..];
        let end = rest
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(rest.len());
        let name = rest[..end].to_owned();
        rest = &rest[end..];
        let mut labels = Vec::new();
        if let Some(selector) = rest.strip_prefix('{') {
            let close = selector.find('}').expect("a closed selector");
            labels = selector[..close]
                .split(',')
                .filter_map(|m| m.split_once('=').map(|(l, _)| l.trim().to_owned()))
                .collect();
        }
        found.push((name, labels));
    }
    found
}

/// The node series of the catalogue `CATALOGUE` leaves to `metrics.rs`, with their labels: one
/// with a label of its own, and the container's limits, which only a process reading sets. The
/// alert rules and the dashboards use them.
const NODE_LABELLED: &[(&str, &[&str])] = &[
    ("data_avalanche_gossip_suspicions_total", &["direction"]),
    ("data_avalanche_process_memory_limit_bytes", &[]),
    ("data_avalanche_process_cpu_limit_cores", &[]),
];

/// The labels a catalogued series carries; a histogram's bucket, named by its `_count`, adds `le`.
fn carried(name: &str) -> Vec<&'static str> {
    if let Some(histogram) = name.strip_suffix("_bucket") {
        let mut labels = carried(&format!("{histogram}_count"));
        labels.push("le");
        return labels;
    }
    if let Some((_, extra)) = CATALOGUE.iter().find(|(n, _)| *n == name) {
        return match extra {
            Some(extra) => PIPELINE.iter().chain(*extra).copied().collect(),
            None => Vec::new(),
        };
    }
    let (_, labels) = NODE_LABELLED
        .iter()
        .find(|(n, _)| *n == name)
        .unwrap_or_else(|| panic!("{name} isn't in the catalogue"));
    labels.to_vec()
}

/// The labels Prometheus adds to every series it scrapes: `job` and `instance`, and the Prometheus
/// Operator's `namespace` and `service` (the ServiceMonitor's target labels; absent outside
/// Kubernetes, where grouping on them changes nothing).
const SCRAPED: &[&str] = &["job", "instance", "namespace", "service"];

/// The labels listed in the expression's grouping and matching clauses (`by`, `without`, `on`,
/// `ignoring`, `group_left`, `group_right`), in order of appearance.
fn grouped(text: &str) -> Vec<String> {
    const CLAUSES: [&str; 6] = [
        "by",
        "without",
        "on",
        "ignoring",
        "group_left",
        "group_right",
    ];
    let word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let mut found = Vec::new();
    for (at, _) in text.char_indices() {
        if text[..at].chars().next_back().is_some_and(word) {
            continue;
        }
        let rest = &text[at..];
        for clause in CLAUSES {
            let Some(after) = rest.strip_prefix(clause) else {
                continue;
            };
            let Some(list) = after.trim_start().strip_prefix('(') else {
                continue;
            };
            let close = list.find(')').expect("a closed label list");
            found.extend(
                list[..close]
                    .split(',')
                    .map(str::trim)
                    .filter(|l| !l.is_empty())
                    .map(str::to_owned),
            );
        }
    }
    found
}

/// The labels an expression may group or match on: those a series it names carries, the `table`
/// (and `state`) of a per-table series, which a sum over `table` leaves off, and a scrape's.
fn groupable(name: &str) -> Vec<&'static str> {
    let mut labels = carried(name);
    if let Some((_, extra)) = PER_TABLE.iter().find(|(n, _)| *n == name) {
        labels.extend(*extra);
    }
    labels
}

/// Panics unless every grouping label of the expression is groupable on a series it names, or
/// is one a scrape adds.
fn check_grouped(at: &str, expr: &str) {
    let series = selectors(expr);
    for label in grouped(expr) {
        assert!(
            SCRAPED.contains(&label.as_str())
                || series
                    .iter()
                    .any(|(name, _)| groupable(name).contains(&label.as_str())),
            "{at}: no series has {label} to group on"
        );
    }
}

#[test]
fn the_grouping_labels_are_found_in_every_clause() {
    assert_eq!(
        grouped("sum by (pipeline, le) (rate(x[5m])) / on (pipeline) group_left (table) y"),
        ["pipeline", "le", "pipeline", "table"]
    );
    assert_eq!(grouped("max without(instance) (x)"), ["instance"]);
    for none in [
        r#"label_replace(x, "table", "all tables", "table", "")"#,
        "vector(0)",
        r#"x{job="a"}"#,
        "data_avalanche_cluster_members",
        "bytes_on_disk(x)",
        "sum by () (x) / on () y",
    ] {
        assert!(grouped(none).is_empty(), "{none}");
    }
}

const RUNBOOKS: &str = "https://alex-karpenko.github.io/data-avalanche/runbooks/alerts/";

/// The alert rules (`deploy/prometheus/alerts.yaml`, DA-OBS-11) name only series of the
/// catalogue and match and group only on the labels those carry; each has a severity, a summary and a
/// description, and a runbook: the section of the site's Alerts runbook named after it. promtool
/// runs them in CI.
#[test]
fn the_alert_rules_name_only_catalogued_series_and_have_a_runbook() {
    let text = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../deploy/prometheus/alerts.yaml"
    ));
    let rules: serde_json::Value = serde_saphyr::from_str(text).expect("the rules parse");
    let mut count = 0;
    for group in rules["groups"].as_array().expect("groups") {
        for rule in group["rules"].as_array().expect("a group's rules") {
            count += 1;
            let alert = rule["alert"].as_str().expect("an alert");
            let severity = rule["labels"]["severity"].as_str();
            assert!(
                matches!(severity, Some("critical" | "warning" | "info")),
                "{alert}: {severity:?}"
            );
            let runbook = format!("{RUNBOOKS}#{}", alert.to_lowercase());
            assert_eq!(
                rule["annotations"]["runbook_url"].as_str(),
                Some(runbook.as_str()),
                "{alert}"
            );
            for key in ["summary", "description"] {
                assert!(rule["annotations"][key].is_string(), "{alert}: {key}");
            }
            let expr = rule["expr"].as_str().expect("an expr");
            for (name, labels) in selectors(expr) {
                let carried = carried(&name);
                for label in labels {
                    assert!(carried.contains(&label.as_str()), "{name} has no {label}");
                }
            }
            check_grouped(alert, expr);
        }
    }
    assert_eq!(count, 26, "the rules alerts.test.yaml tests");
}

/// The site's Alerts runbook has a section for each alert, the one its `runbook_url` names, and
/// none for an alert that isn't.
#[test]
fn every_alert_has_its_section_in_the_runbook() {
    let rules: serde_json::Value = serde_saphyr::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../deploy/prometheus/alerts.yaml"
    )))
    .expect("the rules parse");
    let alerts: BTreeSet<&str> = rules["groups"]
        .as_array()
        .expect("groups")
        .iter()
        .flat_map(|g| g["rules"].as_array().expect("a group's rules"))
        .map(|r| r["alert"].as_str().expect("an alert"))
        .collect();
    let runbook = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/src/content/docs/runbooks/alerts.md"
    ));
    // An alert may have several rules (two thresholds): one section each name, no more.
    let headings: Vec<&str> = runbook
        .lines()
        .filter_map(|l| l.strip_prefix("### "))
        .filter(|h| h.starts_with("DataAvalanche"))
        .collect();
    let sections: BTreeSet<&str> = headings.iter().copied().collect();
    assert_eq!(sections, alerts);
    assert_eq!(headings.len(), sections.len(), "a section is duplicated");
}

/// Every alert has a case in `alerts.test.yaml` (an `alertname:` entry).
#[test]
fn every_alert_is_tested() {
    let rules: serde_json::Value = serde_saphyr::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../deploy/prometheus/alerts.yaml"
    )))
    .expect("the rules parse");
    let tests = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../deploy/prometheus/alerts.test.yaml"
    ));
    let tested: BTreeSet<&str> = tests
        .lines()
        .filter_map(|l| l.trim().strip_prefix("alertname:"))
        .map(str::trim)
        .collect();
    for group in rules["groups"].as_array().expect("groups") {
        for rule in group["rules"].as_array().expect("a group's rules") {
            let alert = rule["alert"].as_str().expect("an alert");
            assert!(
                tested.contains(alert),
                "{alert} has no case in alerts.test.yaml"
            );
        }
    }
}

/// The Grafana dashboards (`deploy/grafana`, DA-OBS-10), by uid.
const DASHBOARDS: &[(&str, &str)] = &[
    (
        "data-avalanche-cluster",
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../deploy/grafana/data-avalanche-cluster.json"
        )),
    ),
    (
        "data-avalanche-pipelines",
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../deploy/grafana/data-avalanche-pipelines.json"
        )),
    ),
    (
        "data-avalanche-pipeline",
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../deploy/grafana/data-avalanche-pipeline.json"
        )),
    ),
];

/// The dashboards query only series of the catalogue, on the labels those carry and the ones a
/// scrape adds, through the data source their variable picks; together they show every series
/// of the catalogue.
#[test]
fn the_dashboards_show_every_catalogued_series_and_only_those() {
    let source = serde_json::json!({"type": "prometheus", "uid": "${datasource}"});
    let mut shown = BTreeSet::new();
    let mut check = |at: &str, expr: &str| {
        for (name, labels) in selectors(expr) {
            let carried = carried(&name);
            for label in labels {
                assert!(
                    carried.contains(&label.as_str()) || SCRAPED.contains(&label.as_str()),
                    "{at}: {name} has no {label}"
                );
            }
            let name = name
                .strip_suffix("_bucket")
                .map_or(name.clone(), |h| format!("{h}_count"));
            shown.insert(name);
        }
        check_grouped(at, expr);
    };
    for (uid, text) in DASHBOARDS {
        let d: serde_json::Value =
            serde_json::from_str(text).unwrap_or_else(|e| panic!("{uid}: {e}"));
        assert_eq!(d["uid"], *uid);
        let variables = d["templating"]["list"].as_array().expect("variables");
        assert!(
            variables.iter().any(|v| v["name"] == "datasource"
                && v["type"] == "datasource"
                && v["query"] == "prometheus"),
            "{uid}: no data source variable"
        );
        for v in variables.iter().filter(|v| v["type"] == "query") {
            assert_eq!(v["datasource"], source, "{uid}: {}", v["name"]);
            check(uid, v["definition"].as_str().expect("a definition"));
        }
        for p in d["panels"].as_array().expect("panels") {
            if p["type"] == "row" {
                continue;
            }
            let title = p["title"].as_str().expect("a title");
            let at = format!("{uid}: {title}");
            assert_eq!(p["datasource"], source, "{at}");
            assert!(p["description"].is_string(), "{at}: no description");
            for t in p["targets"].as_array().expect("targets") {
                assert_eq!(t["datasource"], source, "{at}");
                check(&at, t["expr"].as_str().expect("an expr"));
            }
        }
    }
    let catalogued = CATALOGUE
        .iter()
        .map(|(n, _)| *n)
        .chain(NODE_LABELLED.iter().map(|(n, _)| *n));
    for name in catalogued {
        assert!(shown.contains(name), "no panel shows {name}");
    }
}

/// Every `url` string under the value.
fn urls<'a>(v: &'a serde_json::Value, out: &mut Vec<&'a str>) {
    match v {
        serde_json::Value::Object(map) => {
            for (k, v) in map {
                match v.as_str() {
                    Some(url) if k == "url" => out.push(url),
                    _ => urls(v, out),
                }
            }
        }
        serde_json::Value::Array(items) => items.iter().for_each(|v| urls(v, out)),
        _ => {}
    }
}

/// A panel's id is its own within a dashboard (Grafana keys the layout on it), and the Pipelines
/// dashboard's data links open the Pipeline dashboard, whose uid is the one in `DASHBOARDS`.
#[test]
fn the_dashboards_have_unique_panel_ids_and_their_links_open_the_pipeline_dashboard() {
    let (pipeline_uid, _) = DASHBOARDS
        .iter()
        .find(|(uid, _)| uid.ends_with("-pipeline"))
        .expect("the Pipeline dashboard");
    for (uid, text) in DASHBOARDS {
        let d: serde_json::Value = serde_json::from_str(text).expect("a dashboard");
        let panels = d["panels"].as_array().expect("panels");
        let ids: Vec<i64> = panels
            .iter()
            .map(|p| p["id"].as_i64().expect("a panel id"))
            .collect();
        let unique: BTreeSet<i64> = ids.iter().copied().collect();
        assert_eq!(ids.len(), unique.len(), "{uid}: a panel id is repeated");
        if *uid == "data-avalanche-pipelines" {
            let mut links = Vec::new();
            urls(&d["panels"], &mut links);
            assert!(!links.is_empty(), "{uid}: no data links");
            for url in links {
                assert!(
                    url.starts_with(&format!("/d/{pipeline_uid}/")),
                    "{uid}: {url}"
                );
            }
        }
    }
}

#[test]
fn the_catalogue_has_every_family_with_its_labels() {
    let families = data_avalanche_telemetry::catalogue();
    assert_eq!(families.len(), 44);
    for f in &families {
        assert!(
            matches!(f.kind.as_str(), "counter" | "gauge" | "histogram"),
            "{}",
            f.name
        );
        assert!(!f.help.is_empty(), "{}", f.name);
    }
    let find = |name: &str| {
        families
            .iter()
            .find(|f| f.name == name)
            .unwrap_or_else(|| panic!("{name} isn't in the catalogue"))
    };
    for (name, extra) in CATALOGUE {
        let base = name.strip_suffix("_count").unwrap_or(name);
        let f = families
            .iter()
            .find(|f| f.name == *name || f.name == base)
            .unwrap_or_else(|| panic!("{name} isn't in the catalogue"));
        let want: Vec<&str> = match extra {
            Some(extra) => PIPELINE.iter().chain(*extra).copied().collect(),
            None => Vec::new(),
        };
        let have: BTreeSet<&str> = f
            .labels
            .iter()
            .map(String::as_str)
            .filter(|l| *l != "table")
            .collect();
        assert_eq!(have, want.into_iter().collect::<BTreeSet<_>>(), "{name}");
    }
    let read = find("data_avalanche_rows_read_total");
    assert_eq!(read.kind, "counter");
    assert_eq!(read.labels, ["pipeline", "source_host", "source_db", "op"]);
    assert!(!read.per_table);
    assert!(find("data_avalanche_rows_written_total").per_table);
    let tabled: BTreeSet<&str> = families
        .iter()
        .filter(|f| f.per_table)
        .map(|f| f.name.as_str())
        .collect();
    assert_eq!(
        tabled,
        PER_TABLE.iter().map(|(n, _)| *n).collect::<BTreeSet<_>>()
    );
}

/// The encoder leaves out a labelled family with no series, so the text can't say what was
/// registered: `Metrics::registered` does. Every registered family must be in `catalogue()`
/// (a counter's name there has `_total` where its registration has none), with its kind.
#[test]
fn every_registered_family_is_catalogued() {
    let families = data_avalanche_telemetry::catalogue();
    let registered = Metrics::new().registered().to_vec();
    assert!(!registered.is_empty());
    for name in &registered {
        assert!(
            families
                .iter()
                .any(|f| f.name.strip_suffix("_total").unwrap_or(&f.name) == name),
            "{name} is registered but not in catalogue(): its registry leaves it unset"
        );
    }
    for f in &families {
        assert!(!f.kind.is_empty(), "{} has no kind", f.name);
    }
}

#[test]
fn help_texts_name_no_gap_id() {
    for f in data_avalanche_telemetry::catalogue() {
        assert!(!f.help.contains("DA-"), "{}: {}", f.name, f.help);
    }
}
