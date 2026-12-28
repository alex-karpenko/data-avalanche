//! The load pipeline end to end: resolution, defaults, file material, and the phase boundary.

mod support;

use std::time::Duration;

use data_avalanche_config::*;
use support::{Files, MINIMAL, env, fp_key, spec_example};

#[test]
fn spec_example_resolves() {
    let files = Files::new();
    let (yaml, env) = spec_example(&files);
    let loaded = load_str(&yaml, &env, &fp_key()).unwrap_or_else(|r| panic!("{r:#?}"));
    assert!(loaded.warnings.is_empty(), "{:#?}", loaded.warnings);
    let cfg = loaded.config;
    assert_eq!(cfg.config_version, 1);
    assert_eq!(cfg.globals.state.bucket, "123456789012-cdc-app-state");
    let api = &cfg.globals.api;
    assert_eq!(api.auth, ApiAuth::Jwt);
    assert_eq!(api.jwt.as_ref().unwrap().roles_claim, "realm_access.roles");
    let tls = api.tls.as_ref().unwrap();
    assert!(matches!(tls.cert.origin, Origin::File(_)));
    assert_eq!(tls.key.origin, Origin::Inline);
    let cluster = &cfg.globals.cluster;
    assert_eq!(cluster.discovery, Discovery::Dns);
    assert_eq!(cluster.memberlist.join_members.len(), 1);
    assert_eq!(cfg.globals.tracing.sample_ratio, 0.05);
    let console = &cfg.globals.console;
    assert!(console.enabled);
    assert!(console.prometheus.is_some());
    assert_eq!(console.attention.wal_share, 0.6);
    assert_eq!(console.attention.paused_for, Duration::from_secs(2 * 3600));
    assert_eq!(
        cfg.globals.sink.delta.merge_concurrency,
        MergeConcurrency::Count(4)
    );
    assert!(
        cfg.pipelines
            .values()
            .all(|p| p.lag_target == Duration::from_secs(60))
    );
    assert_eq!(
        cfg.pipelines.keys().collect::<Vec<_>>(),
        ["events_mysql", "orders_pg"]
    );

    let orders = &cfg.pipelines["orders_pg"];
    assert_eq!(orders.name, "orders-pg");
    assert_eq!(orders.source.port, 5432);
    assert_eq!(
        orders.source.credentials().unwrap().password().expose(),
        "orders-pw"
    );
    assert_eq!(
        orders.source.postgres.as_ref().unwrap().heartbeat,
        Duration::from_secs(60)
    );
    assert_eq!(orders.sink.kind, SinkType::Iceberg);
    assert_eq!(orders.sink.bucket.as_deref(), Some("123456789012-lake"));
    assert_eq!(
        orders.sink.flush,
        Flush {
            seconds: Some(30),
            rows: Some(50_000),
            bytes: Some(512 << 20)
        }
    );
    let rest = orders
        .sink
        .iceberg
        .as_ref()
        .unwrap()
        .catalog
        .rest
        .as_ref()
        .unwrap();
    assert_eq!(rest.auth, RestAuth::Oauth2);
    assert!(matches!(
        rest.oauth2.as_ref().unwrap().client,
        OauthClient::Inline { .. }
    ));
    assert_eq!(
        orders.tables.snapshots.overrides["public.orders"],
        SnapshotMode::Always
    );
    assert_eq!(
        orders.state,
        StateLocation::CoLocated,
        "defaults.state.prefix alone has no effect"
    );

    let events = &cfg.pipelines["events_mysql"];
    assert_eq!(events.source.kind, SourceType::Mysql);
    assert_eq!(events.source.port, 3306);
    assert!(events.source.postgres.is_none());
    assert!(
        matches!(events.source.credentials(), Ok(Credentials::File { user, .. }) if user == "events")
    );
    assert_eq!(
        events.source.mysql.as_ref().unwrap().replication_type,
        ReplicationType::Gtid
    );
    assert_eq!(events.sink.kind, SinkType::Delta);
    assert_eq!(
        events.sink.prefix, "events_mysql",
        "sink.prefix defaults to the id"
    );
    assert_eq!(
        events.schema_evolution.rescan_interval,
        Duration::from_secs(3600)
    );
}

#[test]
fn applies_spec_defaults() {
    let cfg = load_str(MINIMAL, &env(&[("PW", "pw")]), &fp_key())
        .unwrap()
        .config;
    let g = &cfg.globals;
    assert_eq!(g.cloud, Cloud::Aws);
    assert_eq!(g.api.address.to_string(), "0.0.0.0:8080");
    assert_eq!(g.api.auth, ApiAuth::None);
    assert_eq!(g.log.level.0, "info");
    assert_eq!(g.log.format, LogFormat::Json);
    assert_eq!(g.cluster.tokens, 128);
    assert_eq!(g.cluster.lease_duration, Duration::from_secs(15));
    assert_eq!(g.cluster.lease_renewal_interval, Duration::from_secs(5));
    assert_eq!(g.cluster.lease_safety_margin, 0.15);
    assert_eq!(
        g.cluster.memberlist.bind_addr,
        ["0.0.0.0".parse::<std::net::IpAddr>().unwrap()]
    );
    assert_eq!(
        g.cluster.memberlist.gossip_interval,
        Duration::from_millis(200)
    );
    assert_eq!(
        g.tracing,
        Tracing {
            otlp_endpoint: None,
            sample_ratio: 0.0,
            headers: Default::default(),
        }
    );
    assert_eq!(
        g.console,
        Console {
            enabled: false,
            session_key: None,
            public_url: None,
            session_ttl: Duration::from_secs(8 * 3600),
            username_claim: "preferred_username".into(),
            history: Retention {
                retention: Duration::from_secs(24 * 3600)
            },
            events: Retention {
                retention: Duration::from_secs(30 * 24 * 3600)
            },
            prometheus: None,
            attention: Attention {
                lag_rising_over: Duration::from_secs(5 * 60),
                wal_share: 0.5,
                wal_without_limit: 16 << 30,
                paused_for: Duration::from_secs(3600),
                failed_jobs_within: Duration::from_secs(24 * 3600),
                lease_losses_within: Duration::from_secs(3600),
                unheld_for: Duration::from_secs(30),
                removal_pending_for: Duration::from_secs(2 * 60),
            },
        },
        "config §6.8's defaults: the console off, its records kept 24 h and 30 days, the attention thresholds 1.1.0 fixed"
    );
    assert_eq!(
        g.sink,
        GlobalSink {
            delta: GlobalDelta {
                merge_concurrency: MergeConcurrency::Auto
            }
        },
        "config §6.9's default: a node's MERGEs as many as half its memory holds"
    );
    let p = &cfg.pipelines["orders"];
    assert_eq!(p.source.ssl_mode, SslMode::Require);
    assert_eq!(p.source.timeouts.snapshot, Duration::from_secs(6 * 3600));
    assert_eq!(p.source.toast_strategy, ToastStrategy::CarryForward);
    let pg = p.source.postgres.as_ref().unwrap();
    assert!(pg.auto_cleanup);
    assert_eq!(
        (pg.slot_management, pg.slot_on_orphan),
        (SlotManagement::Managed, SlotOnOrphan::Halt)
    );
    assert_eq!(pg.max_wal_lag_bytes, None);
    assert_eq!(p.tables.snapshots.mode, SnapshotMode::Never);
    assert_eq!(p.tables.snapshots.chunk_size, 10_000);
    assert_eq!(p.sink.write_mode, WriteMode::Mirror);
    assert_eq!(
        p.sink.flush,
        Flush {
            seconds: Some(30),
            rows: Some(100_000),
            bytes: Some(512 << 20)
        }
    );
    assert_eq!(p.sink.max_transaction_batch_rows, None);
    assert_eq!(p.sink.max_transaction_buffer_bytes, 1 << 30);
    assert_eq!(p.sink.buffer_capacity_rows, 200_000);
    let delta = p.sink.delta.as_ref().unwrap();
    assert_eq!(delta.checkpoint_interval, 10);
    assert_eq!(delta.log_retention, Duration::from_secs(30 * 86_400));
    assert_eq!(delta.timestamp_ntz_as, TimestampNtzAs::TimestampNtz);
    assert_eq!(delta.catalog_type, DeltaCatalogType::None);
    assert!(p.schema_evolution.enabled);
    assert_eq!(p.lag_target, Duration::from_secs(60), "config §9.8");
}

#[test]
fn a_lag_target_comes_from_the_pipeline_then_defaults() {
    let two = MINIMAL.replace(
        "pipelines:\n  orders:",
        "defaults:\n  lag_target: 2m\npipelines:\n  orders:",
    ) + "  refunds:\n    id: refunds\n    lag_target: 15s\n    source: { host: db.example.com, db: shop, user: cdc, password: \"${PW}\", postgres: { publication: refunds_pub, slot: refunds_slot } }\n    tables: { include: [public.refunds] }\n    sink: { type: delta, bucket: lake, delta: {} }\n";
    let cfg = load_str(&two, &env(&[("PW", "pw")]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"))
        .config;
    assert_eq!(
        (
            cfg.pipelines["orders"].lag_target,
            cfg.pipelines["refunds"].lag_target
        ),
        (Duration::from_secs(120), Duration::from_secs(15))
    );
}

#[test]
fn the_wal_threshold_is_a_share_of_the_server_s_limit_or_the_fixed_size() {
    let a = load_str(MINIMAL, &env(&[("PW", "pw")]), &fp_key())
        .unwrap()
        .config
        .globals
        .console
        .attention;
    assert_eq!(a.wal_threshold(Some(10 << 30)), 5 << 30);
    assert_eq!(a.wal_threshold(None), 16 << 30);
    let tight = Attention {
        wal_share: 1.0,
        ..a
    };
    assert_eq!(tight.wal_threshold(Some(64 << 20)), 64 << 20);
}

#[test]
fn absent_mysql_and_delta_blocks_take_every_default() {
    // Every field of `source.mysql` and `sink.delta` has a default, so the blocks may be omitted.
    let yaml = MINIMAL
        .replace(
            "host: db.example.com",
            "type: mysql\n      host: db.example.com",
        )
        .replace(
            "      postgres: { publication: orders_pub, slot: orders_slot }\n",
            "",
        )
        .replace("include: [public.orders]", "include: [orders]")
        .replace("      delta: {}\n", "");
    assert!(
        !yaml.contains("mysql:") && !yaml.contains("delta:"),
        "{yaml}"
    );
    let loaded =
        load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_or_else(|r| panic!("{r:#?}"));
    assert!(loaded.warnings.is_empty(), "{:#?}", loaded.warnings);
    let p = &loaded.config.pipelines["orders"];
    let mysql = p.source.mysql.as_ref().unwrap();
    assert_eq!(mysql.replication_type, ReplicationType::Gtid);
    assert!(mysql.tinyint1_as_bool);
    let delta = p.sink.delta.as_ref().unwrap();
    assert_eq!(delta.checkpoint_interval, 10);
    assert_eq!(delta.column_mapping, ColumnMapping::None);
    assert_eq!(delta.merge_memory_limit, None, "no ceiling by default");
}

#[test]
fn a_kafka_sink_with_brokers_and_credentials_takes_every_default() {
    // SASL over TLS with SCRAM-SHA-512 by default; one topic per table; the markers topic follows
    // the prefix.
    let yaml = MINIMAL.replace(
        "      type: delta\n      bucket: lake\n      delta: {}\n",
        "      type: kafka\n      kafka:\n        brokers: [\"k:9092\"]\n        sasl: { user: cdc, password: \"${PW}\" }\n    state: { bucket: pipeline-state }\n",
    );
    assert!(yaml.contains("type: kafka"), "{yaml}");
    let loaded =
        load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_or_else(|r| panic!("{r:#?}"));
    assert!(loaded.warnings.is_empty(), "{:#?}", loaded.warnings);
    let sink = &loaded.config.pipelines["orders"].sink;
    assert_eq!(sink.bucket, None, "a Kafka sink has no bucket");
    assert_eq!(sink.write_mode, WriteMode::Changelog);
    let kafka = sink.kafka.as_ref().unwrap();
    assert_eq!(
        kafka.client.brokers,
        ["k:9092".parse::<HostPort>().unwrap()]
    );
    assert_eq!(kafka.client.security_protocol, KafkaSecurity::SaslSsl);
    assert_eq!(
        kafka.client.sasl.as_ref().unwrap().mechanism,
        SaslMechanism::ScramSha512
    );
    assert_eq!(kafka.topic, KAFKA_TOPIC_DEFAULT);
    assert_eq!(kafka.topic, "{prefix}.{schema}.{table}");
    assert_eq!(kafka.markers_topic, None);
}

#[test]
fn a_kafka_sink_writing_avro_resolves_its_registry() {
    // JSON by default; Avro with a registry, basic credentials, the topic subject strategy.
    let yaml = kafka_yaml(
        "encoding: avro",
        "{ url: \"https://registry:8081\", user: sr, password: \"${SR}\" }",
    );
    assert!(yaml.contains("encoding: avro"), "{yaml}");
    let loaded = load_str(&yaml, &env(&[("PW", "pw"), ("SR", "sr-secret")]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"));
    assert!(loaded.warnings.is_empty(), "{:#?}", loaded.warnings);
    let kafka = loaded.config.pipelines["orders"]
        .sink
        .kafka
        .clone()
        .unwrap();
    assert_eq!(kafka.encoding, KafkaEncoding::Avro);
    let registry = kafka.schema_registry.unwrap();
    assert_eq!(registry.url, "https://registry:8081");
    assert_eq!(registry.subject_strategy, SubjectStrategy::Topic);
    let credentials = registry.credentials.unwrap();
    assert_eq!(credentials.user(), "sr");
    assert_eq!(credentials.password().expose(), "sr-secret");
    assert_eq!(registry.tls, KafkaTls::default());
}

#[test]
fn a_mysql_server_id_and_heartbeat_resolve() {
    let mysql = |extra: &str| {
        MINIMAL
            .replace(
                "host: db.example.com",
                "type: mysql\n      host: db.example.com",
            )
            .replace(
                "      postgres: { publication: orders_pub, slot: orders_slot }\n",
                &format!("      mysql: {{ {extra} }}\n"),
            )
            .replace("include: [public.orders]", "include: [orders]")
    };
    let resolve = |yaml: String| {
        let loaded =
            load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_or_else(|r| panic!("{r:#?}"));
        loaded.config.pipelines["orders"]
            .source
            .mysql
            .clone()
            .unwrap()
    };
    let derived = resolve(mysql(""));
    assert_eq!(derived.server_id, derived_server_id("orders"));
    assert_eq!(derived.heartbeat, Duration::from_secs(60));
    let set = resolve(mysql("server_id: 42, heartbeat: 5s"));
    assert_eq!(set.server_id, 42);
    assert_eq!(set.heartbeat, Duration::from_secs(5));
}

/// `globals.sink.delta.merge_concurrency` (§6.9) is `off`, a number or `auto`; anything else is
/// no value of it, and names the three.
#[test]
fn merge_concurrency_is_off_a_number_or_auto() {
    let with = |v: &str| {
        MINIMAL.replace(
            "state: { bucket: app-state }",
            &format!(
                "state: {{ bucket: app-state }}\n  sink: {{ delta: {{ merge_concurrency: {v} }} }}"
            ),
        )
    };
    for (written, read) in [
        ("off", MergeConcurrency::Off),
        ("1", MergeConcurrency::Count(1)),
        ("4", MergeConcurrency::Count(4)),
        ("auto", MergeConcurrency::Auto),
    ] {
        let loaded = load_str(&with(written), &env(&[("PW", "pw")]), &fp_key())
            .unwrap_or_else(|r| panic!("{written}: {r:#?}"));
        assert_eq!(
            loaded.config.globals.sink.delta.merge_concurrency, read,
            "{written}"
        );
    }
    for written in ["Auto", "false", "-1", "two", "1.5"] {
        let report = load_str(&with(written), &env(&[("PW", "pw")]), &fp_key()).unwrap_err();
        let d = report
            .iter()
            .find(|d| d.path == "globals.sink.delta.merge_concurrency")
            .unwrap_or_else(|| panic!("{written}: {report:#?}"));
        assert!(
            d.message.contains("off, auto or a number of MERGEs"),
            "{written}: {}",
            d.message
        );
    }
}

/// A node's MERGE limit is Delta's (§6.9): `globals.sink.merge_concurrency`, beside `delta`, is no
/// key.
#[test]
fn the_merge_limit_is_under_delta() {
    let yaml = MINIMAL.replace(
        "state: { bucket: app-state }",
        "state: { bucket: app-state }\n  sink: { merge_concurrency: 2 }",
    );
    let report = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_err();
    assert!(
        report.iter().any(|d| d.rule == "PARSE"
            && d.message.contains("unknown field `merge_concurrency`")
            && d.message.contains("delta")),
        "{report:#?}"
    );
}

#[test]
fn a_merge_memory_limit_resolves_to_bytes() {
    let yaml = MINIMAL.replace("delta: {}", "delta: { merge_memory_limit: 256MiB }");
    assert!(yaml.contains("merge_memory_limit"), "{yaml}");
    let loaded =
        load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_or_else(|r| panic!("{r:#?}"));
    let delta = loaded.config.pipelines["orders"]
        .sink
        .delta
        .clone()
        .unwrap();
    assert_eq!(delta.merge_memory_limit, Some(256 << 20));
}

#[test]
fn structural_pass_stops_before_env_and_files() {
    let yaml = MINIMAL
        .replace(
            "host: db.example.com",
            "host: db.example.com\n      port: abc",
        )
        .replace(
            "user: cdc\n      password: ${PW}",
            "credentials_file: /nonexistent/creds.json",
        );
    let report = load_str(&yaml, &env(&[]), &fp_key()).unwrap_err();
    let rules: Vec<_> = report.errors.iter().map(|d| d.rule.as_str()).collect();
    assert_eq!(rules, ["TYPE"], "{report:#?}");
    assert_eq!(report.errors[0].path, "pipelines.orders.source.port");
    assert_eq!(report.errors[0].loc.unwrap().line, 10);
}

#[test]
fn unset_variable_is_v063_at_its_path() {
    let report = load_str(MINIMAL, &env(&[]), &fp_key()).unwrap_err();
    let e = &report.errors[0];
    assert_eq!(
        (e.rule.as_str(), e.path.as_str()),
        ("V-063", "pipelines.orders.source.password")
    );
    assert_eq!(e.message, "environment variable PW is not set");
}

#[test]
fn template_in_a_union_discriminator_resolves_in_phase_2() {
    let yaml = MINIMAL
        .replace(
            "host: db.example.com",
            "type: ${SRC}\n      host: db.example.com",
        )
        .replace(
            "postgres: { publication: orders_pub, slot: orders_slot }",
            "mysql: {}",
        )
        .replace("[public.orders]", "[orders]");
    let cfg = load_str(&yaml, &env(&[("PW", "pw"), ("SRC", "mysql")]), &fp_key())
        .unwrap()
        .config;
    assert_eq!(cfg.pipelines["orders"].source.kind, SourceType::Mysql);
    assert_eq!(cfg.pipelines["orders"].source.port, 3306);
}

#[test]
fn bad_credentials_file_is_v067() {
    let files = Files::new();
    let path = files.write("creds.json", r#"{"user": "cdc"}"#);
    let yaml = MINIMAL.replace(
        "user: cdc\n      password: ${PW}",
        &format!("credentials_file: {}", path.display()),
    );
    let report = load_str(&yaml, &env(&[]), &fp_key()).unwrap_err();
    assert_eq!(report.errors[0].rule, "V-067");
    assert_eq!(
        report.errors[0].path,
        "pipelines.orders.source.credentials_file"
    );
}

#[test]
fn bad_pem_is_v068() {
    let files = Files::new();
    let key = files.write("key.pem", support::key());
    let yaml = MINIMAL.replace(
        "globals:\n  state: { bucket: app-state }",
        &format!(
            "globals:\n  state: {{ bucket: app-state }}\n  api:\n    tls: {{ enabled: true, cert: {k}, key: {k} }}",
            k = key.display()
        ),
    );
    let report = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_err();
    let e = &report.errors[0];
    assert_eq!(
        (e.rule.as_str(), e.path.as_str()),
        ("V-068", "globals.api.tls.cert")
    );
    assert!(e.message.contains("no certificate"), "{}", e.message);
}

// FU-B (config §11 Phase 2): a file reference is read only when the setting that uses it is in
// effect; an unused one is never read and cannot fail the load.

#[test]
fn unused_api_credentials_file_is_not_read() {
    let yaml = MINIMAL.replace(
        "globals:\n  state: { bucket: app-state }",
        "globals:\n  state: { bucket: app-state }\n  api:\n    auth: none\n    credentials_file: /nonexistent/x.json",
    );
    let loaded =
        load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_or_else(|r| panic!("{r:#?}"));
    assert!(loaded.warnings.is_empty(), "{:#?}", loaded.warnings);
}

#[test]
fn unused_api_tls_material_is_not_read() {
    let yaml = MINIMAL.replace(
        "globals:\n  state: { bucket: app-state }",
        "globals:\n  state: { bucket: app-state }\n  api:\n    tls: { enabled: false, cert: /nonexistent/cert.pem, key: /nonexistent/key.pem }",
    );
    let loaded =
        load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_or_else(|r| panic!("{r:#?}"));
    assert!(loaded.warnings.is_empty(), "{:#?}", loaded.warnings);
}

#[test]
fn unused_ssl_ca_is_not_read_when_ssl_mode_is_disable() {
    let yaml = MINIMAL.replace(
        "postgres: { publication: orders_pub, slot: orders_slot }",
        "postgres: { publication: orders_pub, slot: orders_slot }\n      ssl_mode: disable\n      ssl_ca: /nonexistent/ca.pem",
    );
    let loaded =
        load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_or_else(|r| panic!("{r:#?}"));
    assert!(loaded.warnings.is_empty(), "{:#?}", loaded.warnings);
}

// G4: "not in effect" only skips the file read (or PEM parse) and the value built from it —
// `${VAR}` substitution still runs on every leaf, so an unset variable is still V-063 even when
// the field it names isn't in effect.

#[test]
fn unused_api_password_still_substitutes_and_reports_v063() {
    let yaml = MINIMAL.replace(
        "globals:\n  state: { bucket: app-state }",
        "globals:\n  state: { bucket: app-state }\n  api:\n    auth: none\n    password: \"${UNSET}\"",
    );
    let report = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_err();
    let e = report
        .errors
        .iter()
        .find(|d| d.rule == "V-063")
        .unwrap_or_else(|| panic!("no V-063 diagnostic: {report:#?}"));
    assert!(e.path.ends_with("api.password"), "{}", e.path);
}

#[test]
fn unused_ssl_ca_still_substitutes_and_reports_v063_when_ssl_mode_is_disable() {
    let yaml = MINIMAL.replace(
        "postgres: { publication: orders_pub, slot: orders_slot }",
        "postgres: { publication: orders_pub, slot: orders_slot }\n      ssl_mode: disable\n      ssl_ca: \"${UNSET}\"",
    );
    let report = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_err();
    let e = report
        .errors
        .iter()
        .find(|d| d.rule == "V-063")
        .unwrap_or_else(|| panic!("no V-063 diagnostic: {report:#?}"));
    assert!(e.path.ends_with("source.ssl_ca"), "{}", e.path);
}

// Contrast: the same `credentials_file` under `auth: basic` is in effect, and a bad path fails
// the load as before.
#[test]
fn api_credentials_file_is_read_when_auth_is_basic() {
    let yaml = MINIMAL.replace(
        "globals:\n  state: { bucket: app-state }",
        "globals:\n  state: { bucket: app-state }\n  api:\n    auth: basic\n    credentials_file: /nonexistent/x.json",
    );
    let report = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_err();
    assert_eq!(report.errors[0].rule, "V-067");
}

// F1: a diagnostic never prints a file-reference field's resolved value, whether that value came
// from the environment or is literal text that only looks like something else (config §13.9).

#[test]
fn inline_key_with_leading_whitespace_is_accepted() {
    let yaml = MINIMAL.replace(
        "postgres: { publication: orders_pub, slot: orders_slot }",
        "postgres: { publication: orders_pub, slot: orders_slot }\n      ssl_key: \"${KEY}\"",
    );
    let leading = format!("\n{}", support::key());
    let cfg = load_str(&yaml, &env(&[("PW", "pw"), ("KEY", &leading)]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"))
        .config;
    assert!(matches!(
        cfg.pipelines["orders"]
            .source
            .ssl_key
            .as_ref()
            .unwrap()
            .origin,
        Origin::Inline
    ));
}

#[test]
fn credentials_file_that_looks_like_json_is_never_shown() {
    let yaml = MINIMAL.replace(
        "user: cdc\n      password: ${PW}",
        r#"credentials_file: '{"user":"u","password":"hunter2"}'"#,
    );
    let report = load_str(&yaml, &env(&[]), &fp_key()).unwrap_err();
    let e = &report.errors[0];
    assert_eq!(e.rule, "V-067");
    assert!(!e.message.contains("hunter2"), "{}", e.message);
    assert!(!report.to_json().to_string().contains("hunter2"));
}

#[test]
fn env_resolved_ssl_key_path_is_never_shown() {
    let yaml = MINIMAL.replace(
        "postgres: { publication: orders_pub, slot: orders_slot }",
        "postgres: { publication: orders_pub, slot: orders_slot }\n      ssl_key: \"${KEY}\"",
    );
    let report = load_str(
        &yaml,
        &env(&[("PW", "pw"), ("KEY", "c2VjcmV0LWtleS1tYXRlcmlhbA==")]),
        &fp_key(),
    )
    .unwrap_err();
    let e = &report.errors[0];
    assert_eq!(
        (e.rule.as_str(), e.path.as_str()),
        ("V-068", "pipelines.orders.source.ssl_key")
    );
    assert!(
        !e.message.contains("c2VjcmV0LWtleS1tYXRlcmlhbA=="),
        "{}",
        e.message
    );
    assert!(e.message.contains("${KEY}"), "{}", e.message);
    assert!(
        !report
            .to_json()
            .to_string()
            .contains("c2VjcmV0LWtleS1tYXRlcmlhbA==")
    );
}

#[test]
fn env_resolved_token_file_path_is_never_shown() {
    let yaml = with_catalog("rest: { url: \"https://c\", auth: bearer, token_file: \"${TOK}\" }");
    let report = load_str(
        &yaml,
        &env(&[("PW", "pw"), ("TOK", "tok-abc123-secret")]),
        &fp_key(),
    )
    .unwrap_err();
    let e = &report.errors[0];
    assert_eq!(
        (e.rule.as_str(), e.path.as_str()),
        (
            "V-071",
            "pipelines.orders.sink.iceberg.catalog.rest.token_file"
        )
    );
    assert!(!e.message.contains("tok-abc123-secret"), "{}", e.message);
    assert!(!report.to_json().to_string().contains("tok-abc123-secret"));
}

// F2: a value obtained by `${VAR}` substitution is never printed in a validation message either,
// whether the coercion failure comes from the generic value path (TYPE, a config enum) or from a
// rule that builds its own message from the resolved text (V-055).

#[test]
fn env_resolved_port_hides_the_value_in_a_type_error() {
    let yaml = MINIMAL.replace(
        "host: db.example.com",
        "host: db.example.com\n      port: \"${SECRET}\"",
    );
    let report = load_str(
        &yaml,
        &env(&[("PW", "pw"), ("SECRET", "s3cr3t-value-123")]),
        &fp_key(),
    )
    .unwrap_err();
    let e = &report.errors[0];
    assert_eq!(e.rule, "TYPE");
    assert!(!e.message.contains("s3cr3t-value-123"), "{}", e.message);
    assert!(e.message.contains("${SECRET}"), "{}", e.message);
    assert!(!report.to_json().to_string().contains("s3cr3t-value-123"));
}

#[test]
fn env_resolved_pipeline_id_hides_the_value_in_v055() {
    // Unlike the crate's usual `s3cr3t-value-123`, this needs an uppercase letter: that value
    // happens to be a syntactically valid pipeline id (lower-case letters, digits, `_`/`-`), so it
    // would not trigger V-055's format check at all.
    let yaml = MINIMAL.replace("id: orders", "id: \"${SECRET}\"");
    let report = load_str(
        &yaml,
        &env(&[("PW", "pw"), ("SECRET", "S3CR3T-VALUE-123")]),
        &fp_key(),
    )
    .unwrap_err();
    let e = report
        .errors
        .iter()
        .find(|d| d.rule == "V-055")
        .unwrap_or_else(|| panic!("no V-055 diagnostic: {report:#?}"));
    assert!(!e.message.contains("S3CR3T-VALUE-123"), "{}", e.message);
    assert!(e.message.contains("${SECRET}"), "{}", e.message);
    assert!(!report.to_json().to_string().contains("S3CR3T-VALUE-123"));
}

#[test]
fn env_resolved_enum_hides_the_value_in_its_rule() {
    let yaml = MINIMAL.replace(
        "include: [public.orders]",
        "include: [public.orders]\n      snapshots: { mode: \"${SECRET}\" }",
    );
    let report = load_str(
        &yaml,
        &env(&[("PW", "pw"), ("SECRET", "s3cr3t-value-123")]),
        &fp_key(),
    )
    .unwrap_err();
    let e = report
        .errors
        .iter()
        .find(|d| d.rule == "V-022")
        .unwrap_or_else(|| panic!("no V-022 diagnostic: {report:#?}"));
    assert!(!e.message.contains("s3cr3t-value-123"), "{}", e.message);
    assert!(e.message.contains("${SECRET}"), "{}", e.message);
    assert!(!report.to_json().to_string().contains("s3cr3t-value-123"));
}

// F3b: a rule that coerces a value successfully and then fails its own range/consistency check
// builds its message from the *parsed* value, which bypasses `value_with`'s F2 rewrite. `shown_value`
// (next to `Ctx::shown`) closes that: the message names the templated leaf's own `${VAR}` text
// instead of the value that came out of it.

#[test]
fn env_resolved_range_check_hides_the_value_in_v026() {
    let yaml = MINIMAL.replace(
        "state: { bucket: app-state }",
        "state: { bucket: app-state }\n  cluster: { tokens: \"${SECRET}\" }",
    );
    let report =
        load_str(&yaml, &env(&[("PW", "pw"), ("SECRET", "99999")]), &fp_key()).unwrap_err();
    let e = report
        .errors
        .iter()
        .find(|d| d.rule == "V-026")
        .unwrap_or_else(|| panic!("no V-026 diagnostic: {report:#?}"));
    assert!(!e.message.contains("99999"), "{}", e.message);
    assert!(e.message.contains("${SECRET}"), "{}", e.message);
    assert!(!report.to_json().to_string().contains("99999"));
}

#[test]
fn env_resolved_at_least_check_hides_the_value_in_v074() {
    let yaml = MINIMAL.replace(
        "state: { bucket: app-state }",
        "state: { bucket: app-state }\n  cluster: { max_concurrent_handoffs: \"${SECRET}\" }",
    );
    let report = load_str(&yaml, &env(&[("PW", "pw"), ("SECRET", "0")]), &fp_key()).unwrap_err();
    let e = report
        .errors
        .iter()
        .find(|d| d.rule == "V-074")
        .unwrap_or_else(|| panic!("no V-074 diagnostic: {report:#?}"));
    assert!(!e.message.contains("got 0"), "{}", e.message);
    assert!(!e.message.contains(" 0"), "{}", e.message);
    assert!(e.message.contains("${SECRET}"), "{}", e.message);
    assert!(!report.to_json().to_string().contains("\"0\""));
}

#[test]
fn env_resolved_lease_renewal_interval_hides_the_value_in_v073() {
    let yaml = MINIMAL.replace(
        "state: { bucket: app-state }",
        "state: { bucket: app-state }\n  cluster: { lease_renewal_interval: \"${SECRET}\" }",
    );
    // Default lease_duration is 15s, so anything above 5s (15s / 3) trips V-073.
    let report = load_str(&yaml, &env(&[("PW", "pw"), ("SECRET", "20s")]), &fp_key()).unwrap_err();
    let e = report
        .errors
        .iter()
        .find(|d| d.rule == "V-073")
        .unwrap_or_else(|| panic!("no V-073 diagnostic: {report:#?}"));
    assert!(!e.message.contains("20s"), "{}", e.message);
    assert!(e.message.contains("${SECRET}"), "{}", e.message);
    assert!(!report.to_json().to_string().contains("20s"));

    // G6: a templated `lease_duration` must not leak through the computed bound either — printing
    // `lease_duration / 3` as a duration would let dividing by 3 recover the env value.
    let yaml = MINIMAL.replace(
        "state: { bucket: app-state }",
        "state: { bucket: app-state }\n  cluster: { lease_duration: \"${DUR}\" }",
    );
    // Default lease_renewal_interval is 5s; lease_duration 9s / 3 = 3s, so 5s trips V-073.
    let report = load_str(&yaml, &env(&[("PW", "pw"), ("DUR", "9s")]), &fp_key()).unwrap_err();
    let e = report
        .errors
        .iter()
        .find(|d| d.rule == "V-073")
        .unwrap_or_else(|| panic!("no V-073 diagnostic: {report:#?}"));
    assert!(!e.message.contains("9s"), "{}", e.message);
    assert!(!e.message.contains("3s"), "{}", e.message);
    assert!(e.message.contains("lease_duration / 3"), "{}", e.message);
    assert!(!report.to_json().to_string().contains("9s"));
}

#[test]
fn env_resolved_duplicate_slot_hides_the_value_in_v058() {
    let yaml = r#"
config_version: 1
globals:
  state: { bucket: app-state }
pipelines:
  orders:
    id: orders
    source:
      host: db.example.com
      db: shop
      user: cdc
      password: ${PW}
      postgres: { publication: orders_pub, slot: "${S}" }
    tables:
      include: [public.orders]
    sink:
      type: delta
      bucket: lake
      delta: {}
  orders2:
    id: orders2
    source:
      host: db.example.com
      db: shop
      user: cdc
      password: ${PW}
      postgres: { publication: orders2_pub, slot: "${S}" }
    tables:
      include: [public.orders]
    sink:
      type: delta
      bucket: lake
      delta: {}
"#;
    let report = load_str(yaml, &env(&[("PW", "pw"), ("S", "dup_slot_x")]), &fp_key()).unwrap_err();
    let hits: Vec<_> = report.errors.iter().filter(|d| d.rule == "V-058").collect();
    assert_eq!(hits.len(), 2, "{report:#?}");
    for e in &hits {
        assert!(!e.message.contains("dup_slot_x"), "{}", e.message);
        assert!(e.message.contains("${S}"), "{}", e.message);
    }
    assert!(!report.to_json().to_string().contains("dup_slot_x"));
}

// F3: `null` on `tables.include`/`exclude` clears an inherited list instead of falling back to it
// (end to end; the merge-level behavior is covered in `tests/merge.rs`).

#[test]
fn explicit_null_exclude_resolves_to_an_empty_list() {
    let yaml = MINIMAL
        .replace(
            "pipelines:",
            "defaults:\n  tables: { exclude: [public.tmp_x] }\npipelines:",
        )
        .replace(
            "include: [public.orders]",
            "include: [public.orders]\n      exclude: null",
        );
    let cfg = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"))
        .config;
    assert!(cfg.pipelines["orders"].tables.exclude.is_empty());
}

#[test]
fn explicit_null_include_fails_v007() {
    let yaml = MINIMAL
        .replace(
            "pipelines:",
            "defaults:\n  tables: { include: [public.orders] }\npipelines:",
        )
        .replace("include: [public.orders]\n", "include: null\n");
    let report = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_err();
    assert!(
        report.errors.iter().any(|d| d.rule == "V-007"),
        "{report:#?}"
    );
}

const ICEBERG_SINK: &str = "sink:
      type: iceberg
      bucket: lake
      iceberg:
        catalog:
          ";

fn with_catalog(catalog: &str) -> String {
    MINIMAL.replace(
        "sink:\n      type: delta\n      bucket: lake\n      delta: {}",
        &format!("{ICEBERG_SINK}{catalog}"),
    )
}

#[test]
fn empty_token_file_is_v071() {
    let files = Files::new();
    let token = files.write("token", "\n");
    let yaml = with_catalog(&format!(
        "rest: {{ url: \"https://c\", auth: bearer, token_file: {} }}",
        token.display()
    ));
    let report = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_err();
    let e = &report.errors[0];
    assert_eq!(
        (e.rule.as_str(), e.path.as_str()),
        (
            "V-071",
            "pipelines.orders.sink.iceberg.catalog.rest.token_file"
        )
    );
}

#[test]
fn explicit_state_location_takes_the_defaults_prefix_as_parent() {
    let yaml = MINIMAL.replace(
        "pipelines:",
        "defaults:\n  state: { bucket: state-bucket, prefix: parent }\npipelines:",
    );
    let cfg = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key())
        .unwrap()
        .config;
    assert_eq!(
        cfg.pipelines["orders"].state,
        StateLocation::Explicit {
            bucket: "state-bucket".into(),
            parent_prefix: Some("parent".into()),
            prefix: "orders".into(),
        }
    );
}

#[test]
fn secrets_never_print() {
    let cfg = load_str(MINIMAL, &env(&[("PW", "s3cr3t-pw")]), &fp_key())
        .unwrap()
        .config;
    assert!(!format!("{cfg:?}").contains("s3cr3t-pw"));
    assert!(!serde_json::to_string(&cfg).unwrap().contains("s3cr3t-pw"));
}

#[test]
fn unreadable_config_file_is_a_parse_error() {
    let report = load_file(
        std::path::Path::new("/nonexistent/data-avalanche.yaml"),
        &env(&[]),
        &fp_key(),
    )
    .unwrap_err();
    assert_eq!(report.errors[0].rule, "PARSE");
    assert!(
        report.errors[0]
            .message
            .starts_with("cannot read config file")
    );
}

/// DA-OBS-7: `globals.tracing.headers` resolve as secrets: the value is the variable's, and the
/// resolved config shows it only as a fingerprint.
#[test]
fn tracing_headers_resolve_as_secrets() {
    let yaml = MINIMAL.replace(
        "globals:\n  state: { bucket: app-state }",
        "globals:\n  state: { bucket: app-state }\n  tracing:\n    otlp_endpoint: https://otel:4318\n    headers: { authorization: \"Bearer ${OTLP_TOKEN}\" }",
    );
    let cfg = load_str(
        &yaml,
        &env(&[("PW", "pw"), ("OTLP_TOKEN", "t0k")]),
        &fp_key(),
    )
    .unwrap_or_else(|r| panic!("{r:#?}"))
    .config;
    let headers = &cfg.globals.tracing.headers;
    assert_eq!(headers["authorization"].expose(), "Bearer t0k");
    let shown = serde_json::to_string(&cfg.globals.tracing).unwrap();
    assert!(
        !shown.contains("t0k") && shown.contains("blake3:"),
        "{shown}"
    );
}

// FU-C (config §11 Phase 2): an optional value that resolves to empty is absent, so its default
// applies — for a tri-state field, the default, not `null`.

#[test]
fn empty_optional_otlp_endpoint_is_absent() {
    let yaml = MINIMAL.replace(
        "globals:\n  state: { bucket: app-state }",
        "globals:\n  state: { bucket: app-state }\n  tracing: { otlp_endpoint: \"${OTLP:-}\" }",
    );
    let cfg = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"))
        .config;
    assert_eq!(
        cfg.globals.tracing,
        Tracing {
            otlp_endpoint: None,
            sample_ratio: 0.0,
            headers: Default::default(),
        },
        "an otlp_endpoint that resolves empty is absent, exactly as if it were never written"
    );
}

#[test]
fn empty_optional_ssl_mode_falls_back_through_defaults() {
    let yaml = MINIMAL
        .replace(
            "pipelines:",
            "defaults:\n  source: { ssl_mode: disable }\npipelines:",
        )
        .replace(
            "postgres: { publication: orders_pub, slot: orders_slot }",
            "postgres: { publication: orders_pub, slot: orders_slot }\n      ssl_mode: \"${M:-}\"",
        );
    let cfg = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"))
        .config;
    assert_eq!(
        cfg.pipelines["orders"].source.ssl_mode,
        SslMode::Disable,
        "the pipeline's own ssl_mode resolves empty, so it's absent and defaults.source.ssl_mode applies"
    );
}

#[test]
fn empty_optional_tri_state_flush_seconds_falls_back_to_the_default_not_disabled() {
    let yaml = MINIMAL.replace(
        "delta: {}",
        "delta: {}\n      flush: { seconds: \"${S:-}\" }",
    );
    let cfg = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"))
        .config;
    assert_eq!(
        cfg.pipelines["orders"].sink.flush.seconds,
        Some(30),
        "an empty tri-state value is absent (apply the default), not null (disabled)"
    );
}

// §11 Phase 2 exception: a `prefix` field that resolves to `""` keeps the empty prefix — the
// bucket root (§10) — rather than being treated as absent, unlike every other optional leaf above.

#[test]
fn absent_sink_prefix_is_still_the_pipeline_id() {
    let cfg = load_str(MINIMAL, &env(&[("PW", "pw")]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"))
        .config;
    assert_eq!(
        cfg.pipelines["orders"].sink.prefix, "orders",
        "an absent sink.prefix still defaults to the pipeline id"
    );
}

#[test]
fn explicit_empty_sink_prefix_is_the_bucket_root_not_the_pipeline_id() {
    let yaml = MINIMAL.replace(
        "sink:\n      type: delta\n      bucket: lake\n      delta: {}",
        "sink:\n      type: delta\n      bucket: lake\n      prefix: \"\"\n      delta: {}",
    );
    let cfg = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"))
        .config;
    assert_eq!(
        cfg.pipelines["orders"].sink.prefix, "",
        "a sink.prefix that resolves to \"\" keeps the empty prefix (the bucket root), not the pipeline id"
    );
}

#[test]
fn explicit_empty_sink_prefix_overrides_a_defaults_prefix() {
    let yaml = MINIMAL
        .replace(
            "pipelines:",
            "defaults:\n  sink: { prefix: shared }\npipelines:",
        )
        .replace(
            "sink:\n      type: delta\n      bucket: lake\n      delta: {}",
            "sink:\n      type: delta\n      bucket: lake\n      prefix: \"\"\n      delta: {}",
        );
    let cfg = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"))
        .config;
    assert_eq!(
        cfg.pipelines["orders"].sink.prefix, "",
        "the pipeline's own empty prefix wins over defaults.sink.prefix, same as any other explicit value"
    );
}

#[test]
fn sink_prefix_from_an_unset_env_var_default_is_the_bucket_root() {
    let yaml = MINIMAL.replace(
        "sink:\n      type: delta\n      bucket: lake\n      delta: {}",
        "sink:\n      type: delta\n      bucket: lake\n      prefix: \"${P:-}\"\n      delta: {}",
    );
    let cfg = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"))
        .config;
    assert_eq!(
        cfg.pipelines["orders"].sink.prefix, "",
        "a prefix templated to an unset variable with an empty default resolves to \"\", still the bucket root"
    );
}

// FU-C (config §8.6): `defaults` is validated on its own, at its own path, before any pipeline
// merges it in — and reported once even when several pipelines would otherwise duplicate it.

#[test]
fn invalid_defaults_value_rejects_the_config_even_with_no_pipelines() {
    let yaml = r#"
config_version: 1
globals:
  state: { bucket: app-state }
defaults:
  sink: { flush: { rows: abc } }
pipelines: {}
"#;
    let report = load_str(yaml, &env(&[]), &fp_key()).unwrap_err();
    assert_eq!(report.errors.len(), 1, "{report:#?}");
    let e = &report.errors[0];
    assert_eq!(e.rule, "TYPE");
    assert_eq!(e.path, "defaults.sink.flush.rows");
    assert_eq!(e.locus, Locus::Config);
}

#[test]
fn invalid_defaults_value_is_reported_once_however_many_pipelines_inherit_it() {
    let yaml = r#"
config_version: 1
globals:
  state: { bucket: app-state }
defaults:
  sink: { flush: { rows: abc } }
pipelines:
  orders:
    id: orders
    source:
      host: db.example.com
      db: shop
      user: cdc
      password: ${PW}
      postgres: { publication: orders_pub, slot: orders_slot }
    tables:
      include: [public.orders]
    sink:
      type: delta
      bucket: lake
      delta: {}
  clicks:
    id: clicks
    source:
      host: db.example.com
      db: shop
      user: cdc
      password: ${PW}
      postgres: { publication: clicks_pub, slot: clicks_slot }
    tables:
      include: [public.clicks]
    sink:
      type: delta
      bucket: lake
      delta: {}
"#;
    let report = load_str(yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_err();
    let hits: Vec<_> = report
        .errors
        .iter()
        .filter(|d| d.rule == "TYPE" && d.path.contains("flush.rows"))
        .collect();
    assert_eq!(hits.len(), 1, "{report:#?}");
    assert_eq!(hits[0].path, "defaults.sink.flush.rows");
    assert_eq!(hits[0].locus, Locus::Config);
}

#[test]
fn invalid_enum_in_defaults_is_v020_at_its_defaults_path() {
    let yaml = MINIMAL.replace(
        "pipelines:",
        "defaults:\n  source: { ssl_mode: nope }\npipelines:",
    );
    let report = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_err();
    let hits: Vec<_> = report.errors.iter().filter(|d| d.rule == "V-020").collect();
    assert_eq!(hits.len(), 1, "{report:#?}");
    assert_eq!(hits[0].path, "defaults.source.ssl_mode");
    assert_eq!(hits[0].locus, Locus::Config);
}

// Fix round 1, item 4: a literal (non-templated) invalid `defaults` value is reported exactly
// once, however many pipelines inherit it. Literal text coerces the same way regardless of the
// environment, so it's already caught in the structural pass (Phase 1) — `dedupe_defaults` runs
// there too, before the early return, not only on the resolving-pass report.
#[test]
fn literal_invalid_defaults_value_is_reported_once_with_two_pipelines() {
    let yaml = r#"
config_version: 1
globals:
  state: { bucket: app-state }
defaults:
  source: { ssl_mode: nope }
pipelines:
  orders:
    id: orders
    source:
      host: db.example.com
      db: shop
      user: cdc
      password: ${PW}
      postgres: { publication: orders_pub, slot: orders_slot }
    tables:
      include: [public.orders]
    sink:
      type: delta
      bucket: lake
      delta: {}
  clicks:
    id: clicks
    source:
      host: db.example.com
      db: shop
      user: cdc
      password: ${PW}
      postgres: { publication: clicks_pub, slot: clicks_slot }
    tables:
      include: [public.clicks]
    sink:
      type: delta
      bucket: lake
      delta: {}
"#;
    let report = load_str(yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_err();
    let hits: Vec<_> = report.errors.iter().filter(|d| d.rule == "V-020").collect();
    assert_eq!(hits.len(), 1, "{report:#?}");
    assert_eq!(hits[0].path, "defaults.source.ssl_mode");
    assert_eq!(hits[0].locus, Locus::Config);
}

// G8: a *templated* invalid `defaults` value is unknown in Phase 1 (structural) and only fails to
// coerce once Phase 2 resolves it, so this pins `dedupe_defaults` on the resolving-pass report
// specifically (`load_str`'s second call) — the literal case above only ever exercises the
// structural-pass one. G3 also applies: the invalid resolved value must not leak into a message.
#[test]
fn templated_invalid_defaults_value_is_reported_once_and_hides_the_value() {
    let yaml = r#"
config_version: 1
globals:
  state: { bucket: app-state }
defaults:
  source: { ssl_mode: "${MODE}" }
pipelines:
  orders:
    id: orders
    source:
      host: db.example.com
      db: shop
      user: cdc
      password: ${PW}
      postgres: { publication: orders_pub, slot: orders_slot }
    tables:
      include: [public.orders]
    sink:
      type: delta
      bucket: lake
      delta: {}
  clicks:
    id: clicks
    source:
      host: db.example.com
      db: shop
      user: cdc
      password: ${PW}
      postgres: { publication: clicks_pub, slot: clicks_slot }
    tables:
      include: [public.clicks]
    sink:
      type: delta
      bucket: lake
      delta: {}
"#;
    let report = load_str(yaml, &env(&[("PW", "pw"), ("MODE", "nope")]), &fp_key()).unwrap_err();
    let hits: Vec<_> = report.errors.iter().filter(|d| d.rule == "V-020").collect();
    assert_eq!(hits.len(), 1, "{report:#?}");
    assert_eq!(hits[0].path, "defaults.source.ssl_mode");
    assert_eq!(hits[0].locus, Locus::Config);
    assert!(!hits[0].message.contains("nope"), "{}", hits[0].message);
    assert!(!report.to_json().to_string().contains("nope"));
}

/// A posted body's pipeline id is taken as written (DA-API-19): a `${VAR}` in it is refused, and
/// the variable's value, or a number derived from it, is never shown.
#[test]
fn a_posted_templated_id_is_refused_without_its_value() {
    let yaml = MINIMAL.replace("id: orders", "id: ${PIPE_ID}");
    let vars = env(&[("PW", "pw"), ("PIPE_ID", "sekret-value-1")]);

    let report = load_posted_str(&yaml, &vars, &fp_key()).unwrap_err();
    let e = report
        .errors
        .iter()
        .find(|d| d.rule == "V-055" && d.path == "pipelines.orders.id")
        .unwrap_or_else(|| panic!("no V-055 at pipelines.orders.id: {report:#?}"));
    assert!(e.message.contains("${PIPE_ID}"), "{}", e.message);
    assert_eq!(report.errors.len(), 1, "{report:#?}");
    assert!(!report.to_json().to_string().contains("sekret-value-1"));
    assert!(!format!("{report:?}").contains("sekret-value-1"));

    // The node's own file path still expands it.
    let loaded = load_str(&yaml, &vars, &fp_key()).unwrap_or_else(|r| panic!("{r:#?}"));
    assert!(loaded.config.pipelines.contains_key("sekret-value-1"));

    // A literal id is not templated.
    load_posted_str(MINIMAL, &vars, &fp_key()).unwrap_or_else(|r| panic!("{r:#?}"));

    // An escaped `$${` is not templated either: it isn't the refusal, it fails V-055's ordinary
    // pattern check on the unescaped text, and the variable is not read.
    let escaped = MINIMAL.replace("id: orders", "id: $${PIPE_ID}");
    let report = load_posted_str(&escaped, &vars, &fp_key()).unwrap_err();
    let shown = format!("{report:?}{}", report.to_json());
    assert!(
        !shown.contains("is not expanded in a posted body"),
        "{shown}"
    );
    assert!(!shown.contains("sekret-value-1"), "{shown}");
    assert!(
        report.errors.iter().any(|d| d.rule == "V-055"),
        "{report:#?}"
    );
}

#[test]
fn a_posted_templated_mysql_id_derives_no_server_id() {
    let yaml = MINIMAL
        .replace("id: orders", "id: ${PIPE_ID}")
        .replace(
            "host: db.example.com",
            "type: mysql\n      host: db.example.com",
        )
        .replace(
            "      postgres: { publication: orders_pub, slot: orders_slot }\n",
            "",
        )
        .replace("include: [public.orders]", "include: [orders]")
        .replace("      delta: {}\n", "")
        // A second pipeline on the same server whose explicit `server_id` is the one derived
        // from the variable's value: a V-120 clash that, if the id were expanded, would print
        // "<number> (derived from the id)".
        + &format!("  other:\n    id: other\n    source:\n      type: mysql\n      host: db.example.com\n      db: shop\n      user: cdc\n      password: ${{PW}}\n      mysql: {{ server_id: {} }}\n    tables:\n      include: [orders]\n    sink:\n      type: delta\n      bucket: lake\n", derived_server_id("sekret-value-1"));
    let vars = env(&[("PW", "pw"), ("PIPE_ID", "sekret-value-1")]);
    let report = load_posted_str(&yaml, &vars, &fp_key()).unwrap_err();
    let shown = format!("{report:?}{}", report.to_json());
    assert!(
        !shown.contains(&derived_server_id("sekret-value-1").to_string()),
        "{shown}"
    );
    assert!(!shown.contains("derived"), "{shown}");
    assert!(!shown.contains("sekret-value-1"), "{shown}");
}

#[test]
fn console_urls_are_stored_trimmed() {
    let yaml = MINIMAL.replace(
        "globals:\n  state: { bucket: app-state }",
        "globals:\n  state: { bucket: app-state }\n  console:\n    enabled: true\n    public_url: \" https://cdc.example.com \"\n    prometheus:\n      url: \" http://prom:9090 \"",
    );
    let cfg = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"))
        .config;
    let c = &cfg.globals.console;
    assert_eq!(c.public_url.as_deref(), Some("https://cdc.example.com"));
    assert_eq!(
        c.prometheus.as_ref().map(|p| p.url.as_str()),
        Some("http://prom:9090")
    );
}

/// Config §6.3: `advertise_url` is absent unless written, and stored trimmed.
#[test]
fn advertise_url_is_absent_by_default_and_stored_trimmed() {
    let cfg = load_str(MINIMAL, &env(&[("PW", "pw")]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"))
        .config;
    assert_eq!(cfg.globals.api.advertise_url, None);
    let yaml = MINIMAL.replace(
        "globals:\n  state: { bucket: app-state }",
        "globals:\n  state: { bucket: app-state }\n  api:\n    advertise_url: \" https://cdc-0.cdc:8080 \"",
    );
    let cfg = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"))
        .config;
    assert_eq!(
        cfg.globals.api.advertise_url.as_deref(),
        Some("https://cdc-0.cdc:8080")
    );
    // One trailing `/` is dropped too: a later task builds `{advertise_url}{path}`.
    let yaml = MINIMAL.replace(
        "globals:\n  state: { bucket: app-state }",
        "globals:\n  state: { bucket: app-state }\n  api:\n    advertise_url: \"https://cdc-0.cdc:8080/\"",
    );
    let cfg = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key())
        .unwrap_or_else(|r| panic!("{r:#?}"))
        .config;
    assert_eq!(
        cfg.globals.api.advertise_url.as_deref(),
        Some("https://cdc-0.cdc:8080")
    );
}

/// Config §6.8: the console's secrets resolve as secrets (shown by fingerprint), Prometheus takes
/// its bearer token and labels, and the oauth2 sign-in fields keep their defaults.
#[test]
fn console_settings_resolve_with_their_secrets_hidden() {
    let yaml = MINIMAL.replace(
        "globals:\n  state: { bucket: app-state }",
        "globals:\n  state: { bucket: app-state }\n  api:\n    auth: oauth2\n    oauth2: { issuer: https://idp, jwks_url: https://idp/certs, client_id: cdc-console }\n  console:\n    enabled: true\n    session_key: ${KEY}\n    public_url: https://cdc.example.com\n    prometheus:\n      url: https://prom\n      bearer_token: ${PROM}\n      headers: { x-scope-orgid: shop }\n      extra_labels: { cluster: prod-eu }",
    );
    let key = "k".repeat(32);
    let cfg = load_str(
        &yaml,
        &env(&[("PW", "pw"), ("KEY", key.as_str()), ("PROM", "pr0m")]),
        &fp_key(),
    )
    .unwrap_or_else(|r| panic!("{r:#?}"))
    .config;
    let c = &cfg.globals.console;
    assert!(c.enabled);
    assert_eq!(
        c.session_key.as_ref().map(|k| k.expose()),
        Some(key.as_str())
    );
    let p = c.prometheus.as_ref().expect("prometheus");
    assert_eq!(p.url, "https://prom");
    match &p.auth {
        PrometheusAuth::Bearer { token } => assert_eq!(token.expose(), "pr0m"),
        other => panic!("{other:?}"),
    }
    assert_eq!(p.extra_labels["cluster"], "prod-eu");
    assert_eq!(p.timeout, Duration::from_secs(5));
    let o = cfg.globals.api.oauth2.as_ref().expect("oauth2");
    assert_eq!(o.client_id.as_deref(), Some("cdc-console"));
    assert_eq!(o.scopes, ["openid", "profile"]);
    assert_eq!(o.idp_name, None);
    let shown = serde_json::to_string(&cfg.globals.console).unwrap();
    assert!(
        !shown.contains(&key) && !shown.contains("pr0m") && shown.contains("blake3:"),
        "{shown}"
    );
}

/// MINIMAL with a Kafka sink: `encoding` is a line of its settings (`encoding: avro`, or empty)
/// and `registry` the flow-mapping of its `schema_registry`.
fn kafka_yaml(encoding: &str, registry: &str) -> String {
    MINIMAL.replace(
        "      type: delta\n      bucket: lake\n      delta: {}\n",
        &format!("      type: kafka\n      kafka:\n        brokers: [\"k:9092\"]\n        sasl: {{ user: cdc, password: \"${{PW}}\" }}\n        {encoding}\n        schema_registry: {registry}\n    state: {{ bucket: pipeline-state }}\n"),
    )
}

// An unset variable in the registry's url is V-063 under Avro. Under json V-156 refuses the
// block in Phase 1, which ends the load before substitution runs, so V-156 is what is reported.
#[test]
fn a_registry_url_s_unset_variable_is_v063_under_avro() {
    let report = load_str(
        &kafka_yaml("encoding: avro", "{ url: \"${UNSET}\" }"),
        &env(&[("PW", "pw")]),
        &fp_key(),
    )
    .unwrap_err();
    assert!(
        report
            .errors
            .iter()
            .any(|d| d.rule == "V-063" && d.path.ends_with("schema_registry.url")),
        "{report:#?}"
    );
}

#[test]
fn a_registry_under_json_is_refused_before_its_variables_are_read() {
    let report = load_str(
        &kafka_yaml("encoding: json", "{ url: \"${UNSET}\" }"),
        &env(&[("PW", "pw")]),
        &fp_key(),
    )
    .unwrap_err();
    assert!(
        report.errors.iter().any(|d| d.rule == "V-156"),
        "{report:#?}"
    );
}

#[test]
fn an_https_registry_with_an_inline_ca_resolves_it() {
    let yaml = kafka_yaml(
        "encoding: avro",
        "{ url: \"https://registry:8081\", tls: { ca: \"${CA}\" } }",
    );
    let loaded = load_str(
        &yaml,
        &env(&[("PW", "pw"), ("CA", support::cert())]),
        &fp_key(),
    )
    .unwrap_or_else(|r| panic!("{r:#?}"));
    let kafka = loaded.config.pipelines["orders"]
        .sink
        .kafka
        .clone()
        .unwrap();
    let tls = kafka.schema_registry.unwrap().tls;
    assert!(matches!(tls.ca.as_ref().unwrap().origin, Origin::Inline));
    assert!(tls.cert.is_none() && tls.key.is_none());
}

// V-157's two TLS checks are independent: a client certificate without its key under an http://
// url is both errors, not the first only.
#[test]
fn a_registry_s_tls_over_http_and_a_cert_without_its_key_are_both_reported() {
    let yaml = kafka_yaml(
        "encoding: avro",
        "{ url: \"http://registry:8081\", tls: { cert: /etc/registry/cert.pem } }",
    );
    let report = load_str(&yaml, &env(&[("PW", "pw")]), &fp_key()).unwrap_err();
    let v157: Vec<&str> = report
        .errors
        .iter()
        .filter(|d| d.rule == "V-157")
        .map(|d| d.message.as_str())
        .collect();
    assert_eq!(v157.len(), 2, "{report:#?}");
    assert!(
        v157.iter().any(|m| m.contains("only to an https:// url")),
        "{v157:?}"
    );
    assert!(
        v157.iter().any(|m| m.contains("cert and key go together")),
        "{v157:?}"
    );
}

/// An Avro Kafka pipeline with the given `id` line and, when `prefix` isn't empty, a `sink.prefix`.
fn avro_yaml(id: &str, prefix: &str) -> String {
    let mut y = kafka_yaml("encoding: avro", "{ url: \"https://registry:8081\" }")
        .replace("    id: orders\n", &format!("    id: {id}\n"));
    if !prefix.is_empty() {
        y = y.replace(
            "      type: kafka\n",
            &format!("      type: kafka\n      prefix: {prefix}\n"),
        );
    }
    y
}

/// The messages of rule `rule` from loading `yaml` with `vars` (and `PW`); the load's own result
/// is returned beside them, so a "no diagnostic" case can assert the load succeeded.
fn diags(yaml: &str, vars: &[(&str, &str)], rule: &str) -> (bool, Vec<String>) {
    let mut all = vec![("PW", "pw")];
    all.extend_from_slice(vars);
    match load_str(yaml, &env(&all), &fp_key()) {
        Ok(_) => (true, Vec::new()),
        Err(r) => (
            false,
            r.errors
                .iter()
                .filter(|d| d.rule == rule)
                .map(|d| d.message.clone())
                .collect(),
        ),
    }
}

/// Exactly one `rule` message, naming the templated leaf's `${VAR}` text and never `secret`.
fn assert_hidden(
    yaml: &str,
    vars: &[(&str, &str)],
    rule: &str,
    shown: &str,
    secret: &str,
) -> String {
    let (_, errs) = diags(yaml, vars, rule);
    assert_eq!(errs.len(), 1, "{errs:?}");
    assert!(
        errs[0].contains(&format!("\"{shown}\" (resolved value hidden)")),
        "{errs:?}"
    );
    assert!(!errs[0].contains(secret), "{errs:?}");
    errs.into_iter().next().unwrap()
}

// A prefix set to a `${VAR}` isn't known in the structural pass: V-159 waits for the pass that
// resolves it and judges the resolved prefix, never the id it would have defaulted to; the
// message shows the prefix's `${VAR}` text, never the resolved value (spec §11.1).
#[test]
fn v159_judges_a_templated_prefix_once_resolved() {
    let yaml = avro_yaml("shop-eu", "\"${P}\"");
    let (ok, errs) = diags(&yaml, &[("P", "shop_eu")], "V-159");
    assert!(ok && errs.is_empty());
    let m = assert_hidden(&yaml, &[("P", "shop-eu")], "V-159", "${P}", "shop-eu");
    assert!(!m.contains("the pipeline's id"), "{m}");
}

#[test]
fn v159_waits_for_a_templated_id_without_a_prefix() {
    let yaml = avro_yaml("\"${ID}\"", "").replace("  orders:\n", "  shop-eu:\n");
    let (ok, errs) = diags(&yaml, &[("ID", "shop_eu")], "V-159");
    assert!(ok && errs.is_empty());
    let m = assert_hidden(&yaml, &[("ID", "shop-eu")], "V-159", "${ID}", "shop-eu");
    assert!(
        m.contains("(the pipeline's id, the default prefix: set sink.prefix)"),
        "{m}"
    );
}

#[test]
fn v159_shows_a_literal_prefix_quoted() {
    let yaml = avro_yaml("orders", "shop-eu");
    let (_, errs) = diags(&yaml, &[], "V-159");
    assert_eq!(errs.len(), 1, "{errs:?}");
    assert!(
        errs[0].contains("\"shop-eu\"") && !errs[0].contains("hidden"),
        "{errs:?}"
    );
}

#[test]
fn v160_hides_a_templated_topic() {
    let yaml = avro_yaml("orders", "").replace(
        "        brokers: [\"k:9092\"]\n",
        "        brokers: [\"k:9092\"]\n        topic: \"${T}\"\n",
    );
    assert_hidden(
        &yaml,
        &[("T", "{prefix}.all")],
        "V-160",
        "${T}",
        "{prefix}.all",
    );
}

#[test]
fn v147_hides_a_templated_prefix() {
    let yaml = avro_yaml("orders", "\"${P}\"");
    assert_hidden(&yaml, &[("P", "a b")], "V-147", "${P}", "a b");
}

#[test]
fn v153_and_v154_hide_a_templated_topic() {
    let yaml = avro_yaml("orders", "").replace(
        "        brokers: [\"k:9092\"]\n",
        "        brokers: [\"k:9092\"]\n        topic: \"${T}\"\n        markers_topic: \"${M}\"\n",
    );
    let vars = [("T", "bad topic!"), ("M", "bad markers!")];
    assert_hidden(&yaml, &vars, "V-153", "${T}", "bad topic!");
    assert_hidden(&yaml, &vars, "V-154", "${M}", "bad markers!");
}

#[test]
fn v149_hides_a_templated_protocol() {
    let yaml = kafka_yaml("", "")
        .replace("        schema_registry: \n", "")
        .replace(
            "        brokers: [\"k:9092\"]\n",
            "        brokers: [\"k:9092\"]\n        security_protocol: \"${SP}\"\n",
        );
    let (_, errs) = diags(&yaml, &[("SP", "plaintext")], "V-149");
    assert_eq!(errs.len(), 1, "{errs:?}");
    assert!(
        errs[0].contains("\"${SP}\" (resolved value hidden)") && !errs[0].contains("not plaintext"),
        "{errs:?}"
    );
}

/// Two Kafka pipelines on a shared markers topic and broker, each leaf given as written.
fn two_kafka_yaml(prefix: &str, broker: &str) -> String {
    let p = |id: &str, slot: &str, pre: &str| {
        format!(
            "  {id}:\n    id: {id}\n    source:\n      host: db.example.com\n      db: shop\n      user: cdc\n      password: ${{PW}}\n      postgres: {{ publication: {slot}_pub, slot: {slot}_slot }}\n    tables:\n      include: [public.orders]\n    sink:\n      type: kafka\n      prefix: {pre}\n      kafka:\n        brokers: [{broker}]\n        security_protocol: plaintext\n    state: {{ bucket: pipeline-state }}\n"
        )
    };
    format!(
        "config_version: 1\nglobals:\n  state: {{ bucket: app-state }}\npipelines:\n{}{}",
        p("a", "a", prefix),
        p("b", "b", prefix)
    )
}

#[test]
fn v155_hides_a_templated_prefix_and_broker() {
    let yaml = two_kafka_yaml("\"${P}\"", "\"${B}\"");
    let (_, errs) = diags(
        &yaml,
        &[("P", "shopeu"), ("B", "broker-secret:9092")],
        "V-155",
    );
    assert_eq!(errs.len(), 1, "{errs:?}");
    assert!(
        errs[0].contains("${P}") && errs[0].contains("${B}"),
        "{errs:?}"
    );
    assert!(
        !errs[0].contains("shopeu") && !errs[0].contains("broker-secret"),
        "{errs:?}"
    );
    let (_, errs) = diags(&two_kafka_yaml("shop", "\"k:9092\""), &[], "V-155");
    assert_eq!(errs.len(), 1, "{errs:?}");
    assert!(
        errs[0].contains("\"shop.") && errs[0].contains("k:9092"),
        "{errs:?}"
    );
}

#[test]
fn v143_hides_a_templated_encoding() {
    let yaml = MINIMAL.replace(
        "      type: delta\n      bucket: lake\n      delta: {}\n",
        "      type: object_store\n      bucket: lake\n      write_mode: changelog\n      object_store: { encoding: \"${E}\", compression: gzip }\n",
    );
    let (_, errs) = diags(&yaml, &[("E", "parquet")], "V-143");
    assert_eq!(errs.len(), 1, "{errs:?}");
    assert!(
        errs[0].contains("${E}") && !errs[0].contains("parquet"),
        "{errs:?}"
    );
}

#[test]
fn v153_hides_the_reason_s_placeholder_for_a_templated_topic() {
    let yaml = avro_yaml("orders", "").replace(
        "        brokers: [\"k:9092\"]\n",
        "        brokers: [\"k:9092\"]\n        topic: \"${T}\"\n",
    );
    let m = assert_hidden(
        &yaml,
        &[("T", "{secretname}")],
        "V-153",
        "${T}",
        "secretname",
    );
    assert!(
        m.contains("it isn't a valid topic template (see sink.kafka.topic: its placeholders and the characters a topic allows)"),
        "{m}"
    );
    let literal = yaml.replace("\"${T}\"", "\"{secretname}\"");
    let (_, errs) = diags(&literal, &[], "V-153");
    assert_eq!(errs.len(), 1, "{errs:?}");
    assert!(
        errs[0].contains("{secretname} isn't a placeholder"),
        "{errs:?}"
    );
}

/// Pipeline `billing` from Kafka topics of prefix `source` into Kafka on broker `broker`, with
/// these `sink` and `sink.kafka` lines (each with its indent and newline, or empty).
fn kafka_to_kafka_yaml(source: &str, broker: &str, sink: &str, kafka: &str) -> String {
    format!(
        "config_version: 1\nglobals:\n  state: {{ bucket: app-state }}\npipelines:\n  billing:\n    id: billing\n    source:\n      type: kafka\n      kafka:\n        brokers: [\"k:9092\"]\n        security_protocol: plaintext\n        prefix: {source}\n    tables:\n      include: [public.orders]\n    sink:\n      type: kafka\n{sink}      kafka:\n        brokers: [{broker}]\n        security_protocol: plaintext\n{kafka}    state: {{ bucket: pipeline-state }}\n"
    )
}

/// The one V-169 error of `yaml`: its path and its message.
fn v169(yaml: &str, vars: &[(&str, &str)]) -> (String, String) {
    let report = load_str(yaml, &env(vars), &fp_key()).unwrap_err();
    let mut errors = report.errors.iter().filter(|d| d.rule == "V-169");
    let d = errors.next().unwrap_or_else(|| panic!("{report:#?}"));
    assert!(errors.next().is_none(), "{report:#?}");
    (d.path.clone(), d.message.clone())
}

// V-169 is reported at the key that names the written topics: the sink's topic when set, else its
// prefix, else the topic, which isn't there. The message names the topics and the broker.
#[test]
fn v169_is_at_the_key_that_names_the_topics() {
    let topic = "        topic: \"billing.{schema}.{table}\"\n";
    let prefix = "      prefix: billing\n";
    for (sink, kafka, at) in [
        ("", "", "sink.kafka.topic"),
        (prefix, "", "sink.prefix"),
        ("", topic, "sink.kafka.topic"),
        ("      prefix: other\n", topic, "sink.kafka.topic"),
    ] {
        let yaml = kafka_to_kafka_yaml("billing", "\"k:9092\"", sink, kafka);
        let (path, message) = v169(&yaml, &[]);
        assert_eq!(path, format!("pipelines.billing.{at}"));
        assert!(
            message.contains("\"billing.{schema}.{table}\"") && message.contains("k:9092"),
            "{message}"
        );
    }
}

// A `${VAR}` isn't known in the structural pass: V-169 waits for the pass that resolves it, never
// judging the id the prefix would have defaulted to, and the message shows no resolved value.
#[test]
fn v169_waits_for_a_templated_leaf_and_hides_it() {
    let yaml = kafka_to_kafka_yaml("billing", "\"${B}\"", "      prefix: \"${P}\"\n", "");
    let (ok, errs) = diags(&yaml, &[("P", "shop"), ("B", "k:9092")], "V-169");
    assert!(ok && errs.is_empty(), "{errs:?}");
    let (ok, errs) = diags(&yaml, &[("P", "billing"), ("B", "other:9092")], "V-169");
    assert!(ok && errs.is_empty(), "{errs:?}");
    let (_, message) = v169(&yaml, &[("P", "billing"), ("B", "k:9092")]);
    assert!(
        message.contains("\"${P}.{schema}.{table}\"") && message.contains("${B}"),
        "{message}"
    );
    assert!(
        !message.contains("billing.") && !message.contains("k:9092"),
        "{message}"
    );
    // The sink's topic, and the source's prefix.
    let topic = "        topic: \"${T}\"\n";
    let yaml = kafka_to_kafka_yaml("\"${S}\"", "\"k:9092\"", "", topic);
    let same = [("S", "crm"), ("T", "crm.{schema}.{table}")];
    let (_, message) = v169(&yaml, &same);
    assert!(
        message.contains("\"${T}\"") && !message.contains("crm"),
        "{message}"
    );
    let (ok, errs) = diags(&yaml, &[("S", "crm"), ("T", "{schema}.{table}")], "V-169");
    assert!(ok && errs.is_empty(), "{errs:?}");
}

// A pipeline whose prefix isn't known yet (a `${VAR}` in the structural pass) never collides on
// the id it would have defaulted to: V-155 judges it once resolved.
#[test]
fn v155_waits_for_a_templated_prefix_then_judges_it() {
    let yaml = two_kafka_yaml("\"${P}\"", "\"k:9092\"")
        .replacen("      prefix: \"${P}\"\n", "      prefix: a\n", 2)
        .rsplit_once("      prefix: a\n")
        .map(|(h, t)| format!("{h}      prefix: \"${{P}}\"\n{t}"))
        .unwrap();
    let (ok, errs) = diags(&yaml, &[("P", "c")], "V-155");
    assert!(ok && errs.is_empty(), "{errs:?}");
    let (_, errs) = diags(&yaml, &[("P", "a")], "V-155");
    assert_eq!(errs.len(), 1, "{errs:?}");
    // The templated pipeline is placed second so that its text is the one shown.
    assert!(errs[0].contains("${P}."), "{errs:?}");
    assert!(
        !errs[0].contains("\"a._data_avalanche_markers\""),
        "{errs:?}"
    );
}

#[test]
fn a_kafka_source_resolves_its_envelope_encoding_and_registry() {
    let yaml = |kafka: &str| {
        format!(
            "config_version: 1\nglobals:\n  state: {{ bucket: app-state }}\npipelines:\n  orders:\n    id: orders\n    source:\n      type: kafka\n      kafka:\n        brokers: [\"k:9092\"]\n        security_protocol: plaintext\n        prefix: dbz\n{kafka}    tables:\n      include: [public.orders]\n    sink:\n      type: delta\n      bucket: lake\n      delta: {{}}\n"
        )
    };
    let files = Files::new();
    let creds = files.write(
        "sr.json",
        r#"{"user": "sru", "password": "sr-file-secret"}"#,
    );
    let source = |kafka: &str| {
        let loaded = load_str(&yaml(kafka), &env(&[("SR", "sr-secret")]), &fp_key())
            .unwrap_or_else(|r| panic!("{r:#?}"));
        assert!(loaded.warnings.is_empty(), "{:#?}", loaded.warnings);
        loaded.config.pipelines["orders"]
            .source
            .kafka
            .clone()
            .unwrap()
    };
    let d = source("");
    assert_eq!(
        (d.envelope, d.encoding),
        (KafkaEnvelope::Debezium, KafkaEncoding::Json)
    );
    assert!(d.schema_registry.is_none());
    let k = source(
        "        envelope: upsert\n        encoding: avro\n        schema_registry: { url: \"https://registry:8081\", user: sr, password: \"${SR}\", subject_strategy: record }\n",
    );
    assert_eq!(
        (k.envelope, k.encoding),
        (KafkaEnvelope::Upsert, KafkaEncoding::Avro)
    );
    let r = k.schema_registry.unwrap();
    assert_eq!(r.url, "https://registry:8081");
    assert_eq!(r.subject_strategy, SubjectStrategy::Record);
    let credentials = r.credentials.unwrap();
    assert_eq!(credentials.user(), "sr");
    assert_eq!(credentials.password().expose(), "sr-secret");
    let f = source(&format!(
        "        encoding: protobuf\n        schema_registry: {{ url: \"https://registry:8081\", credentials_file: \"{}\", subject_strategy: record }}\n",
        creds.display()
    ));
    let r = f.schema_registry.unwrap();
    assert_eq!(r.subject_strategy, SubjectStrategy::Record);
    let credentials = r.credentials.unwrap();
    assert!(matches!(credentials, Credentials::File { .. }));
    assert_eq!(credentials.user(), "sru");
    assert_eq!(credentials.password().expose(), "sr-file-secret");
}
