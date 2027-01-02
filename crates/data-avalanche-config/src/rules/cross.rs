//! §13.4 cross-field and conditional rules.

use std::collections::BTreeMap;

use data_avalanche_core::LogicalType;

use super::{missing, pipeline_at};
use crate::build::{DEFAULT_LEASE_DURATION, DEFAULT_LEASE_RENEWAL_INTERVAL};
use crate::ctx::{At, Ctx, is_templated, shown, shown_value};
use crate::enums::*;
use crate::leaf::Leaf;
use crate::path::YamlPath;
use crate::raw::*;
use crate::resolved::{KAFKA_MARKERS_SUFFIX, KAFKA_SOURCE_TOPIC_DEFAULT, KAFKA_TOPIC_DEFAULT};
use crate::units::{HostPort, format_duration};

/// `delta.*` table properties a pipeline may pass through (V-093; decided at M1 planning,
/// 2026-09-27). Tuning and statistics only; everything that changes the protocol, the write path,
/// the `txn` fence or the sink's own fields is excluded. Keys without the `delta.` prefix are user
/// metadata and pass through.
pub(crate) const DELTA_PROPERTY_ALLOW_LIST: [&str; 7] = [
    "delta.dataSkippingNumIndexedCols",
    "delta.dataSkippingStatsColumns",
    "delta.deletedFileRetentionDuration",
    "delta.targetFileSize",
    "delta.tuneFileSizesForRewrites",
    "delta.checkpoint.writeStatsAsJson",
    "delta.checkpoint.writeStatsAsStruct",
];

/// Whether `sink` can map `t` (V-087). Every sink maps every type of the grammar: Delta has no
/// `uuid` or `time` and stores them as strings (Type_Mapping Hop 3b), Iceberg stores `json` as a
/// string (Hop 3a), the object-store sink's files carry every type (Hop 3c).
pub(crate) fn sink_maps(sink: SinkType, t: &LogicalType) -> bool {
    match (sink, t) {
        (_, LogicalType::List(inner)) => sink_maps(sink, inner),
        (SinkType::Delta | SinkType::Iceberg | SinkType::ObjectStore | SinkType::Kafka, _) => true,
    }
}

/// Whether `sink` supports partition transform `t` (V-086; Delta v1: `identity` only; the
/// object-store sink partitions by the commit day only, so none).
pub(crate) fn sink_partitions(sink: SinkType, t: Transform) -> bool {
    match sink {
        SinkType::Iceberg => true,
        SinkType::Delta => t == Transform::Identity,
        SinkType::ObjectStore | SinkType::Kafka => false,
    }
}

fn has_glob(s: &str) -> bool {
    s.contains(['*', '?', '['])
}

pub(crate) fn check(raw: &RawConfig, merged: &[(String, RawPipeline)], ctx: &mut Ctx) {
    let default = RawGlobals::default();
    let g = raw.globals.as_ref().unwrap_or(&default);
    let cloud = if g.cloud.is_none() {
        Some(Cloud::Aws)
    } else {
        ctx.peek(&g.cloud)
    };
    globals(g, ctx);
    for (name, p) in merged {
        pipeline(name, p, cloud, ctx);
        kafka_topics(name, p, ctx);
    }
    kafka_markers(merged, ctx);
}

/// A leaf's resolved `text` as a part of a message that composes several: itself when the leaf
/// is literal, else its written `${VAR}` text, never the resolved value.
fn shown_part<T>(leaf: &Leaf<T>, text: &str) -> String {
    if is_templated(leaf) {
        leaf.text().to_owned()
    } else {
        text.to_owned()
    }
}

/// A leaf's text, and the text a message shows for it. `None` while the leaf is set but not known
/// yet (a `${VAR}` in the structural pass): a rule that compares it waits for the pass that
/// resolves it, never judging a default in its place.
fn known(ctx: &Ctx, leaf: &Leaf<String>) -> Option<(String, String)> {
    let text = ctx.peek_text(leaf)?;
    let shown = shown_part(leaf, &text);
    Some((text, shown))
}

/// `sink.prefix`, by default the pipeline's id (its name without one), as [`known`] gives it.
fn sink_prefix(name: &str, p: &RawPipeline, sink: &RawSink, ctx: &Ctx) -> Option<(String, String)> {
    match (&sink.prefix, &p.id) {
        (Some(l), _) | (None, Some(l)) => known(ctx, l),
        (None, None) => Some((name.to_owned(), name.to_owned())),
    }
}

/// The known brokers of a list by [`broker_key`], each with the text a message shows for it.
fn known_brokers(brokers: &Option<Vec<Leaf<HostPort>>>, ctx: &Ctx) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for l in brokers.iter().flatten() {
        if let Some(t) = ctx.peek_text(l) {
            out.entry(broker_key(&t))
                .or_insert_with(|| shown_part(l, &t));
        }
    }
    out
}

/// A broker as V-155 and V-169 compare it: the host lowercased (host names ignore case), without a
/// trailing dot. Two lists with a broker in common reach one cluster.
pub fn broker_key(b: &str) -> String {
    let (host, port) = b.rsplit_once(':').unwrap_or((b, ""));
    format!("{}:{port}", host.trim_end_matches('.').to_ascii_lowercase())
}

/// V-155: two Kafka pipelines on one cluster never share a markers topic. A broker in common
/// is the sign of one cluster, whatever the lists' order. Two lists with none in common may
/// still be one cluster's (they are only where the clients bootstrap from), which a config
/// can't tell: the docs say so. A shared markers topic slows every pipeline's start-up read
/// (each waits for another's open transaction, up to its `transaction_timeout`, probe K4), and
/// makes one pipeline's compaction the others'.
fn kafka_markers(merged: &[(String, RawPipeline)], ctx: &mut Ctx) {
    // Each pipeline's markers topic and brokers, with the text a message may show for each: a
    // templated leaf appears as its `${VAR}` text, never its resolved value (§11.1).
    let mut seen: Vec<(&str, String, String, BTreeMap<String, String>)> = Vec::new();
    for (name, p) in merged {
        let Some(sink) = &p.sink else { continue };
        let Some(k) = &sink.kafka else { continue };
        if ctx.peek(&sink.kind) != Some(SinkType::Kafka) {
            continue;
        }
        let (topic, topic_shown) = if let Some(l) = &k.markers_topic {
            let Some(t) = known(ctx, l) else { continue };
            t
        } else {
            let Some(prefix) = sink_prefix(name, p, sink, ctx) else {
                continue;
            };
            (
                format!("{}.{KAFKA_MARKERS_SUFFIX}", prefix.0),
                format!("{}.{KAFKA_MARKERS_SUFFIX}", prefix.1),
            )
        };
        let brokers = known_brokers(&k.brokers, ctx);
        let shared = seen.iter().find_map(|(other, t, _, b)| {
            (*t == topic)
                .then(|| brokers.keys().find(|key| b.contains_key(*key)))
                .flatten()
                .map(|key| (*other, brokers[key].clone()))
        });
        if let Some((other, broker)) = shared {
            ctx.error(
                "V-155",
                &pipeline_at(name).key("sink").key("kafka").key("markers_topic"),
                None,
                format!(
                    "pipelines {other:?} and {name:?} share the markers topic {topic_shown:?} on one cluster (both list broker {broker}): give each its own (sink.kafka.markers_topic, or another sink.prefix)"
                ),
            );
        } else {
            seen.push((name.as_str(), topic, topic_shown, brokers));
        }
    }
}

/// V-169: a Kafka pipeline doesn't write the topics it reads: it would read its own output and
/// write it again, without end. The two templates are compared with their prefixes filled, when
/// the two lists have a broker in common (compared as V-155 compares them).
fn kafka_topics(name: &str, p: &RawPipeline, ctx: &mut Ctx) {
    let (Some(source), Some(sink)) = (&p.source, &p.sink) else {
        return;
    };
    let (Some(from), Some(to)) = (&source.kafka, &sink.kafka) else {
        return;
    };
    if ctx.peek(&source.kind) != Some(SourceType::Kafka)
        || ctx.peek(&sink.kind) != Some(SinkType::Kafka)
    {
        return;
    }
    let (Some(read), Some((written, shown))) = (
        topics_read(from, ctx),
        topics_written(name, p, sink, to, ctx),
    ) else {
        return;
    };
    let read_from = known_brokers(&from.brokers, ctx);
    let shared = known_brokers(&to.brokers, ctx)
        .into_iter()
        .find(|(key, _)| read_from.contains_key(key));
    let (true, Some((_, broker))) = (read == written, shared) else {
        return;
    };
    let at = pipeline_at(name).key("sink");
    let (at, leaf) = match (&to.topic, &sink.prefix) {
        (None, Some(l)) => (at.key("prefix"), Some(l)),
        (topic, _) => (at.key("kafka").key("topic"), topic.as_ref()),
    };
    ctx.error(
        "V-169",
        &at,
        leaf.and_then(|l| l.loc()),
        format!(
            "the pipeline would read what it writes, without end: its sink's topics {shown:?} are its source's, on one cluster (both list broker {broker}): give the sink topics of its own (another sink.prefix, by default the pipeline's id, or sink.kafka.topic)"
        ),
    );
}

/// The source's topic template, its prefix filled. `None` while a part isn't known, or is
/// missing (V-165's).
fn topics_read(k: &RawSourceKafka, ctx: &Ctx) -> Option<String> {
    let topic = match &k.topic {
        Some(l) => known(ctx, l)?.0,
        None => KAFKA_SOURCE_TOPIC_DEFAULT.to_owned(),
    };
    if !topic.contains("{prefix}") {
        return Some(topic);
    }
    let (prefix, _) = known(ctx, k.prefix.as_ref()?)?;
    Some(topic.replace("{prefix}", &prefix))
}

/// The sink's topic template, its prefix filled, and the text a message shows for it: a
/// templated `sink.kafka.topic` as it is written, its `{prefix}` too. `None` while a part isn't
/// known.
fn topics_written(
    name: &str,
    p: &RawPipeline,
    sink: &RawSink,
    k: &RawKafka,
    ctx: &Ctx,
) -> Option<(String, String)> {
    let (topic, shown) = match &k.topic {
        Some(l) => known(ctx, l)?,
        None => (
            KAFKA_TOPIC_DEFAULT.to_owned(),
            KAFKA_TOPIC_DEFAULT.to_owned(),
        ),
    };
    if !topic.contains("{prefix}") {
        return Some((topic, shown));
    }
    let (prefix, prefix_shown) = sink_prefix(name, p, sink, ctx)?;
    let shown = if k.topic.as_ref().is_some_and(is_templated) {
        shown
    } else {
        shown.replace("{prefix}", &prefix_shown)
    };
    Some((topic.replace("{prefix}", &prefix), shown))
}

fn globals(g: &RawGlobals, ctx: &mut Ctx) {
    let root = At::config(YamlPath::root().key("globals"));
    if let Some(c) = &g.cluster {
        let at = root.key("cluster");
        // V-073
        let duration = c
            .lease_duration
            .as_ref()
            .map_or(Some(DEFAULT_LEASE_DURATION), |l| {
                ctx.value(l, &at.key("lease_duration"))
            });
        let renewal = c
            .lease_renewal_interval
            .as_ref()
            .map_or(Some(DEFAULT_LEASE_RENEWAL_INTERVAL), |l| {
                ctx.value(l, &at.key("lease_renewal_interval"))
            });
        if renewal.is_some_and(|r| r.is_zero()) {
            ctx.error(
                "V-073",
                &at.key("lease_renewal_interval"),
                c.lease_renewal_interval.as_ref().and_then(|l| l.loc()),
                "lease_renewal_interval must be above zero",
            );
        }
        if let (Some(d), Some(r)) = (duration, renewal)
            && r > d / 3
        {
            // Duration has no `Display`, so `shown_value` doesn't apply; redact by hand from the
            // same "is this leaf a template" test it uses.
            let renewal_shown = match &c.lease_renewal_interval {
                Some(l) if is_templated(l) => format!("{:?} (resolved value hidden)", l.text()),
                _ => format_duration(r),
            };
            // G6: `lease_duration` itself is never shown verbatim, but printing the *computed*
            // bound (`lease_duration / 3`) would still let dividing by 3 recover a templated env
            // value, so when `lease_duration` is templated the bound is named, not computed — the
            // literal text "lease_duration / 3", never a duration derived from the env value.
            let message = match &c.lease_duration {
                Some(l) if is_templated(l) => format!(
                    "lease_renewal_interval {renewal_shown} exceeds lease_duration / 3: the holder needs at least two renewals inside the safety deadline"
                ),
                _ => format!(
                    "lease_renewal_interval {} exceeds lease_duration / 3 ({}): the holder needs at least two renewals inside the safety deadline",
                    renewal_shown,
                    format_duration(d / 3)
                ),
            };
            ctx.error(
                "V-073",
                &at.key("lease_renewal_interval"),
                c.lease_renewal_interval.as_ref().and_then(|l| l.loc()),
                message,
            );
        }
        // V-096
        if ctx.peek(&c.discovery) == Some(Discovery::Dns)
            && missing(ctx, &c.discovery_dns_name, &at.key("discovery_dns_name"))
        {
            ctx.error(
                "V-096",
                &at.key("discovery_dns_name"),
                c.discovery.as_ref().and_then(|l| l.loc()),
                "discovery dns needs discovery_dns_name",
            );
        }
    }
    // V-098
    if let Some(t) = &g.tracing
        && t.otlp_endpoint.is_none()
        && let Some(l) = &t.sample_ratio
        && ctx
            .value(l, &root.key("tracing").key("sample_ratio"))
            .is_some_and(|r| r > 0.0)
    {
        ctx.warning(
            "V-098",
            &root.key("tracing").key("sample_ratio"),
            l.loc(),
            "sample_ratio > 0 has no effect: tracing is disabled without otlp_endpoint",
        );
    }
}

/// A per-table key (`snapshots.overrides`, `primary_key`, `partitioning`): no globs (V-033); PG
/// `schema.table` (V-033), MySQL a bare name (V-064). `rule` overrides the ID for V-106.
/// `schema.table`: one `.` between a non-empty schema part and a non-empty table part.
fn is_schema_table(s: &str) -> bool {
    matches!(s.split_once('.'), Some((schema, table)) if !schema.is_empty() && !table.is_empty() && !table.contains('.'))
}

fn table_key(ctx: &mut Ctx, key: &str, at: &At, mysql: bool, rule: Option<&str>) {
    if has_glob(key) {
        ctx.error(
            rule.unwrap_or("V-033"),
            at,
            None,
            format!("{key:?}: globs are not allowed in a per-table key"),
        );
    } else if mysql && key.contains('.') {
        ctx.error(
            rule.unwrap_or("V-064"),
            at,
            None,
            format!("{key:?}: a MySQL table key is a bare table name (the database is source.db)"),
        );
    } else if !mysql && !is_schema_table(key) {
        ctx.error(
            rule.unwrap_or("V-033"),
            at,
            None,
            format!("{key:?}: a PostgreSQL table key is schema.table"),
        );
    }
}

fn pipeline(name: &str, p: &RawPipeline, cloud: Option<Cloud>, ctx: &mut Ctx) {
    let at = pipeline_at(name);
    let default_source = RawSource::default();
    let src = p.source.as_ref().unwrap_or(&default_source);
    let kind = if src.kind.is_none() {
        Some(SourceType::Postgres)
    } else {
        ctx.peek(&src.kind)
    };
    let s_at = at.key("source");
    // V-030
    if kind == Some(SourceType::Mysql) && ctx.peek(&src.ssl_mode) == Some(SslMode::Allow) {
        ctx.error(
            "V-030",
            &s_at.key("ssl_mode"),
            src.ssl_mode.as_ref().and_then(|l| l.loc()),
            "ssl_mode allow is not valid for MySQL",
        );
    }
    // V-124: the pinned client can't skip the host name check alone (DA-SRC-22).
    if kind == Some(SourceType::Mysql) && ctx.peek(&src.ssl_mode) == Some(SslMode::VerifyCa) {
        ctx.warning(
            "V-124",
            &s_at.key("ssl_mode"),
            src.ssl_mode.as_ref().and_then(|l| l.loc()),
            "ssl_mode verify-ca on MySQL also checks the server's host name, as verify-full does: the connection fails unless the certificate names the host",
        );
    }
    // V-103
    if let Some(pg) = &src.postgres
        && ctx.peek(&pg.slot_management) == Some(SlotManagement::RequireExisting)
        && ctx.peek(&pg.auto_cleanup) != Some(false)
    {
        ctx.error("V-103", &s_at.key("postgres").key("auto_cleanup"), pg.slot_management.as_ref().and_then(|l| l.loc()), "slot_management require_existing needs auto_cleanup: false (the slot belongs to the DBA)");
    }
    let sink_kind = p.sink.as_ref().and_then(|s| ctx.peek(&s.kind));
    if let Some(t) = &p.tables {
        tables(t, &at, kind, sink_kind, src, ctx);
    }
    if let Some(s) = &p.sink {
        sink(s, &at.key("sink"), sink_kind, cloud, ctx);
        if sink_kind == Some(SinkType::Kafka) {
            kafka_registered(name, p, s, &at.key("sink"), ctx);
        }
    }
}

/// A schema name (`[A-Za-z_][A-Za-z0-9_]*`): what every part of an Avro record's full name or
/// a Protobuf package is.
fn schema_name(s: &str) -> bool {
    let mut b = s.bytes();
    b.next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
        && b.all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

/// V-159 and V-160, for `sink.kafka.encoding` `avro` or `protobuf`: the prefix names the tables'
/// schemas (`<prefix>.<schema>.<table>.Envelope`, an Avro record's full name or a Protobuf
/// package), so each of its dot-separated parts is a name of both (`[A-Za-z_][A-Za-z0-9_]*`);
/// tables that share a topic register their schemas under the record's name, not the topic's.
fn kafka_registered(name: &str, p: &RawPipeline, s: &RawSink, at: &At, ctx: &mut Ctx) {
    let Some(k) = &s.kafka else { return };
    let Some(encoding) = ctx.peek(&k.encoding).filter(|e| e.registered()) else {
        return;
    };
    let encoding = encoding.as_str();
    // V-159: a prefix or id still a `${VAR}` (the structural pass) isn't judged; the resolving
    // pass is. An explicit prefix that isn't known yet never falls back to the id.
    let known = match &s.prefix {
        Some(l) => ctx.peek_text(l).map(|t| (t, false)),
        None => match &p.id {
            Some(l) => ctx.peek_text(l).map(|t| (t, true)),
            None => Some((name.to_owned(), true)),
        },
    };
    // The leaf judged: the message names its written text, never a resolved value (§11.1).
    let judged = s.prefix.as_ref().or(p.id.as_ref());
    if let Some((prefix, from_id)) = known
        && !prefix.split('.').all(schema_name)
    {
        let shown_prefix = match judged {
            Some(l) => shown(l, &prefix),
            None => format!("{prefix:?}"),
        };
        let why = if from_id {
            " (the pipeline's id, the default prefix: set sink.prefix)"
        } else {
            ""
        };
        ctx.error(
            "V-159",
            &at.key("prefix"),
            judged.and_then(|l| l.loc()),
            format!(
                "with sink.kafka.encoding {encoding} the prefix {shown_prefix}{why} names the tables' schemas (<prefix>.<schema>.<table>.Envelope): each of its dot-separated parts must be a name, a letter or '_' then letters, digits and '_'"
            ),
        );
    }
    // V-160
    let template = k
        .topic
        .as_ref()
        .and_then(|l| ctx.peek_text(l))
        .unwrap_or_else(|| crate::resolved::KAFKA_TOPIC_DEFAULT.to_owned());
    let shown_template = match &k.topic {
        Some(l) => shown(l, &template),
        None => format!("{template:?}"),
    };
    let shared = !(template.contains("{schema}") && template.contains("{table}"));
    let r_at = at
        .key("kafka")
        .key("schema_registry")
        .key("subject_strategy");
    let strategy = k.schema_registry.as_ref().map(|r| &r.subject_strategy);
    let topic_strategy = match strategy {
        None | Some(None) => true,
        Some(l) => ctx.peek(l) == Some(SubjectStrategy::Topic),
    };
    if shared && topic_strategy && k.schema_registry.is_some() {
        ctx.error(
            "V-160",
            &r_at,
            strategy.and_then(|l| l.as_ref()).and_then(|l| l.loc()),
            format!(
                "tables share a topic (sink.kafka.topic {shown_template} lacks {{schema}} or {{table}}): under subject_strategy topic (the default) every table's schemas would be versions of one subject, each table's next schema checked against another table's: use record or topic_record"
            ),
        );
    }
}

fn tables(
    t: &RawTables,
    p_at: &At,
    kind: Option<SourceType>,
    sink_kind: Option<SinkType>,
    src: &RawSource,
    ctx: &mut Ctx,
) {
    let at = &p_at.key("tables");
    let mysql = kind == Some(SourceType::Mysql);
    // V-064, V-117: the per-engine pattern form
    if kind.is_some() {
        for key in ["include", "exclude"] {
            let list = if key == "include" {
                &t.include
            } else {
                &t.exclude
            };
            for (i, l) in list.iter().flatten().flatten().enumerate() {
                let Some(g) = ctx.text(l, &at.key(key).index(i)) else {
                    continue;
                };
                if mysql && g.contains('.') {
                    ctx.error(
                        "V-064",
                        &at.key(key).index(i),
                        l.loc(),
                        format!(
                            "{}: MySQL table patterns are bare names (the database is source.db)",
                            shown(l, &g)
                        ),
                    );
                } else if !mysql && !is_schema_table(&g) {
                    ctx.error(
                        "V-117",
                        &at.key(key).index(i),
                        l.loc(),
                        format!(
                            "{}: PostgreSQL and Kafka table patterns are schema.table (e.g. public.* or public.orders)",
                            shown(l, &g)
                        ),
                    );
                }
            }
        }
    }
    // V-033, V-064 (override keys); V-038, V-077
    if let Some(s) = &t.snapshots {
        let s_at = at.key("snapshots");
        if kind.is_some() {
            for key in s.overrides.iter().flatten().map(|(k, _)| k) {
                table_key(ctx, key, &s_at.key("overrides").key(key), mysql, None);
            }
        }
        if let Some(l) = &s.parallelism
            && ctx
                .value(l, &s_at.key("parallelism"))
                .is_some_and(|n| n > 4)
        {
            ctx.warning("V-038", &s_at.key("parallelism"), l.loc(), "snapshots.parallelism > 4: each PostgreSQL snapshot job uses at least 3 connections");
        }
        if ctx.peek(&src.toast_strategy) == Some(ToastStrategy::ReQuery)
            && ctx.peek(&s.mode) == Some(SnapshotMode::Always)
        {
            ctx.warning("V-077", &p_at.key("source").key("toast_strategy"), src.toast_strategy.as_ref().and_then(|l| l.loc()), "toast_strategy re_query with snapshots.mode always may saturate the control connection pool");
        }
    }
    // V-106
    if kind.is_some() {
        for (key, cols) in t.primary_key.iter().flatten() {
            let k_at = at.key("primary_key").key(key);
            table_key(ctx, key, &k_at, mysql, Some("V-106"));
            if cols.is_empty() {
                ctx.error("V-106", &k_at, None, "primary_key column list is empty");
            }
        }
        for (key, fields) in t.partitioning.iter().flatten() {
            let k_at = at.key("partitioning").key(key);
            table_key(ctx, key, &k_at, mysql, Some("V-106"));
            if fields.is_empty() {
                ctx.error("V-106", &k_at, None, "partitioning field list is empty");
            }
        }
    }
    let Some(sink_kind) = sink_kind else { return };
    // V-086
    for (key, fields) in t.partitioning.iter().flatten() {
        for (i, f) in fields.iter().enumerate() {
            if let Some(tr) = ctx.peek(&f.transform)
                && !sink_partitions(sink_kind, tr)
            {
                let l = f.transform.as_ref().expect("peek returned Some");
                ctx.error(
                    "V-086",
                    &at.key("partitioning").key(key).index(i).key("transform"),
                    l.loc(),
                    format!(
                        "the {sink_kind} sink does not support partition transform {} (Delta v1: identity only; object_store: none, its files are by commit day)",
                        shown_value(l, &tr)
                    ),
                );
            }
        }
    }
    // V-087
    for (column, l) in t.column_type_overrides.iter().flatten() {
        if let Some(lt) = ctx.peek::<LogicalType>(&Some(l.clone()))
            && !sink_maps(sink_kind, &lt)
        {
            ctx.error(
                "V-087",
                &at.key("column_type_overrides").key(column),
                l.loc(),
                format!(
                    "the {sink_kind} sink cannot map logical type {}",
                    shown_value(l, &lt)
                ),
            );
        }
    }
}

fn sink(s: &RawSink, at: &At, kind: Option<SinkType>, cloud: Option<Cloud>, ctx: &mut Ctx) {
    // V-035, V-036, V-037
    if let Some(f) = &s.flush {
        let f_at = at.key("flush");
        let disabled = |t: &Option<Option<Leaf<u64>>>| matches!(t, Some(None));
        let bytes_disabled = matches!(f.bytes, Some(None));
        if disabled(&f.seconds) && disabled(&f.rows) && bytes_disabled {
            ctx.error(
                "V-035",
                &f_at,
                None,
                "all flush triggers are null: nothing would ever flush",
            );
        } else if disabled(&f.seconds) {
            ctx.warning("V-036", &f_at.key("seconds"), None, "time-based flushing is disabled: a quiet source may hold data unflushed for a long time");
        }
        if let Some(Some(l)) = &f.seconds
            && ctx
                .value(l, &f_at.key("seconds"))
                .is_some_and(|v| (1..5).contains(&v))
        {
            ctx.warning(
                "V-037",
                &f_at.key("seconds"),
                l.loc(),
                "flush.seconds below 5 causes write amplification",
            );
        }
    }
    // V-085
    if kind == Some(SinkType::Iceberg)
        && ctx.peek(&s.write_mode) == Some(WriteMode::Changelog)
        && let Some(l) = s.iceberg.as_ref().and_then(|i| i.strategy.as_ref())
    {
        ctx.error(
            "V-085",
            &at.key("iceberg").key("strategy"),
            l.loc(),
            "sink.iceberg.strategy applies only to write_mode mirror",
        );
    }
    // V-089: an object-store sink appends only
    if kind == Some(SinkType::ObjectStore) && ctx.peek(&s.write_mode) == Some(WriteMode::Mirror) {
        let l = s.write_mode.as_ref().expect("peek returned Some");
        ctx.error(
            "V-089",
            &at.key("write_mode"),
            l.loc(),
            "the object_store sink appends only: write_mode must be changelog",
        );
    }
    // V-161: a mirror's deletes are tombstones
    if kind == Some(SinkType::Kafka)
        && ctx.peek(&s.write_mode) == Some(WriteMode::Mirror)
        && let Some(k) = &s.kafka
        && ctx.peek(&k.tombstones) == Some(false)
    {
        let l = k.tombstones.as_ref().expect("peek returned Some");
        ctx.error(
            "V-161",
            &at.key("kafka").key("tombstones"),
            l.loc(),
            "with write_mode mirror a delete is a tombstone (the key, a null value): sink.kafka.tombstones can't be false",
        );
    }
    // V-143: compression is for the text encodings. An invalid encoding is V-142's alone.
    if kind == Some(SinkType::ObjectStore)
        && let Some(o) = &s.object_store
        && let Some(l) = o.compression.as_ref()
        && ctx
            .peek(&o.compression)
            .is_some_and(|c| c != ObjectCompression::None)
    {
        let encoding = match (&o.encoding, ctx.peek(&o.encoding)) {
            (None, _) => Some(ObjectEncoding::Parquet),
            (Some(_), peeked) => peeked,
        };
        if let Some(encoding) = encoding
            && matches!(encoding, ObjectEncoding::Parquet | ObjectEncoding::Avro)
        {
            ctx.error(
                "V-143",
                &at.key("object_store").key("compression"),
                l.loc(),
                format!(
                    "compression applies to jsonl, jsona, cbor and csv; {} files are written as the format compresses them",
                    match &o.encoding {
                        Some(e) if is_templated(e) =>
                            format!("{:?} (resolved value hidden)", e.text()),
                        _ => encoding.as_str().to_owned(),
                    }
                ),
            );
        }
    }
    // V-093
    if kind == Some(SinkType::Delta)
        && let Some(d) = &s.delta
    {
        for (key, l) in d.table_properties.iter().flatten() {
            if key.starts_with("delta.") && !DELTA_PROPERTY_ALLOW_LIST.contains(&key.as_str()) {
                ctx.error(
                    "V-093",
                    &at.key("delta").key("table_properties").key(key),
                    l.loc(),
                    format!(
                        "table property {key} is not allowed; allowed delta.* keys: {}",
                        DELTA_PROPERTY_ALLOW_LIST.join(", ")
                    ),
                );
            }
        }
    }
    // V-028, V-029 (and V-047 in `auth`)
    if kind == Some(SinkType::Iceberg)
        && let Some(c) = s.iceberg.as_ref().and_then(|i| i.catalog.as_ref())
        && cloud.is_some_and(|c| c != Cloud::Aws)
    {
        let c_at = at.key("iceberg").key("catalog");
        if c.glue.is_some() {
            ctx.error(
                "V-028",
                &c_at.key("glue"),
                None,
                "the Glue catalog requires globals.cloud aws",
            );
        }
        if let Some(r) = &c.rest
            && ctx.peek(&r.auth) == Some(RestAuth::Sigv4)
        {
            ctx.error(
                "V-029",
                &c_at.key("rest").key("auth"),
                r.auth.as_ref().and_then(|l| l.loc()),
                "rest auth sigv4 requires globals.cloud aws",
            );
        }
    }
}
