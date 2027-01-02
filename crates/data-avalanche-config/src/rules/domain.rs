//! §13.3 value domain. Enumerations are checked by coercion (each enum carries its V-rule, see
//! `crate::enums`); this module checks ranges, reserved values and the v1 rejections.

use std::collections::BTreeMap;
use std::time::Duration;

use super::{missing, pipeline_at};
use crate::coerce::LeafType;
use crate::ctx::{At, Ctx, is_templated, shown, shown_value};
use crate::enums::*;
use crate::leaf::Leaf;
use crate::path::YamlPath;
use crate::raw::*;
use crate::units::ByteSize;

/// The value of `leaf` at `at`, with its location for the message.
fn val<T: LeafType>(
    ctx: &mut Ctx,
    leaf: &Option<Leaf<T>>,
    at: &At,
) -> Option<(T, Option<crate::leaf::Loc>)> {
    let l = leaf.as_ref()?;
    ctx.value(l, at).map(|v| (v, l.loc()))
}

fn at_least<T: LeafType + PartialOrd + std::fmt::Display>(
    ctx: &mut Ctx,
    rule: &str,
    leaf: &Option<Leaf<T>>,
    at: &At,
    min: T,
    field: &str,
) {
    if let Some((v, loc)) = val(ctx, leaf, at)
        && v < min
    {
        let l = leaf.as_ref().expect("val returned Some");
        ctx.error(
            rule,
            at,
            loc,
            format!("{field} must be at least {min}, got {}", shown_value(l, &v)),
        );
    }
}

/// V-122: timers the gossip can run on. A zero interval would spin it, and a probe that times out
/// no sooner than the next one starts never fails.
fn gossip_timers(m: &RawMemberlist, at: &At, ctx: &mut Ctx) {
    for (leaf, field) in [
        (&m.gossip_interval, "gossip_interval"),
        (&m.probe_interval, "probe_interval"),
        (&m.probe_timeout, "probe_timeout"),
        (&m.push_pull_interval, "push_pull_interval"),
    ] {
        if let Some((v, loc)) = val(ctx, leaf, &at.key(field))
            && v.is_zero()
        {
            ctx.error(
                "V-122",
                &at.key(field),
                loc,
                format!("{field} must be above zero"),
            );
        }
    }
    at_least(
        ctx,
        "V-122",
        &m.gossip_nodes,
        &at.key("gossip_nodes"),
        1,
        "gossip_nodes",
    );
    at_least(
        ctx,
        "V-122",
        &m.retransmit_factor,
        &at.key("retransmit_factor"),
        1,
        "retransmit_factor",
    );
    let interval = m
        .probe_interval
        .as_ref()
        .map_or(Some(Duration::from_secs(1)), |l| {
            ctx.value(l, &at.key("probe_interval"))
        });
    let timeout = m
        .probe_timeout
        .as_ref()
        .map_or(Some(Duration::from_millis(500)), |l| {
            ctx.value(l, &at.key("probe_timeout"))
        });
    if let (Some(i), Some(t)) = (interval, timeout)
        && t >= i
    {
        let loc = m
            .probe_timeout
            .as_ref()
            .or(m.probe_interval.as_ref())
            .and_then(|l| l.loc());
        ctx.error(
            "V-122",
            &at.key("probe_timeout"),
            loc,
            "probe_timeout must be below probe_interval",
        );
    }
}

pub(crate) fn check(raw: &RawConfig, merged: &[(String, RawPipeline)], ctx: &mut Ctx) {
    if let Some(g) = &raw.globals {
        globals(g, ctx);
    }
    for (name, p) in merged {
        pipeline_fields(&pipeline_at(name), p, ctx, true);
    }
}

/// §8.6: the single-field rules of this module, run directly on `raw.defaults` at its own path
/// (`defaults`, locus config) — before any pipeline merges it in, so an invalid value rejects the
/// config even when nothing inherits it. `cross_field: false` skips the two checks below that
/// relate sibling fields rather than reading one on its own; everything else here is unconditional
/// and doesn't need the pipeline's engine or sink format, so `pipeline_fields` runs it unchanged.
pub(crate) fn check_defaults(defaults: &RawPipeline, ctx: &mut Ctx) {
    let at = At::config(YamlPath::root().key("defaults"));
    pipeline_fields(&at, defaults, ctx, false);
}

fn globals(g: &RawGlobals, ctx: &mut Ctx) {
    let root = At::config(YamlPath::root().key("globals"));
    if let Some(c) = &g.cluster {
        let at = root.key("cluster");
        // V-026
        if let Some((tokens, loc)) = val(ctx, &c.tokens, &at.key("tokens")) {
            let l = c.tokens.as_ref().expect("val returned Some");
            if !(1..=4096).contains(&tokens) {
                ctx.error(
                    "V-026",
                    &at.key("tokens"),
                    loc,
                    format!("tokens must be 1..=4096, got {}", shown_value(l, &tokens)),
                );
            } else if !(64..=256).contains(&tokens) {
                ctx.warning(
                    "V-026",
                    &at.key("tokens"),
                    loc,
                    format!(
                        "tokens {} is outside the recommended 64..=256",
                        shown_value(l, &tokens)
                    ),
                );
            }
        }
        // V-072
        if let Some((m, loc)) = val(ctx, &c.lease_safety_margin, &at.key("lease_safety_margin")) {
            let l = c.lease_safety_margin.as_ref().expect("val returned Some");
            if !(0.0..=0.5).contains(&m) {
                ctx.error(
                    "V-072",
                    &at.key("lease_safety_margin"),
                    loc,
                    format!(
                        "lease_safety_margin must be 0..=0.5, got {}",
                        shown_value(l, &m)
                    ),
                );
            } else if !(0.05..=0.30).contains(&m) {
                ctx.warning(
                    "V-072",
                    &at.key("lease_safety_margin"),
                    loc,
                    format!(
                        "lease_safety_margin {} is outside the recommended 0.05..=0.30",
                        shown_value(l, &m)
                    ),
                );
            }
        }
        // V-074
        at_least(
            ctx,
            "V-074",
            &c.max_concurrent_handoffs,
            &at.key("max_concurrent_handoffs"),
            1,
            "max_concurrent_handoffs",
        );
        at_least(
            ctx,
            "V-074",
            &c.max_concurrent_takeovers,
            &at.key("max_concurrent_takeovers"),
            1,
            "max_concurrent_takeovers",
        );
        // V-075
        if let Some((LockBackend::Kubernetes, loc)) =
            val(ctx, &c.lock_backend, &at.key("lock_backend"))
        {
            ctx.error(
                "V-075",
                &at.key("lock_backend"),
                loc,
                "lock_backend kubernetes is reserved and not implemented in v1; use storage",
            );
        }
        if let Some(m) = &c.memberlist {
            gossip_timers(m, &at.key("memberlist"), ctx);
        }
    }
    // V-097
    if let Some(t) = &g.tracing
        && let Some((r, loc)) = val(
            ctx,
            &t.sample_ratio,
            &root.key("tracing").key("sample_ratio"),
        )
        && !(0.0..=1.0).contains(&r)
    {
        let l = t.sample_ratio.as_ref().expect("val returned Some");
        ctx.error(
            "V-097",
            &root.key("tracing").key("sample_ratio"),
            loc,
            format!("sample_ratio must be 0..=1, got {}", shown_value(l, &r)),
        );
    }
    if let Some(headers) = g.tracing.as_ref().and_then(|t| t.headers.as_ref()) {
        http_headers(ctx, headers, &root.key("tracing").key("headers"));
    }
    if let Some(c) = &g.console {
        console(c, &root.key("console"), ctx);
    }
    // V-138; at most ADVERTISE_URL_MAX characters, so that it fits every gossip packet.
    if let Some(l) = g.api.as_ref().and_then(|a| a.advertise_url.as_ref())
        && let Some(url) = ctx.text(l, &root.key("api").key("advertise_url"))
        && (!origin_url(url.trim()) || url.trim().len() > ADVERTISE_URL_MAX)
    {
        ctx.error(
            "V-138",
            &root.key("api").key("advertise_url"),
            l.loc(),
            format!(
                "advertise_url must be an absolute http or https URL with a host and nothing \
                 after it (no path, query or fragment), at most {ADVERTISE_URL_MAX} characters"
            ),
        );
    }
    // V-101
    if let Some(a) = &g.azure
        && let Some((name, loc)) = val(ctx, &a.account_name, &root.key("azure").key("account_name"))
    {
        let ok = (3..=24).contains(&name.len())
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
        if !ok {
            let leaf = a.account_name.as_ref().expect("val returned Some");
            ctx.error(
                "V-101",
                &root.key("azure").key("account_name"),
                loc,
                format!(
                    "{} is not a storage account name (3-24 lower-case letters and digits)",
                    shown(leaf, &name)
                ),
            );
        }
    }
    // V-141
    let mc_at = root.key("sink").key("delta").key("merge_concurrency");
    if let Some(d) = g.sink.as_ref().and_then(|s| s.delta.as_ref())
        && let Some((crate::MergeConcurrency::Count(n), loc)) =
            val(ctx, &d.merge_concurrency, &mc_at)
        && !(1..=1024).contains(&n)
    {
        ctx.error(
            "V-141",
            &mc_at,
            loc,
            format!("merge_concurrency must be 1 to 1024 MERGEs, off or auto, got {n}"),
        );
    }
}

/// The rules of this module that read one field of a `RawPipeline`-shaped block. Shared by the
/// per-pipeline pass (`cross_field: true`, unchanged) and the `defaults`-alone pass
/// (`cross_field: false`, which skips V-107 — a partition's `n`/`width` against its `transform` —
/// and V-112's backoff-order half — `base_backoff` against `max_backoff`).
fn pipeline_fields(at: &At, p: &RawPipeline, ctx: &mut Ctx, cross_field: bool) {
    // V-140
    duration_within(
        ctx,
        "V-140",
        &p.lag_target,
        &at.key("lag_target"),
        (1, DAY),
        "lag_target",
    );
    // V-118
    if let Some(t) = p.source.as_ref().and_then(|s| s.timeouts.as_ref()) {
        let snap_at = at.key("source").key("timeouts").key("snapshot");
        if let Some((v, loc)) = val(ctx, &t.snapshot, &snap_at)
            && v < Duration::from_secs(10)
        {
            let l = t.snapshot.as_ref().expect("val returned Some");
            // Duration has no `Display`: redact by hand, like V-112.
            let shown = if is_templated(l) {
                format!("{:?} (resolved value hidden)", l.text())
            } else {
                crate::units::format_duration(v)
            };
            ctx.error(
                "V-118",
                &snap_at,
                loc,
                format!("timeouts.snapshot must be at least 10s, got {shown}"),
            );
        }
    }
    // V-121: `@master_heartbeat_period`'s range.
    if let Some(my) = p.source.as_ref().and_then(|s| s.mysql.as_ref()) {
        let hb_at = at.key("source").key("mysql").key("heartbeat");
        if let Some((v, loc)) = val(ctx, &my.heartbeat, &hb_at)
            && !(Duration::from_secs(1)..=Duration::from_secs(4_294_967)).contains(&v)
        {
            let l = my.heartbeat.as_ref().expect("val returned Some");
            let shown = if is_templated(l) {
                format!("{:?} (resolved value hidden)", l.text())
            } else {
                crate::units::format_duration(v)
            };
            ctx.error(
                "V-121",
                &hb_at,
                loc,
                format!("heartbeat must be between 1s and 4294967s, got {shown}"),
            );
        }
    }
    if let Some(src) = p.source.as_ref() {
        source_kafka(src, &at.key("source"), ctx);
    }
    if let Some(pg) = p.source.as_ref().and_then(|s| s.postgres.as_ref()) {
        // V-170
        let hb_at = at.key("source").key("postgres").key("heartbeat");
        if let Some((v, loc)) = val(ctx, &pg.heartbeat, &hb_at)
            && v.is_zero()
        {
            ctx.error("V-170", &hb_at, loc, "heartbeat must be above zero");
        }
        // V-104
        let lag_at = at.key("source").key("postgres").key("max_wal_lag_bytes");
        if let Some(Some(l)) = &pg.max_wal_lag_bytes
            && let Some(v) = ctx.value(l, &lag_at)
            && v.bytes() < 64 * ByteSize::MIB
        {
            ctx.error(
                "V-104",
                &lag_at,
                l.loc(),
                format!(
                    "max_wal_lag_bytes must be at least 64MiB when set, got {}",
                    shown_value(l, &v)
                ),
            );
        }
    }
    if let Some(t) = &p.tables {
        let t_at = at.key("tables");
        if let Some(s) = &t.snapshots {
            let s_at = t_at.key("snapshots");
            // V-027, V-108
            at_least(
                ctx,
                "V-027",
                &s.parallelism,
                &s_at.key("parallelism"),
                1,
                "snapshots.parallelism",
            );
            if let Some((n, loc)) = val(ctx, &s.chunk_size, &s_at.key("chunk_size")) {
                if n < 1 {
                    ctx.error(
                        "V-108",
                        &s_at.key("chunk_size"),
                        loc,
                        "snapshots.chunk_size must be at least 1",
                    );
                } else if n > 1_000_000 {
                    let l = s.chunk_size.as_ref().expect("val returned Some");
                    ctx.warning(
                        "V-108",
                        &s_at.key("chunk_size"),
                        loc,
                        format!(
                            "snapshots.chunk_size {} is above 1000000: long chunk transactions and large memory",
                            shown_value(l, &n)
                        ),
                    );
                }
            }
        }
        // V-107: relates a partition's `transform` to its `n`/`width`, so it's skipped for the
        // `defaults`-alone pass (§8.6) — it still runs once the pipeline is merged.
        if cross_field {
            for (table, fields) in t.partitioning.iter().flatten() {
                for (i, f) in fields.iter().enumerate() {
                    partition_field(f, &t_at.key("partitioning").key(table).index(i), ctx);
                }
            }
        }
    }
    if let Some(s) = &p.sink {
        sink(s, &at.key("sink"), ctx, cross_field);
    }
}

fn partition_field(f: &RawPartitionField, at: &At, ctx: &mut Ctx) {
    let Some((transform, loc)) = val(ctx, &f.transform, &at.key("transform")) else {
        return;
    };
    let n = val(ctx, &f.n, &at.key("n"));
    let width = val(ctx, &f.width, &at.key("width"));
    match transform {
        Transform::Bucket => match n {
            Some((v, _)) if v >= 1 => {}
            _ => ctx.error("V-107", &at.key("n"), loc, "transform bucket needs n >= 1"),
        },
        Transform::Truncate => match width {
            Some((v, _)) if v >= 1 => {}
            _ => ctx.error(
                "V-107",
                &at.key("width"),
                loc,
                "transform truncate needs width >= 1",
            ),
        },
        _ => {}
    }
    if transform != Transform::Bucket && f.n.is_some() {
        let l = f.transform.as_ref().expect("val returned Some");
        ctx.error(
            "V-107",
            &at.key("n"),
            loc,
            format!(
                "n applies only to transform bucket, not {}",
                shown_value(l, &transform)
            ),
        );
    }
    if transform != Transform::Truncate && f.width.is_some() {
        let l = f.transform.as_ref().expect("val returned Some");
        ctx.error(
            "V-107",
            &at.key("width"),
            loc,
            format!(
                "width applies only to transform truncate, not {}",
                shown_value(l, &transform)
            ),
        );
    }
}

fn sink(s: &RawSink, at: &At, ctx: &mut Ctx, cross_field: bool) {
    // V-089: the value only; a sink that doesn't append refuses changelog at start (its
    // capabilities), not here (S-M19a.2)
    val(ctx, &s.write_mode, &at.key("write_mode"));
    // V-142, V-143: the values
    if let Some(o) = &s.object_store {
        let o_at = at.key("object_store");
        val(ctx, &o.encoding, &o_at.key("encoding"));
        val(ctx, &o.compression, &o_at.key("compression"));
    }
    if let Some(k) = &s.kafka {
        kafka(k, &at.key("kafka"), ctx);
    }
    // V-147: a Kafka sink's prefix starts its topics' names.
    if ctx.peek(&s.kind) == Some(SinkType::Kafka)
        && let Some(l) = &s.prefix
        && let Some(prefix) = ctx.text(l, &at.key("prefix"))
        && !kafka_prefix(&prefix)
    {
        let shown_prefix = shown(l, &prefix);
        ctx.error(
            "V-147",
            &at.key("prefix"),
            l.loc(),
            format!(
                "a kafka sink's prefix starts its topics' names: 1 to {KAFKA_PREFIX_MAX} of a-z, A-Z, 0-9, '.', '_' and '-', got {shown_prefix}"
            ),
        );
    }
    // V-109
    let rows_at = at.key("max_transaction_batch_rows");
    if let Some(Some(l)) = &s.max_transaction_batch_rows
        && let Some(v) = ctx.value(l, &rows_at)
    {
        if v < 1 {
            ctx.error(
                "V-109",
                &rows_at,
                l.loc(),
                "max_transaction_batch_rows must be at least 1 when set",
            );
        } else if v < 1000 {
            ctx.warning(
                "V-109",
                &rows_at,
                l.loc(),
                format!(
                    "max_transaction_batch_rows {} is below 1000: many small commits",
                    shown_value(l, &v)
                ),
            );
        }
    }
    // V-110, V-111
    if let Some((v, loc)) = val(
        ctx,
        &s.max_transaction_buffer_bytes,
        &at.key("max_transaction_buffer_bytes"),
    ) && v.bytes() < 16 * ByteSize::MIB
    {
        let l = s
            .max_transaction_buffer_bytes
            .as_ref()
            .expect("val returned Some");
        ctx.error(
            "V-110",
            &at.key("max_transaction_buffer_bytes"),
            loc,
            format!(
                "max_transaction_buffer_bytes must be at least 16MiB, got {}",
                shown_value(l, &v)
            ),
        );
    }
    at_least(
        ctx,
        "V-111",
        &s.buffer_capacity_rows,
        &at.key("buffer_capacity_rows"),
        1,
        "buffer_capacity_rows",
    );
    if let Some(d) = &s.delta {
        let d_at = at.key("delta");
        // V-119
        let mem_at = d_at.key("merge_memory_limit");
        if let Some(Some(l)) = &d.merge_memory_limit
            && let Some(v) = ctx.value(l, &mem_at)
            && v.bytes() < 16 * ByteSize::MIB
        {
            ctx.error(
                "V-119",
                &mem_at,
                l.loc(),
                format!(
                    "merge_memory_limit must be at least 16MiB when set, got {}",
                    shown_value(l, &v)
                ),
            );
        }
        // V-092, V-088
        if let Some((ColumnMapping::Name, loc)) =
            val(ctx, &d.column_mapping, &d_at.key("column_mapping"))
        {
            ctx.error("V-092", &d_at.key("column_mapping"), loc, "column_mapping name is rejected in v1: delta-rs refuses ADD COLUMN on column-mapped tables");
        }
        let cat_at = d_at.key("catalog").key("type");
        if let Some(c) = &d.catalog
            && let Some((kind, loc)) = val(ctx, &c.kind, &cat_at)
            && kind != DeltaCatalogType::None
        {
            ctx.error(
                "V-088",
                &cat_at,
                loc,
                format!(
                    "delta catalog type {kind} is reserved; v1 writes path-based tables (none)"
                ),
            );
        }
    }
    if let Some(c) = s.iceberg.as_ref().and_then(|i| i.catalog.as_ref()) {
        catalog(c, &at.key("iceberg").key("catalog"), ctx, cross_field);
    }
}

fn catalog(c: &RawCatalog, at: &At, ctx: &mut Ctx, cross_field: bool) {
    // V-112
    if let Some(r) = &c.retry {
        let r_at = at.key("retry");
        at_least(
            ctx,
            "V-112",
            &r.max_attempts,
            &r_at.key("max_attempts"),
            1,
            "retry.max_attempts",
        );
        // The backoff-order half relates `base_backoff` to `max_backoff`, so it's skipped for the
        // `defaults`-alone pass (§8.6) — it still runs once the pipeline is merged.
        if cross_field {
            let base = r
                .base_backoff
                .as_ref()
                .map_or(Some(Duration::from_secs(1)), |l| {
                    ctx.value(l, &r_at.key("base_backoff"))
                });
            let max = r
                .max_backoff
                .as_ref()
                .map_or(Some(Duration::from_secs(30)), |l| {
                    ctx.value(l, &r_at.key("max_backoff"))
                });
            if let (Some(b), Some(m)) = (base, max)
                && b > m
            {
                // Duration has no `Display`, so `shown_value` doesn't apply; redact by hand from
                // the same "is this leaf a template" test it uses.
                let shown_duration = |leaf: &Option<Leaf<Duration>>, d: Duration| match leaf {
                    Some(l) if is_templated(l) => format!("{:?} (resolved value hidden)", l.text()),
                    _ => crate::units::format_duration(d),
                };
                ctx.error(
                    "V-112",
                    &r_at,
                    None,
                    format!(
                        "retry.base_backoff {} is above max_backoff {}",
                        shown_duration(&r.base_backoff, b),
                        shown_duration(&r.max_backoff, m)
                    ),
                );
            }
        }
    }
    // V-115
    let hive_declared = ctx.peek(&c.kind) == Some(CatalogKind::Hive);
    if let Some(h) = &c.hive {
        ctx.error("V-115", &at.key("hive"), h.url.as_ref().and_then(|l| l.loc()), "the Hive catalog is rejected: the pinned iceberg-rust HMS catalog cannot commit (DA-CAT-6)");
    } else if hive_declared {
        ctx.error("V-115", &at.key("type"), c.kind.as_ref().and_then(|l| l.loc()), "the Hive catalog is rejected: the pinned iceberg-rust HMS catalog cannot commit (DA-CAT-6)");
    }
    // V-116
    if let Some(r) = &c.rest
        && let Some((RestAuth::Sigv4, loc)) = val(ctx, &r.auth, &at.key("rest").key("auth"))
    {
        ctx.error("V-116", &at.key("rest").key("auth"), loc, "rest auth sigv4 is rejected: the pinned iceberg-rust REST client has no SigV4 signing (DA-CAT-7); on AWS use catalog.glue");
    }
}

/// V-126: a header HTTP takes. The value isn't echoed: it is a secret.
fn http_headers(ctx: &mut Ctx, headers: &BTreeMap<String, Leaf<String>>, at: &At) {
    for (name, leaf) in headers {
        let token = !name.is_empty()
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b));
        if !token {
            ctx.error(
                "V-126",
                &at.key(name),
                leaf.loc(),
                format!("header name {name:?} isn't an HTTP token"),
            );
            continue;
        }
        if let Some(value) = ctx.text(leaf, &at.key(name))
            && !value
                .bytes()
                .all(|b| b == b'\t' || (b' '..=b'~').contains(&b))
        {
            ctx.error(
                "V-126",
                &at.key(name),
                leaf.loc(),
                format!("header {name}'s value holds a control or non-ASCII character"),
            );
        }
    }
}

/// The longest `globals.api.advertise_url` (V-138): a node's metadata, which holds it, goes in
/// every gossip packet of at most 1400 bytes.
const ADVERTISE_URL_MAX: usize = 255;

/// An `http(s)://host[:port]` URL, a trailing `/` at most: where a node is reached, not a page.
/// The host is non-empty (an IPv6 host in brackets); a written port is 1 to 65535.
fn origin_url(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    let Some(r) = lower
        .strip_prefix("https://")
        .or_else(|| lower.strip_prefix("http://"))
    else {
        return false;
    };
    let authority = r.strip_suffix('/').unwrap_or(r);
    if authority.contains(['/', '?', '#', '@']) || authority.contains(char::is_whitespace) {
        return false;
    }
    let (host, port) = match authority.strip_prefix('[') {
        Some(v6) => match v6.split_once(']') {
            Some((inner, "")) => (inner, None),
            Some((inner, after)) => match after.strip_prefix(':') {
                Some(p) => (inner, Some(p)),
                None => return false,
            },
            None => return false,
        },
        None => match authority.split_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (authority, None),
        },
    };
    !host.is_empty() && !host.contains(['[', ']']) && port.is_none_or(valid_port)
}

/// A port written as 1 to 5 digits, 1 to 65535.
fn valid_port(p: &str) -> bool {
    p.len() <= 5
        && p.bytes().all(|b| b.is_ascii_digit())
        && matches!(p.parse::<u32>(), Ok(1..=65535))
}

/// Whether `text` is an absolute `http`/`https` URL with a host.
fn http_url(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    let rest = lower
        .strip_prefix("https://")
        .or_else(|| lower.strip_prefix("http://"));
    rest.is_some_and(|r| {
        let host = r.split(['/', '?', '#']).next().unwrap_or("");
        !host.is_empty() && !host.contains(char::is_whitespace)
    })
}

/// Whether an http(s) URL names a user (`user@`, `user:password@`) in its authority.
fn has_userinfo(text: &str) -> bool {
    let rest = text.split_once("://").map_or(text, |(_, r)| r);
    rest.split(['/', '?', '#'])
        .next()
        .is_some_and(|authority| authority.contains('@'))
}

/// Whether an http(s) URL has anything after its authority but a single `/`.
fn has_path(text: &str) -> bool {
    let rest = text.split_once("://").map_or(text, |(_, r)| r);
    rest.find('/').is_some_and(|i| &rest[i..] != "/")
}

const MINUTE: u64 = 60;
const HOUR: u64 = 3600;
const DAY: u64 = 24 * HOUR;

/// `rule` when `leaf` is outside `low..=high` seconds; `what` names it in the message. A templated
/// value is shown as written, not resolved.
fn duration_within(
    ctx: &mut Ctx,
    rule: &str,
    leaf: &Option<Leaf<Duration>>,
    at: &At,
    (low, high): (u64, u64),
    what: &str,
) {
    if let Some((d, loc)) = val(ctx, leaf, at)
        && !(Duration::from_secs(low)..=Duration::from_secs(high)).contains(&d)
    {
        let l = leaf.as_ref().expect("val returned Some");
        let shown = if is_templated(l) {
            format!("{:?} (resolved value hidden)", l.text())
        } else {
            crate::units::format_duration(d)
        };
        ctx.error(
            rule,
            at,
            loc,
            format!(
                "{what} must be {} to {}, got {shown}",
                crate::units::format_duration(Duration::from_secs(low)),
                crate::units::format_duration(Duration::from_secs(high)),
            ),
        );
    }
}

/// V-139: `globals.console.attention`'s bounds.
fn attention(a: &RawAttention, at: &At, ctx: &mut Ctx) {
    for (leaf, key, bounds) in [
        (&a.lag_rising_over, "lag_rising_over", (MINUTE, HOUR)),
        (&a.paused_for, "paused_for", (MINUTE, 7 * DAY)),
        (
            &a.failed_jobs_within,
            "failed_jobs_within",
            (HOUR, 30 * DAY),
        ),
        (&a.lease_losses_within, "lease_losses_within", (MINUTE, DAY)),
        (&a.unheld_for, "unheld_for", (5, 10 * MINUTE)),
        (&a.removal_pending_for, "removal_pending_for", (30, HOUR)),
    ] {
        duration_within(ctx, "V-139", leaf, &at.key(key), bounds, key);
    }
    let share_at = at.key("wal_share");
    if let Some((v, loc)) = val(ctx, &a.wal_share, &share_at)
        && !(v > 0.0 && v <= 1.0)
    {
        let l = a.wal_share.as_ref().expect("val returned Some");
        ctx.error(
            "V-139",
            &share_at,
            loc,
            format!(
                "wal_share must be over 0 and at most 1, got {}",
                shown_value(l, &v)
            ),
        );
    }
    at_least(
        ctx,
        "V-139",
        &a.wal_without_limit,
        &at.key("wal_without_limit"),
        ByteSize(64 * ByteSize::MIB),
        "wal_without_limit",
    );
}

/// §6.8: V-128…V-132, and V-126 on the Prometheus headers. URLs aren't echoed: they may come
/// from a variable.
fn console(c: &RawConsole, at: &At, ctx: &mut Ctx) {
    // V-128
    if let Some(l) = &c.session_key
        && let Some(key) = ctx.text(l, &at.key("session_key"))
        && key.len() < 32
    {
        ctx.error(
            "V-128",
            &at.key("session_key"),
            l.loc(),
            format!(
                "session_key holds {} bytes; it needs at least 32",
                key.len()
            ),
        );
    }
    // V-129
    if let Some(l) = &c.public_url
        && let Some(url) = ctx.text(l, &at.key("public_url"))
        && (!http_url(url.trim())
            || url.contains(['?', '#'])
            || has_userinfo(url.trim())
            || has_path(url.trim()))
    {
        ctx.error(
            "V-129",
            &at.key("public_url"),
            l.loc(),
            "public_url must be an absolute http or https URL with no user information (user@), path, query or fragment: the console is served at the root of its host",
        );
    }
    // V-132
    let range = |ctx: &mut Ctx, leaf: &Option<Leaf<Duration>>, at: &At, low, high, what: &str| {
        duration_within(ctx, "V-132", leaf, at, (low, high), what);
    };
    range(
        ctx,
        &c.session_ttl,
        &at.key("session_ttl"),
        5 * 60,
        7 * DAY,
        "session_ttl",
    );
    if let Some(h) = &c.history {
        range(
            ctx,
            &h.retention,
            &at.key("history").key("retention"),
            HOUR,
            30 * DAY,
            "history.retention",
        );
    }
    if let Some(e) = &c.events {
        range(
            ctx,
            &e.retention,
            &at.key("events").key("retention"),
            DAY,
            400 * DAY,
            "events.retention",
        );
    }
    if let Some(a) = &c.attention {
        attention(a, &at.key("attention"), ctx);
    }
    let Some(p) = &c.prometheus else {
        return;
    };
    let p_at = at.key("prometheus");
    // V-137
    let url_missing = missing(ctx, &p.url, &p_at.key("url"));
    if url_missing {
        ctx.error("V-137", &p_at.key("url"), None, "prometheus needs url");
    }
    if let Some(b) = &p.basic {
        let b_at = p_at.key("basic");
        for (key, leaf) in [("user", &b.user), ("password", &b.password)] {
            if missing(ctx, leaf, &b_at.key(key)) {
                ctx.error(
                    "V-137",
                    &b_at.key(key),
                    None,
                    format!("prometheus.basic needs {key}"),
                );
            }
        }
    }
    // V-130
    if !url_missing
        && let Some(l) = &p.url
        && let Some(url) = ctx.text(l, &p_at.key("url"))
        && !http_url(url.trim())
    {
        ctx.error(
            "V-130",
            &p_at.key("url"),
            l.loc(),
            "prometheus.url must be an absolute http or https URL",
        );
    }
    // V-131
    if p.basic.is_some() && p.bearer_token.is_some() {
        ctx.error(
            "V-131",
            &p_at,
            p.bearer_token.as_ref().and_then(|l| l.loc()),
            "prometheus takes basic or bearer_token, not both",
        );
    }
    for (name, leaf) in p.extra_labels.iter().flatten() {
        let mut bytes = name.bytes();
        let label = bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
            && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
            && !name.starts_with("__");
        if !label {
            ctx.error(
                "V-131",
                &p_at.key("extra_labels").key(name),
                leaf.loc(),
                format!(
                    "extra_labels key {name:?} isn't a Prometheus label name (or starts with __)"
                ),
            );
        }
    }
    if let Some(headers) = &p.headers {
        http_headers(ctx, headers, &p_at.key("headers"));
    }
}

/// The longest prefix V-147 allows: a topic's name is at most 249 characters, and the prefix
/// leaves room for `.<schema>.<table>`.
pub(crate) const KAFKA_PREFIX_MAX: usize = 200;

/// The librdkafka properties the Kafka sink sets itself, which `sink.kafka.properties` can't
/// (V-150): its delivery guarantee, its security and its encoding rest on them. Their aliases
/// are refused too (an alias and its key in one client config win in no set order), and so are
/// `plugin.library.paths` (a plugin loads a library) and every key with `sasl` or `ssl` in its
/// name ([`kafka_owned_property`]).
pub(crate) const KAFKA_OWNED_PROPERTIES: &[&str] = &[
    "bootstrap.servers",
    "transactional.id",
    "enable.idempotence",
    "acks",
    "partitioner",
    "compression.type",
    "compression.codec",
    "message.max.bytes",
    "transaction.timeout.ms",
    "security.protocol",
    "isolation.level",
    "enable.auto.commit",
    "enable.partition.eof",
    "group.id",
    // librdkafka's aliases of the above
    "metadata.broker.list",
    "request.required.acks",
    "auto.commit.enable",
    // Not an alias: it makes the client load a shared library (S-M20c.10).
    "plugin.library.paths",
];

/// The largest `sink.kafka.max_message_bytes` (V-151): librdkafka's `message.max.bytes`
/// maximum, above which the producer isn't created.
pub(crate) const KAFKA_MESSAGE_MAX: u64 = 1_000_000_000;

/// V-150: a librdkafka property `sink.kafka.properties` can't set. librdkafka's property names
/// are case-sensitive, so the key is compared as it is.
pub(crate) fn kafka_owned_property(key: &str) -> bool {
    KAFKA_OWNED_PROPERTIES.contains(&key) || key.contains("sasl") || key.contains("ssl")
}

fn kafka_prefix(p: &str) -> bool {
    (1..=KAFKA_PREFIX_MAX).contains(&p.len()) && kafka_name_chars(p)
}

/// The part of a Kafka topic name the sink reserves for its markers topics (`_data_avalanche_`):
/// a markers topic has it, a table's topic never does, so a reader (from 1.5, the Kafka source)
/// can always tell them apart.
pub(crate) const KAFKA_RESERVED: &str = "_data_avalanche_";

/// The characters of a Kafka topic name.
fn kafka_name_chars(s: &str) -> bool {
    s.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// V-153: `{prefix}`, `{schema}` and `{table}` and the characters of a topic name; nothing
/// reserved. `None` when it is valid, else why not.
pub(crate) fn kafka_topic_template(t: &str) -> Option<String> {
    if t.is_empty() {
        return Some("it is empty".into());
    }
    let mut rest = t;
    let mut literal = String::new();
    while let Some(open) = rest.find('{') {
        literal.push_str(&rest[..open]);
        let Some(close) = rest[open..].find('}') else {
            return Some("a '{' has no '}'".into());
        };
        let name = &rest[open + 1..open + close];
        if !matches!(name, "prefix" | "schema" | "table") {
            return Some(format!(
                "{{{name}}} isn't a placeholder: {{prefix}}, {{schema}} and {{table}} are"
            ));
        }
        rest = &rest[open + close + 1..];
    }
    literal.push_str(rest);
    if literal.contains('}') {
        return Some("a '}' has no '{'".into());
    }
    if !kafka_name_chars(&literal) {
        return Some("a topic name has only a-z, A-Z, 0-9, '.', '_' and '-'".into());
    }
    if literal.contains(KAFKA_RESERVED) {
        return Some(format!(
            "{KAFKA_RESERVED:?} is reserved for the markers topic"
        ));
    }
    None
}

/// The keys the Kafka source sets on its consumer, and their librdkafka aliases (V-166).
pub(crate) const KAFKA_SOURCE_OWNED_PROPERTIES: &[&str] = &[
    "bootstrap.servers",
    "group.id",
    "enable.auto.commit",
    "enable.auto.offset.store",
    "auto.offset.reset",
    "isolation.level",
    "enable.partition.eof",
    "statistics.interval.ms",
    "security.protocol",
    "metadata.broker.list",
    "auto.commit.enable",
    "plugin.library.paths",
];

/// V-166: a key the source sets, a security setting, or a plugin.
pub(crate) fn kafka_source_owned_property(key: &str) -> bool {
    KAFKA_SOURCE_OWNED_PROPERTIES.contains(&key) || key.contains("sasl") || key.contains("ssl")
}

/// V-164: a source topic template is a sink's (V-153) naming both `{schema}` and `{table}`, each
/// once: the topic name gives back the table.
pub(crate) fn kafka_source_topic_template(t: &str) -> Option<String> {
    if let Some(why) = kafka_topic_template(t) {
        return Some(why);
    }
    for p in ["{schema}", "{table}", "{prefix}"] {
        if t.matches(p).count() > 1 {
            return Some(format!("{p} appears more than once"));
        }
    }
    if !(t.contains("{schema}") && t.contains("{table}")) {
        return Some(
            "it names both {schema} and {table}, so a topic's name gives its table".into(),
        );
    }
    None
}

/// The Kafka source (V-148, V-163, V-164, V-165's form, V-166, V-167, V-168). An empty
/// `group_id` is absent, so it takes its default.
fn source_kafka(src: &RawSource, at: &At, ctx: &mut Ctx) {
    let kafka = ctx.peek(&src.kind) == Some(SourceType::Kafka);
    // V-168: rows can't be read back from a topic (M21a's capability, refused here first).
    if kafka && ctx.peek(&src.toast_strategy) == Some(ToastStrategy::ReQuery) {
        ctx.error(
            "V-168",
            &at.key("toast_strategy"),
            src.toast_strategy.as_ref().and_then(|l| l.loc()),
            "source.toast_strategy re_query isn't supported with source.type kafka: rows can't be read back from a topic",
        );
    }
    let Some(k) = &src.kafka else { return };
    let at = &at.key("kafka");
    // V-164
    let t_at = at.key("topic");
    if let Some(l) = &k.topic
        && let Some(t) = ctx.text(l, &t_at)
        && let Some(why) = kafka_source_topic_template(&t)
    {
        ctx.error(
            "V-164",
            &t_at,
            l.loc(),
            format!(
                "source.kafka.topic {}: {}",
                shown(l, &t),
                if is_templated(l) {
                    "it isn't a valid topic template (see source.kafka.topic: its placeholders and the characters a topic allows)"
                        .to_owned()
                } else {
                    why
                }
            ),
        );
    }
    // V-165: the prefix's form (its presence is structure's)
    let p_at = at.key("prefix");
    if let Some(l) = &k.prefix
        && let Some(prefix) = ctx.text(l, &p_at)
        && !prefix.is_empty()
        && !kafka_prefix(&prefix)
    {
        ctx.error(
            "V-165",
            &p_at,
            l.loc(),
            format!(
                "source.kafka.prefix {}: 1 to {KAFKA_PREFIX_MAX} of a-z, A-Z, 0-9, '.', '_' and '-'",
                shown(l, &prefix)
            ),
        );
    }
    val(ctx, &k.security_protocol, &at.key("security_protocol"));
    if let Some(sasl) = &k.sasl {
        val(ctx, &sasl.mechanism, &at.key("sasl").key("mechanism"));
    }
    val(ctx, &k.offset_reset_action, &at.key("offset_reset_action"));
    val(ctx, &k.envelope, &at.key("envelope"));
    val(ctx, &k.encoding, &at.key("encoding"));
    if let Some(r) = &k.schema_registry {
        registry(r, &at.key("schema_registry"), "source.kafka", ctx);
    }
    // V-167
    let hb_at = at.key("heartbeat");
    if let Some((v, loc)) = val(ctx, &k.heartbeat, &hb_at)
        && !(Duration::from_secs(1)..=Duration::from_secs(600)).contains(&v)
    {
        ctx.error(
            "V-167",
            &hb_at,
            loc,
            "source.kafka.heartbeat must be between 1s and 10m",
        );
    }
    // V-166
    for key in k.properties.iter().flat_map(BTreeMap::keys) {
        if kafka_source_owned_property(key) {
            ctx.error(
                "V-166",
                &at.key("properties").key(key.as_str()),
                None,
                format!("source.kafka.properties can't set {key:?}: the source sets it or its alias, or it's a security setting (source.kafka.security_protocol, sasl and tls give those) or a plugin"),
            );
        }
    }
}

/// A `<block>.kafka.schema_registry`: V-148 (its subject strategy) and V-157 (its URL's shape;
/// the URL's presence is structure's).
fn registry(r: &RawSchemaRegistry, at: &At, block: &str, ctx: &mut Ctx) {
    val(ctx, &r.subject_strategy, &at.key("subject_strategy"));
    if let Some(l) = &r.url
        && let Some(url) = ctx.text(l, &at.key("url"))
        && !url.trim().is_empty()
        && (!http_url(&url) || url.contains(['?', '#']) || has_userinfo(&url))
    {
        ctx.error(
            "V-157",
            &at.key("url"),
            l.loc(),
            format!("{block}.schema_registry.url must be an absolute http:// or https:// URL with no user information (user@: give user and password), query or fragment"),
        );
    }
}

/// V-148 (the values), V-150, V-151, V-153 and V-154; V-157 (the registry URL's shape) is
/// delegated to `registry`.
fn kafka(k: &RawKafka, at: &At, ctx: &mut Ctx) {
    // V-153
    let t_at = at.key("topic");
    if let Some(l) = &k.topic
        && let Some(t) = ctx.text(l, &t_at)
        && let Some(why) = kafka_topic_template(&t)
    {
        ctx.error(
            "V-153",
            &t_at,
            l.loc(),
            format!(
                "sink.kafka.topic {}: {}",
                shown(l, &t),
                // a templated topic's reason would quote part of the resolved text
                if is_templated(l) {
                    "it isn't a valid topic template (see sink.kafka.topic: its placeholders and the characters a topic allows)"
                        .to_owned()
                } else {
                    why
                }
            ),
        );
    }
    // V-154
    let m_at = at.key("markers_topic");
    if let Some(l) = &k.markers_topic
        && let Some(m) = ctx.text(l, &m_at)
        && !((1..=249).contains(&m.len()) && kafka_name_chars(&m) && m.contains(KAFKA_RESERVED))
    {
        ctx.error(
            "V-154",
            &m_at,
            l.loc(),
            format!("sink.kafka.markers_topic {}: a topic name of 1 to 249 of a-z, A-Z, 0-9, '.', '_' and '-' that contains {KAFKA_RESERVED:?} (reserved for markers topics)", shown(l, &m)),
        );
    }
    val(ctx, &k.security_protocol, &at.key("security_protocol"));
    val(ctx, &k.compression, &at.key("compression"));
    val(ctx, &k.encoding, &at.key("encoding"));
    if let Some(r) = &k.schema_registry {
        registry(r, &at.key("schema_registry"), "sink.kafka", ctx);
    }
    if let Some(sasl) = &k.sasl {
        val(ctx, &sasl.mechanism, &at.key("sasl").key("mechanism"));
    }
    // V-151
    let bytes_at = at.key("max_message_bytes");
    if let Some((v, loc)) = val(ctx, &k.max_message_bytes, &bytes_at)
        && !(ByteSize::KIB..=KAFKA_MESSAGE_MAX).contains(&v.bytes())
    {
        ctx.error(
            "V-151",
            &bytes_at,
            loc,
            "sink.kafka.max_message_bytes must be between 1KiB and 1000000000 bytes (librdkafka's message.max.bytes range)",
        );
    }
    let timeout_at = at.key("transaction_timeout");
    if let Some((v, loc)) = val(ctx, &k.transaction_timeout, &timeout_at)
        && !(Duration::from_secs(1)..=Duration::from_secs(900)).contains(&v)
    {
        ctx.error(
            "V-151",
            &timeout_at,
            loc,
            "sink.kafka.transaction_timeout must be between 1s and 15m (the broker's default ceiling)",
        );
    }
    at_least(
        ctx,
        "V-151",
        &k.partitions,
        &at.key("partitions"),
        1,
        "sink.kafka.partitions",
    );
    at_least(
        ctx,
        "V-151",
        &k.replication_factor,
        &at.key("replication_factor"),
        1,
        "sink.kafka.replication_factor",
    );
    // V-150
    for key in k.properties.iter().flat_map(BTreeMap::keys) {
        if kafka_owned_property(key) {
            ctx.error(
                "V-150",
                &at.key("properties").key(key.as_str()),
                None,
                format!("sink.kafka.properties can't set {key:?}: the sink sets it or its alias, or it's a security setting (sink.kafka.security_protocol, sasl and tls give those) or a plugin"),
            );
        }
    }
}
