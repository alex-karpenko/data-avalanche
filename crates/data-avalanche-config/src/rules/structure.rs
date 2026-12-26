//! §13.1 structure and mutual exclusion, §13.2 requiredness.

use super::{missing, pipeline_at};
use crate::ctx::{At, Ctx, is_templated, shown_value};
use crate::diag::PARSE;
use crate::enums::{
    CatalogKind, KafkaEncoding, KafkaSecurity, SaslMechanism, SinkType, SourceType,
};
use crate::leaf::Leaf;
use crate::path::YamlPath;
use crate::raw::*;
use crate::units::HostPort;

pub(crate) fn check(raw: &RawConfig, merged: &[(String, RawPipeline)], ctx: &mut Ctx) {
    let root = At::config(YamlPath::root());
    // V-014
    match &raw.config_version {
        None => ctx.error(
            "V-014",
            &root.key("config_version"),
            None,
            "config_version is required (current: 1)",
        ),
        Some(l) => {
            if let Some(v) = ctx.value(l, &root.key("config_version"))
                && v != 1
            {
                ctx.error(
                    "V-014",
                    &root.key("config_version"),
                    l.loc(),
                    format!("config_version {} is not supported by this binary, which reads version 1; migrate the file to version 1", shown_value(l, &v)),
                );
            }
        }
    }
    // V-005, V-006
    match &raw.globals {
        None => ctx.error("V-005", &root.key("globals"), None, "globals is required"),
        Some(g) => {
            let at = root.key("globals").key("state").key("bucket");
            let bucket = g.state.as_ref().and_then(|s| s.bucket.clone());
            if missing(ctx, &bucket, &at) {
                ctx.error(
                    "V-006",
                    &at,
                    bucket.and_then(|b| b.loc()),
                    "globals.state.bucket is required",
                );
            }
            if let Some(api) = &g.api {
                credentials_exclusive(
                    ctx,
                    &root.key("globals").key("api"),
                    &api.user,
                    &api.password,
                    &api.credentials_file,
                );
            }
        }
    }
    // V-004
    if raw.pipelines.is_none() {
        ctx.error(
            "V-004",
            &root.key("pipelines"),
            None,
            "pipelines is required (use {} for a deployment with no pipelines)",
        );
    }
    for (name, p) in merged {
        pipeline(name, p, ctx);
    }
}

/// V-065: `credentials_file` excludes `user`/`password` in the same block.
fn credentials_exclusive(
    ctx: &mut Ctx,
    at: &At,
    user: &Option<Leaf<String>>,
    password: &Option<Leaf<String>>,
    file: &Option<Leaf<String>>,
) {
    if let Some(f) = file
        && (user.is_some() || password.is_some())
    {
        ctx.error(
            "V-065",
            &at.key("credentials_file"),
            f.loc(),
            "credentials_file and user/password are mutually exclusive: give one",
        );
    }
}

fn pipeline(name: &str, p: &RawPipeline, ctx: &mut Ctx) {
    let at = pipeline_at(name);
    let default = RawSource::default();
    let src = p.source.as_ref().unwrap_or(&default);
    source(src, &at.key("source"), ctx);
    // V-007: absent, explicit `null` (no list), or an empty list are all "no include".
    let include_at = at.key("tables").key("include");
    let include = p
        .tables
        .as_ref()
        .and_then(|t| t.include.as_ref())
        .and_then(|inner| inner.as_ref());
    if include.is_none_or(|v| v.is_empty()) {
        let loc = include.and_then(|v| v.first()).and_then(|l| l.loc());
        ctx.error(
            "V-007",
            &include_at,
            loc,
            "tables.include is required and must not be empty",
        );
    }
    let default = RawSink::default();
    let s = p.sink.as_ref().unwrap_or(&default);
    sink(s, &at.key("sink"), ctx);
    // V-145: a Kafka sink has no bucket to co-locate the state under.
    if ctx.peek(&s.kind) == Some(SinkType::Kafka) {
        let bucket = p.state.as_ref().and_then(|st| st.bucket.clone());
        if missing(ctx, &bucket, &at.key("state").key("bucket")) {
            ctx.error(
                "V-145",
                &at.key("state").key("bucket"),
                None,
                "a kafka sink has no bucket to keep the pipeline's state under: set state.bucket (on the pipeline or in defaults)",
            );
        }
    }
    required_fields(p, &at, ctx);
}

/// V-156, V-157 and V-158: a registry iff the messages are Avro or Protobuf; its URL,
/// credentials and TLS material consistent; basic credentials not sent in clear.
fn schema_registry(
    block: &str,
    leaves: (&Option<Leaf<KafkaEncoding>>, &Option<RawSchemaRegistry>),
    at: &At,
    ctx: &mut Ctx,
) {
    let (encoding_leaf, registry) = leaves;
    let r_at = at.key("schema_registry");
    let encoding = ctx.peek(encoding_leaf);
    let registered = encoding.is_some_and(KafkaEncoding::registered);
    let Some(r) = registry else {
        if let Some(e) = encoding.filter(|e| e.registered()) {
            ctx.error(
                "V-156",
                &r_at,
                None,
                format!("{block}.encoding {} needs a schema_registry (its url): the messages carry their schemas' registry ids", e.as_str()),
            );
        }
        return;
    };
    if !registered {
        // An unknown encoding is V-148's.
        if encoding_leaf.is_none() || ctx.peek(encoding_leaf) == Some(KafkaEncoding::Json) {
            ctx.error(
                "V-156",
                &r_at,
                None,
                format!("{block}.schema_registry applies only to encoding avro or protobuf (the default is json, whose messages carry their schemas)"),
            );
        }
        return;
    }
    if missing(ctx, &r.url, &r_at.key("url")) {
        ctx.error(
            "V-157",
            &r_at.key("url"),
            None,
            format!(
                "{block}.schema_registry.url is required: the registry's http:// or https:// URL"
            ),
        );
    }
    let pair = r.user.is_some() || r.password.is_some();
    match (pair, r.credentials_file.is_some()) {
        (true, true) => ctx.error(
            "V-157",
            &r_at,
            None,
            format!(
                "{block}.schema_registry takes user and password, or credentials_file, not both"
            ),
        ),
        (true, false) if r.user.is_none() || r.password.is_none() => ctx.error(
            "V-157",
            &r_at,
            None,
            format!("{block}.schema_registry needs both user and password"),
        ),
        _ => {}
    }
    let url = r.url.as_ref().and_then(|l| ctx.peek_text(l));
    let http = url
        .as_deref()
        .is_some_and(|u| u.to_ascii_lowercase().starts_with("http://"));
    if let Some(tls) = &r.tls {
        if http {
            ctx.error(
                "V-157",
                &r_at.key("tls"),
                None,
                format!("{block}.schema_registry.tls applies only to an https:// url"),
            );
        }
        if tls.cert.is_some() != tls.key.is_some() {
            ctx.error(
                "V-157",
                &r_at.key("tls"),
                None,
                format!("{block}.schema_registry.tls.cert and key go together: a client certificate needs its key"),
            );
        }
    }
    // V-158: basic authentication sends the password itself in every request.
    if http && (pair || r.credentials_file.is_some()) {
        ctx.warning(
            "V-158",
            &r_at.key("url"),
            r.url.as_ref().and_then(|l| l.loc()),
            format!("{block}.schema_registry's credentials over an http:// url cross the network unencrypted: use https://"),
        );
    }
}

/// The sink's registry, then its client (V-144, V-149, V-152).
fn kafka(k: &RawKafka, at: &At, ctx: &mut Ctx) {
    schema_registry("sink.kafka", (&k.encoding, &k.schema_registry), at, ctx);
    kafka_client(
        "sink.kafka",
        Client {
            brokers: &k.brokers,
            security_protocol: &k.security_protocol,
            sasl: &k.sasl,
            tls: &k.tls,
        },
        at,
        ctx,
    );
}

/// A Kafka client's leaves, wherever its block is (`sink.kafka`, `source.kafka`).
struct Client<'a> {
    brokers: &'a Option<Vec<Leaf<HostPort>>>,
    security_protocol: &'a Option<Leaf<KafkaSecurity>>,
    sasl: &'a Option<RawSasl>,
    tls: &'a Option<RawKafkaTls>,
}

/// V-144, V-149 and V-152 on the client of `block`: the brokers, the security settings each
/// protocol needs, and PLAIN without TLS.
fn kafka_client(block: &str, k: Client<'_>, at: &At, ctx: &mut Ctx) {
    if k.brokers.as_ref().is_none_or(Vec::is_empty) {
        ctx.error(
            "V-144",
            &at.key("brokers"),
            None,
            format!("{block}.brokers needs at least one host:port"),
        );
    }
    let protocol = match k.security_protocol {
        None => Some(KafkaSecurity::SaslSsl),
        Some(_) => ctx.peek(k.security_protocol),
    };
    let Some(protocol) = protocol else {
        return;
    };
    let (uses_sasl, uses_tls) = match protocol {
        KafkaSecurity::Plaintext => (false, false),
        KafkaSecurity::Ssl => (false, true),
        KafkaSecurity::SaslPlaintext => (true, false),
        KafkaSecurity::SaslSsl => (true, true),
    };
    // A templated protocol shows as its `${VAR}` text, never the value it resolved to (§11.1).
    let name = match k.security_protocol {
        Some(l) if is_templated(l) => format!("{:?} (resolved value hidden)", l.text()),
        _ => protocol.as_str().to_owned(),
    };
    match (k.sasl, uses_sasl) {
        (None, true) => ctx.error(
            "V-149",
            &at.key("sasl"),
            None,
            format!("security_protocol {name} (the default is sasl_ssl) needs a sasl block: user and password, or credentials_file; set security_protocol: plaintext for a broker without authentication"),
        ),
        (Some(_), false) => ctx.error(
            "V-149",
            &at.key("sasl"),
            None,
            format!("{block}.sasl applies only to security_protocol sasl_plaintext or sasl_ssl, not {name}"),
        ),
        (Some(sasl), true) => {
            let s_at = at.key("sasl");
            // V-152: PLAIN sends the password itself, so without TLS it crosses the network
            // readable (SCRAM, the default, never sends it).
            if protocol == KafkaSecurity::SaslPlaintext
                && ctx.peek(&sasl.mechanism) == Some(SaslMechanism::Plain)
            {
                ctx.warning(
                    "V-152",
                    &s_at.key("mechanism"),
                    None,
                    "sasl.mechanism plain over security_protocol sasl_plaintext sends the password unencrypted: use sasl_ssl, or scram-sha-256/512",
                );
            }
            let pair = sasl.user.is_some() || sasl.password.is_some();
            match (pair, sasl.credentials_file.is_some()) {
                (true, true) => ctx.error(
                    "V-149",
                    &s_at,
                    None,
                    format!("{block}.sasl takes user and password, or credentials_file, not both"),
                ),
                (false, false) => ctx.error(
                    "V-149",
                    &s_at,
                    None,
                    format!("{block}.sasl needs user and password, or credentials_file"),
                ),
                (true, false) if sasl.user.is_none() || sasl.password.is_none() => ctx.error(
                    "V-149",
                    &s_at,
                    None,
                    format!("{block}.sasl needs both user and password"),
                ),
                _ => {}
            }
        }
        (None, false) => {}
    }
    if let Some(tls) = k.tls {
        if !uses_tls {
            ctx.error(
                "V-149",
                &at.key("tls"),
                None,
                format!(
                    "{block}.tls applies only to security_protocol ssl or sasl_ssl, not {name}"
                ),
            );
        } else if tls.cert.is_some() != tls.key.is_some() {
            ctx.error(
                "V-149",
                &at.key("tls"),
                None,
                format!("{block}.tls.cert and key go together: a client certificate needs its key"),
            );
        }
    }
}

/// Required fields that §13 gives no V-rule: a strict parse would report them as missing, but the
/// raw model keeps every field optional so that layers can merge, so they are checked after the
/// merge and reported as `PARSE`.
fn required_fields(p: &RawPipeline, at: &At, ctx: &mut Ctx) {
    // F4: spec §11 says any required value that resolves to empty is an error, not just an absent
    // one (`name: ""` must fail exactly as an absent `name` would). Same rule as `missing()`
    // (`rules::missing`), generalized: these fields aren't all `Leaf<String>`, and in the
    // structural pass an unresolved template isn't empty, so it can't yet fail here.
    fn require<T>(ctx: &mut Ctx, at: &At, key: &str, leaf: &Option<Leaf<T>>) {
        let missing = match leaf {
            None => true,
            Some(l) => ctx
                .text(l, &at.key(key))
                .is_some_and(|t| t.trim().is_empty()),
        };
        if missing {
            ctx.error(
                PARSE,
                &at.key(key),
                None,
                format!("missing required field `{key}`"),
            );
        }
    }
    let catalog = p
        .sink
        .as_ref()
        .and_then(|s| s.iceberg.as_ref())
        .and_then(|i| i.catalog.as_ref());
    if let Some(c) = catalog {
        let c_at = at.key("sink").key("iceberg").key("catalog");
        if let Some(g) = &c.glue {
            require(ctx, &c_at.key("glue"), "name", &g.name);
        }
        if let Some(h) = &c.hive {
            require(ctx, &c_at.key("hive"), "url", &h.url);
        }
        if let Some(r) = &c.rest {
            require(ctx, &c_at.key("rest"), "url", &r.url);
        }
    }
    let partitioning = p.tables.as_ref().and_then(|t| t.partitioning.as_ref());
    for (table, fields) in partitioning.into_iter().flatten() {
        let t_at = at.key("tables").key("partitioning").key(table);
        for (i, f) in fields.iter().enumerate() {
            require(ctx, &t_at.index(i), "column", &f.column);
            require(ctx, &t_at.index(i), "transform", &f.transform);
        }
    }
}

fn source(s: &RawSource, at: &At, ctx: &mut Ctx) {
    let kind = if s.kind.is_none() {
        Some(SourceType::Postgres)
    } else {
        ctx.peek(&s.kind)
    };
    // A Kafka source has none of the database checks below. A check that holds for every source
    // goes before this return, or into `kafka_source` too.
    if kind == Some(SourceType::Kafka) {
        kafka_source(s, at, ctx);
        return;
    }
    // V-008, V-009
    if missing(ctx, &s.host, &at.key("host")) {
        ctx.error(
            "V-008",
            &at.key("host"),
            s.host.as_ref().and_then(|l| l.loc()),
            "source.host is required (on the pipeline or in defaults)",
        );
    }
    if missing(ctx, &s.db, &at.key("db")) {
        ctx.error(
            "V-009",
            &at.key("db"),
            s.db.as_ref().and_then(|l| l.loc()),
            "source.db is required (on the pipeline or in defaults)",
        );
    }
    // V-065, V-010
    credentials_exclusive(ctx, at, &s.user, &s.password, &s.credentials_file);
    if s.credentials_file.is_none() {
        for (key, leaf) in [("user", &s.user), ("password", &s.password)] {
            if missing(ctx, leaf, &at.key(key)) {
                ctx.error(
                    "V-010",
                    &at.key(key),
                    leaf.as_ref().and_then(|l| l.loc()),
                    format!("source.{key} is required unless credentials_file is given"),
                );
            }
        }
    }
    // V-001, V-003, V-011
    let Some(kind) = kind else { return };
    let (own, own_present) = match kind {
        SourceType::Postgres => ("postgres", s.postgres.is_some()),
        SourceType::Mysql => ("mysql", s.mysql.is_some()),
        SourceType::Kafka => unreachable!("checked above"),
    };
    // Every `mysql` field has a default, so only a missing `postgres` block is an error (D-M1.5).
    if !own_present && kind == SourceType::Postgres {
        ctx.error(
            "V-001",
            &at.key(own),
            None,
            "source.type is postgres but there is no source.postgres block (publication and slot are required)",
        );
    }
    foreign_engine_blocks(s, own, at, ctx);
    if let (SourceType::Postgres, Some(pg)) = (kind, &s.postgres) {
        let pg_at = at.key("postgres");
        for (key, leaf) in [("publication", &pg.publication), ("slot", &pg.slot)] {
            if missing(ctx, leaf, &pg_at.key(key)) {
                ctx.error(
                    "V-011",
                    &pg_at.key(key),
                    leaf.as_ref().and_then(|l| l.loc()),
                    format!("source.postgres.{key} is required"),
                );
            }
        }
    }
}

/// V-003: an engine block other than `own`'s.
fn foreign_engine_blocks(s: &RawSource, own: &str, at: &At, ctx: &mut Ctx) {
    for (name, present) in [
        ("postgres", s.postgres.is_some()),
        ("mysql", s.mysql.is_some()),
        ("kafka", s.kafka.is_some()),
    ] {
        if present && name != own {
            ctx.error(
                "V-003",
                &at.key(name),
                None,
                format!("source.{name} is not allowed when source.type is {own}"),
            );
        }
    }
}

/// A Kafka source: V-162 (no database keys), V-001 and V-003 (its block), the client (V-144,
/// V-149, V-152) and V-165 (`prefix` iff the topic template names `{prefix}`).
fn kafka_source(s: &RawSource, at: &At, ctx: &mut Ctx) {
    let database_keys = [
        ("host", s.host.is_some()),
        ("port", s.port.is_some()),
        ("db", s.db.is_some()),
        ("user", s.user.is_some()),
        ("password", s.password.is_some()),
        ("credentials_file", s.credentials_file.is_some()),
        ("ssl_mode", s.ssl_mode.is_some()),
        ("ssl_cert", s.ssl_cert.is_some()),
        ("ssl_key", s.ssl_key.is_some()),
        ("ssl_ca", s.ssl_ca.is_some()),
    ];
    for (key, present) in database_keys {
        if present {
            ctx.error(
                "V-162",
                &at.key(key),
                None,
                format!("source.{key} is not allowed when source.type is kafka: the source reads brokers (source.kafka), not a database"),
            );
        }
    }
    foreign_engine_blocks(s, "kafka", at, ctx);
    let Some(k) = &s.kafka else {
        ctx.error(
            "V-001",
            &at.key("kafka"),
            None,
            "source.type is kafka but there is no source.kafka block (brokers are required)",
        );
        return;
    };
    let k_at = at.key("kafka");
    schema_registry(
        "source.kafka",
        (&k.encoding, &k.schema_registry),
        &k_at,
        ctx,
    );
    kafka_client(
        "source.kafka",
        Client {
            brokers: &k.brokers,
            security_protocol: &k.security_protocol,
            sasl: &k.sasl,
            tls: &k.tls,
        },
        &k_at,
        ctx,
    );
    // V-165: the prefix fills `{prefix}`; the default template has it.
    let template = match &k.topic {
        None => Some(crate::resolved::KAFKA_SOURCE_TOPIC_DEFAULT.to_owned()),
        Some(l) => ctx.text(l, &k_at.key("topic")),
    };
    let Some(template) = template else { return };
    let named = template.contains("{prefix}");
    let has = !missing(ctx, &k.prefix, &k_at.key("prefix"));
    if named && !has {
        ctx.error(
            "V-165",
            &k_at.key("prefix"),
            None,
            "source.kafka.prefix is required: source.kafka.topic (by default {prefix}.{schema}.{table}) names {prefix}, the topic prefix Debezium's topic.prefix gives",
        );
    } else if !named && has {
        ctx.error(
            "V-165",
            &k_at.key("prefix"),
            k.prefix.as_ref().and_then(|l| l.loc()),
            "source.kafka.prefix is set but source.kafka.topic doesn't name {prefix}",
        );
    }
}

fn sink(s: &RawSink, at: &At, ctx: &mut Ctx) {
    // V-091, V-012
    if s.kind.is_none() {
        ctx.error(
            "V-091",
            &at.key("type"),
            None,
            "sink.type is required (iceberg, delta, object_store or kafka; there is no default)",
        );
    }
    // V-146: a Kafka sink writes topics; its state needs `state.bucket` (V-145).
    if ctx.peek(&s.kind) == Some(SinkType::Kafka) {
        if let Some(l) = &s.bucket {
            ctx.error(
                "V-146",
                &at.key("bucket"),
                l.loc(),
                "sink.bucket is not allowed when sink.type is kafka (the sink writes topics; set state.bucket for its state)",
            );
        }
    } else if missing(ctx, &s.bucket, &at.key("bucket")) {
        ctx.error(
            "V-012",
            &at.key("bucket"),
            s.bucket.as_ref().and_then(|l| l.loc()),
            "sink.bucket is required (on the pipeline or in defaults)",
        );
    }
    // V-084
    let Some(kind) = ctx.peek(&s.kind) else {
        return;
    };
    let own = match kind {
        SinkType::Iceberg => "iceberg",
        SinkType::Delta => "delta",
        SinkType::ObjectStore => "object_store",
        SinkType::Kafka => "kafka",
    };
    let blocks = [
        ("iceberg", s.iceberg.is_some()),
        ("delta", s.delta.is_some()),
        ("object_store", s.object_store.is_some()),
        ("kafka", s.kafka.is_some()),
    ];
    let own_present = blocks.iter().any(|(b, present)| *b == own && *present);
    // Every `delta` and `object_store` field has a default, so only a missing `iceberg` block is
    // an error (D-M1.5).
    if !own_present && kind == SinkType::Iceberg {
        ctx.error(
            "V-084",
            &at.key(own),
            None,
            "sink.type is iceberg but there is no sink.iceberg block (catalog is required)",
        );
    }
    if !own_present && kind == SinkType::Kafka {
        ctx.error(
            "V-084",
            &at.key(own),
            None,
            "sink.type is kafka but there is no sink.kafka block (brokers is required)",
        );
    }
    if let (SinkType::Kafka, Some(k)) = (kind, &s.kafka) {
        kafka(k, &at.key("kafka"), ctx);
    }
    for (foreign, _) in blocks.iter().filter(|(b, present)| *b != own && *present) {
        ctx.error(
            "V-084",
            &at.key(*foreign),
            None,
            format!("sink.{foreign} is not allowed when sink.type is {own}"),
        );
    }
    // V-013, V-002 and the catalog's exclusivity rules
    if let (SinkType::Iceberg, Some(iceberg)) = (kind, &s.iceberg) {
        let c_at = at.key("iceberg").key("catalog");
        match &iceberg.catalog {
            None => ctx.error(
                "V-013",
                &c_at,
                None,
                "sink.iceberg.catalog is required for an Iceberg sink",
            ),
            Some(c) => catalog(c, &c_at, ctx),
        }
    }
}

fn catalog(c: &RawCatalog, at: &At, ctx: &mut Ctx) {
    let present: Vec<CatalogKind> = [
        (CatalogKind::Glue, c.glue.is_some()),
        (CatalogKind::Hive, c.hive.is_some()),
        (CatalogKind::Rest, c.rest.is_some()),
    ]
    .into_iter()
    .filter_map(|(k, p)| p.then_some(k))
    .collect();
    match present.as_slice() {
        [] => ctx.error(
            "V-002",
            at,
            None,
            "sink.iceberg.catalog needs exactly one of glue, hive, rest",
        ),
        [one] => {
            if let Some(declared) = ctx.peek(&c.kind)
                && declared != *one
            {
                let l = c.kind.as_ref().expect("peek returned Some");
                ctx.error(
                    "V-002",
                    &at.key("type"),
                    l.loc(),
                    format!(
                        "catalog type is {} but the block present is {one}",
                        shown_value(l, &declared)
                    ),
                );
            }
        }
        many => {
            let names: Vec<_> = many.iter().map(|k| k.as_str()).collect();
            ctx.error(
                "V-002",
                at,
                None,
                format!(
                    "sink.iceberg.catalog has {} blocks; give exactly one",
                    names.join(" and ")
                ),
            );
        }
    }
    if let Some(h) = &c.hive {
        credentials_exclusive(
            ctx,
            &at.key("hive"),
            &h.user,
            &h.password,
            &h.credentials_file,
        );
    }
    if let Some(r) = &c.rest {
        let r_at = at.key("rest");
        if let (Some(f), Some(_)) = (&r.token_file, &r.token) {
            ctx.error(
                "V-070",
                &r_at.key("token_file"),
                f.loc(),
                "token_file and token are mutually exclusive: give one",
            );
        }
        if let Some(o) = &r.oauth2
            && let Some(f) = &o.credentials_file
            && (o.client_id.is_some() || o.client_secret.is_some())
        {
            ctx.error("V-066", &r_at.key("oauth2").key("credentials_file"), f.loc(), "oauth2.credentials_file and client_id/client_secret are mutually exclusive: give one");
        }
    }
}
