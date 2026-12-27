//! `reference/configuration.md`: every key of the config file, block by block, with its type,
//! default, reload class, rules and meaning.

use std::collections::BTreeMap;
use std::fmt::Write;

use data_avalanche_config::{
    DocDefault, FIELD_DOCS, Key, KeyShape, Mutability, config_keys, key_mutability,
};

use crate::rules::{RuleTarget, targets};
use crate::{BASE, cell, header};

/// What each block is, said once above its table.
const BLOCKS: &[(&str, &str)] = &[
    (
        "",
        "The file's top level: its version, `globals`, and the `pipelines` map (`defaults` takes the same keys as a pipeline, merged into each, the pipeline winning).",
    ),
    (
        "globals",
        "Settings of the whole cluster, the same on every node.",
    ),
    ("globals.state", "Where the cluster keeps its own state."),
    (
        "globals.api",
        "The management API, `/metrics` and the health probes.",
    ),
    ("globals.api.jwt", "Token verification for `auth: jwt`."),
    (
        "globals.api.oauth2",
        "Token verification for `auth: oauth2`, and the web console's sign-in client.",
    ),
    ("globals.api.tls", "TLS for the API's listener."),
    ("globals.log", "The node's log."),
    (
        "globals.cluster",
        "Membership, the hash ring and the pipelines' leases.",
    ),
    (
        "globals.cluster.memberlist",
        "The gossip (SWIM over UDP). Per-node values come from the environment through `${VAR}`.",
    ),
    (
        "globals.tracing",
        "OTLP/HTTP traces of flushes, commits, snapshot chunks and schema changes.",
    ),
    ("globals.azure", "Azure Blob Storage (`cloud: azure`)."),
    (
        "globals.console",
        "The web console under `/ui/` (off by default), and how long the events and the chart history it reads are kept: they are recorded whether the console is on or off.",
    ),
    (
        "globals.console.history",
        "The built-in chart history each node keeps.",
    ),
    (
        "globals.console.events",
        "The cluster's events and audit trail.",
    ),
    (
        "globals.console.prometheus",
        "Where chart ranges older than the built-in history come from. Absent, the console uses its built-in history only, without a warning.",
    ),
    (
        "globals.console.prometheus.basic",
        "Basic authentication to Prometheus.",
    ),
    ("globals.console.prometheus.tls", "TLS to Prometheus."),
    (
        "globals.console.attention",
        "When the Overview lists something as needing attention. Each pipeline's lag target is its own `lag_target`.",
    ),
    (
        "globals.sink.delta",
        "What the Delta sinks of every pipeline on a node share.",
    ),
    (
        "pipelines.*",
        "One pipeline: a source database, its tables, and the sink they replicate to. The map's key is the pipeline's name.",
    ),
    (
        "pipelines.*.source",
        "The source database and the connection to it.",
    ),
    (
        "pipelines.*.source.timeouts",
        "The source connection's timeouts.",
    ),
    (
        "pipelines.*.source.postgres",
        "PostgreSQL logical replication (`type: postgres`).",
    ),
    (
        "pipelines.*.source.mysql",
        "The MySQL or MariaDB binlog stream (`type: mysql`).",
    ),
    (
        "pipelines.*.source.kafka",
        "Change topics (`type: kafka`): Debezium's, or another pipeline's Kafka sink's, each topic a table, read with `isolation.level=read_committed` from offsets the pipeline's own state keeps.",
    ),
    (
        "pipelines.*.source.kafka.sasl",
        "SASL authentication, for `security_protocol` `sasl_plaintext` or `sasl_ssl`.",
    ),
    (
        "pipelines.*.source.kafka.tls",
        "TLS material (PEM), for `security_protocol` `ssl` or `sasl_ssl`.",
    ),
    (
        "pipelines.*.source.kafka.schema_registry",
        "The schema registry the messages' schemas are read from, for `encoding: avro` or `protobuf`.",
    ),
    (
        "pipelines.*.source.kafka.schema_registry.tls",
        "TLS material (PEM) for an `https://` registry.",
    ),
    (
        "pipelines.*.tables",
        "Which tables replicate, and per-table settings. Per-table keys name the table exactly: `schema.table` on PostgreSQL, the bare name on MySQL.",
    ),
    (
        "pipelines.*.tables.snapshots",
        "Copying a table's existing rows before its changes stream.",
    ),
    (
        "pipelines.*.tables.partitioning.*[]",
        "A table's partition fields, a list of `{ column, transform }`.",
    ),
    (
        "pipelines.*.sink",
        "The table format and where the tables are written.",
    ),
    (
        "pipelines.*.sink.flush",
        "When buffered changes are committed: the first trigger met fires.",
    ),
    ("pipelines.*.sink.metrics", "The pipeline's metrics."),
    (
        "pipelines.*.sink.delta",
        "Delta Lake tables (`type: delta`).",
    ),
    (
        "pipelines.*.sink.delta.catalog",
        "Catalog registration of the Delta tables.",
    ),
    (
        "pipelines.*.sink.object_store",
        "Change files in the bucket (`type: object_store`): every change appended, under `<prefix>/<schema>/<table>/dt=<day>/`.",
    ),
    (
        "pipelines.*.sink.kafka",
        "Kafka topics (`type: kafka`): every change as a Debezium message in `<prefix>.<schema>.<table>`, each table's append one Kafka transaction. Consumers read with `isolation.level=read_committed`; the pipeline's state needs `state.bucket`.",
    ),
    (
        "pipelines.*.sink.kafka.sasl",
        "SASL authentication, for `security_protocol` `sasl_plaintext` or `sasl_ssl`.",
    ),
    (
        "pipelines.*.sink.kafka.tls",
        "TLS material (PEM), for `security_protocol` `ssl` or `sasl_ssl`.",
    ),
    (
        "pipelines.*.sink.kafka.schema_registry",
        "The schema registry, for `encoding: avro` or `protobuf`.",
    ),
    (
        "pipelines.*.sink.kafka.schema_registry.tls",
        "TLS material (PEM) for an `https://` registry.",
    ),
    (
        "pipelines.*.state",
        "Where the pipeline keeps its state, when not beside its tables.",
    ),
    (
        "pipelines.*.schema_evolution",
        "Applying the source's schema changes.",
    ),
];

/// The Iceberg sink's blocks: accepted in the file, refused at start in v1 (it ships in v2), so
/// they are listed together at the end.
const ICEBERG: &str = "pipelines.*.sink.iceberg";

/// The block a key sits in: its path less its last segment, where a map's `*` stays with its
/// name (`snapshots.overrides.*` is the `overrides` key of `snapshots`).
fn block_of(path: &str) -> &str {
    let named = path.strip_suffix(".*").unwrap_or(path);
    named.rsplit_once('.').map_or("", |(block, _)| block)
}

/// How a path reads on the page: `<name>` for a key the operator names.
fn shown(path: &str) -> String {
    path.replace("pipelines.*", "pipelines.<name>")
        .replace(".*[]", ".<table>[]")
        .replace(".*", ".<key>")
}

fn noun(expects: &str) -> String {
    if let Some(values) = expects.strip_prefix("one of: ") {
        return values
            .split(", ")
            .map(|v| format!("`{v}`"))
            .collect::<Vec<_>>()
            .join(" | ");
    }
    match expects {
        "text" => "string".into(),
        "a non-negative integer" => "integer".into(),
        "a finite number" => "number".into(),
        "a boolean" => "boolean".into(),
        "a duration" => "duration".into(),
        "a byte size" => "byte size".into(),
        "a host:port" => "host:port".into(),
        "an IP address" => "IP address".into(),
        "a log filter" => "log filter".into(),
        "a logical type" => "logical type".into(),
        "off, auto or a number of MERGEs" => "`off` | `auto` | integer".into(),
        other => other.into(),
    }
}

fn type_of(key: &Key) -> String {
    let t = noun(key.expects);
    match key.shape {
        KeyShape::Scalar => t,
        KeyShape::Nullable => format!("{t} or `null`"),
        KeyShape::List => format!("list of {t}"),
        KeyShape::NullableList => format!("list of {t}, or `null`"),
        KeyShape::Map => format!("map of {t}"),
        KeyShape::MapOfLists => format!("map of lists of {t}"),
    }
}

fn default_of(d: DocDefault) -> String {
    match d {
        DocDefault::None => "—".into(),
        DocDefault::Value("") => "`\"\"`".into(),
        DocDefault::Value(v) => format!("`{v}`"),
        DocDefault::Note(n) => cell(n),
    }
}

fn reload(m: Mutability) -> &'static str {
    match m {
        Mutability::R => "applied",
        Mutability::PrIfTableSetChanges => "pipeline restart, if the table set changes",
        Mutability::Pr => "pipeline restart",
        Mutability::Proc => "process restart",
    }
}

fn rule_link(id: &str) -> String {
    format!(
        "[{id}]({BASE}/reference/validation-rules/#{})",
        id.to_lowercase()
    )
}

pub(crate) fn page() -> String {
    let docs: BTreeMap<&str, _> = FIELD_DOCS.iter().map(|d| (d.path, d)).collect();
    let mut rules: BTreeMap<RuleTarget, Vec<&str>> = BTreeMap::new();
    for (id, target) in targets() {
        rules.entry(target).or_default().push(id);
    }

    // The keys in the model's order, grouped by the block that holds them (a block where its
    // first key is); the Iceberg blocks go last, as one.
    let mut blocks: Vec<(&str, Vec<Key>)> = Vec::new();
    let mut iceberg = Vec::new();
    for key in config_keys() {
        if key.path.starts_with(ICEBERG) {
            iceberg.push(key);
            continue;
        }
        let block = BLOCKS
            .iter()
            .map(|(b, _)| *b)
            .find(|b| block_of(&key.path) == *b)
            .unwrap_or_else(|| panic!("{}: no block in BLOCKS holds it", key.path));
        match blocks.iter_mut().find(|(b, _)| *b == block) {
            Some((_, keys)) => keys.push(key),
            None => blocks.push((block, vec![key])),
        }
    }
    blocks.push((ICEBERG, iceberg));

    let mut out = header(
        "Configuration reference",
        "Every key of the config file: its type, default, reload behaviour, rules and meaning.",
        1,
        "the config model (`data_avalanche_config::config_keys` and `FIELD_DOCS`)",
    );
    let _ = write!(
        out,
        "Each key's **On reload** column says what a changed value does through \
         `POST /v1/config/reload`: *applied* in place, a *pipeline restart* (that pipeline starts \
         again from its last checkpoint), or a *process restart* (the reload is refused, naming \
         the key). \
         **Rules** link to the [validation rules]({BASE}/reference/validation-rules/) that check \
         the key. `<name>` is a pipeline's name, `<key>` a key the operator chooses. The \
         [configuration guide]({BASE}/configuration/overview/) explains the file's structure, \
         `${{VAR}}` substitution and how `defaults` merge.\n\n\
         A **Default** of `required` means the key must be given; `required in the block` \
         only when its section's block is given (`required in catalog.glue`: when that \
         sub-block is). `required with …` names the case: a key of the same section as the \
         **Key** column spells it, any other by its path without `globals.` or \
         `pipelines.<name>.`.\n\n",
    );
    for (block, keys) in &blocks {
        let title = match *block {
            "" => "Top level".to_string(),
            ICEBERG => format!("`{}` (v2)", shown(block)),
            b => format!("`{}`", shown(b)),
        };
        let _ = writeln!(out, "## {title}\n");
        let about = if *block == ICEBERG {
            "The Iceberg sink is designed but ships in v2: a pipeline with `sink.type: iceberg` \
             validates, and is refused at start while the other pipelines run."
        } else {
            BLOCKS
                .iter()
                .find(|(b, _)| b == block)
                .map_or("", |(_, a)| a)
        };
        let _ = writeln!(out, "{about}\n");
        if let Some(ids) = rules.get(&RuleTarget::Block(block.to_string())) {
            let links: Vec<String> = ids.iter().map(|id| rule_link(id)).collect();
            let _ = writeln!(out, "Rules for the whole block: {}.\n", links.join(", "));
        }
        out.push_str(
            "| Key | Type | Default | On reload | Rules | Description |\n|---|---|---|---|---|---|\n",
        );
        for key in keys {
            let doc = docs[key.path.as_str()];
            let name = match key.path.strip_prefix(&format!("{block}.")) {
                Some(name) => shown(name),
                None => shown(&key.path),
            };
            let mut ids: Vec<&str> = Vec::new();
            if key.rule.starts_with("V-") {
                ids.push(key.rule);
            }
            for id in rules
                .get(&RuleTarget::Key(key.path.clone()))
                .into_iter()
                .flatten()
            {
                if !ids.contains(id) {
                    ids.push(id);
                }
            }
            let links: Vec<String> = ids.iter().map(|id| rule_link(id)).collect();
            let _ = writeln!(
                out,
                "| `{}` | {} | {} | {} | {} | {} |",
                name,
                cell(&type_of(key)),
                default_of(doc.default),
                key_mutability(&key.path).map_or("", reload),
                links.join(" "),
                cell(doc.doc),
            );
        }
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use data_avalanche_config::RULES;

    use super::*;

    /// The words a rule's check uses when it may make a key required. Every rule whose text has
    /// one is in [`REQUIRES`] or [`REQUIRES_NO_KEY`], so a new rule can't slip past unread.
    const REQUIRING_WORDS: &[&str] = &[
        "present",
        "require",
        "resolvable",
        "need",
        "at least one",
        "together",
        "must be set",
        "must be given",
        "mandatory",
    ];

    /// Each rule that makes keys required, in some case, and those keys: each one's Default
    /// starts `required` and names the case.
    const REQUIRES: &[(&str, &[&str])] = &[
        ("V-006", &["globals.state.bucket"]),
        ("V-007", &["pipelines.*.tables.include"]),
        ("V-008", &["pipelines.*.source.host"]),
        ("V-009", &["pipelines.*.source.db"]),
        (
            "V-010",
            &[
                "pipelines.*.source.user",
                "pipelines.*.source.password",
                "pipelines.*.source.credentials_file",
            ],
        ),
        (
            "V-011",
            &[
                "pipelines.*.source.postgres.publication",
                "pipelines.*.source.postgres.slot",
            ],
        ),
        ("V-012", &["pipelines.*.sink.bucket"]),
        ("V-014", &["config_version"]),
        (
            "V-040",
            &[
                "pipelines.*.sink.iceberg.catalog.hive.user",
                "pipelines.*.sink.iceberg.catalog.hive.password",
                "pipelines.*.sink.iceberg.catalog.hive.credentials_file",
            ],
        ),
        (
            "V-041",
            &[
                "pipelines.*.sink.iceberg.catalog.hive.kerberos.principal",
                "pipelines.*.sink.iceberg.catalog.hive.kerberos.keytab",
            ],
        ),
        (
            "V-044",
            &[
                "pipelines.*.sink.iceberg.catalog.rest.token",
                "pipelines.*.sink.iceberg.catalog.rest.token_file",
            ],
        ),
        (
            "V-045",
            &[
                "pipelines.*.sink.iceberg.catalog.rest.oauth2.token_url",
                "pipelines.*.sink.iceberg.catalog.rest.oauth2.client_id",
                "pipelines.*.sink.iceberg.catalog.rest.oauth2.client_secret",
                "pipelines.*.sink.iceberg.catalog.rest.oauth2.credentials_file",
            ],
        ),
        (
            "V-046",
            &[
                "pipelines.*.sink.iceberg.catalog.rest.sigv4.region",
                "pipelines.*.sink.iceberg.catalog.rest.sigv4.service",
            ],
        ),
        (
            "V-049",
            &[
                "globals.api.user",
                "globals.api.password",
                "globals.api.credentials_file",
            ],
        ),
        (
            "V-050",
            &["globals.api.jwt.issuer", "globals.api.jwt.jwks_url"],
        ),
        (
            "V-051",
            &[
                "globals.api.oauth2.issuer",
                "globals.api.oauth2.jwks_url",
                "globals.api.oauth2.discovery_url",
            ],
        ),
        ("V-053", &["globals.api.tls.cert", "globals.api.tls.key"]),
        // Its text gives the id's form only; the check refuses a pipeline without one
        // (`rules/identity.rs`, "pipeline id is required").
        ("V-055", &["pipelines.*.id"]),
        ("V-091", &["pipelines.*.sink.type"]),
        ("V-096", &["globals.cluster.discovery_dns_name"]),
        (
            "V-107",
            &[
                "pipelines.*.tables.partitioning.*[].n",
                "pipelines.*.tables.partitioning.*[].width",
            ],
        ),
        ("V-133", &["globals.api.oauth2.client_id"]),
        ("V-135", &["globals.console.session_key"]),
        (
            "V-136",
            &["globals.console.public_url", "globals.api.oauth2.client_id"],
        ),
        (
            "V-137",
            &[
                "globals.console.prometheus.url",
                "globals.console.prometheus.basic.user",
                "globals.console.prometheus.basic.password",
            ],
        ),
        (
            "V-144",
            &[
                "pipelines.*.sink.kafka.brokers",
                "pipelines.*.source.kafka.brokers",
            ],
        ),
        ("V-145", &["pipelines.*.state.bucket"]),
        (
            "V-149",
            &[
                "pipelines.*.sink.kafka.sasl.user",
                "pipelines.*.sink.kafka.sasl.password",
                "pipelines.*.sink.kafka.sasl.credentials_file",
                "pipelines.*.sink.kafka.tls.cert",
                "pipelines.*.sink.kafka.tls.key",
                "pipelines.*.source.kafka.sasl.user",
                "pipelines.*.source.kafka.sasl.password",
                "pipelines.*.source.kafka.sasl.credentials_file",
                "pipelines.*.source.kafka.tls.cert",
                "pipelines.*.source.kafka.tls.key",
            ],
        ),
        (
            "V-156",
            &[
                "pipelines.*.sink.kafka.schema_registry.url",
                "pipelines.*.source.kafka.schema_registry.url",
            ],
        ),
        (
            "V-157",
            &[
                "pipelines.*.sink.kafka.schema_registry.url",
                "pipelines.*.sink.kafka.schema_registry.user",
                "pipelines.*.sink.kafka.schema_registry.password",
                "pipelines.*.sink.kafka.schema_registry.tls.cert",
                "pipelines.*.sink.kafka.schema_registry.tls.key",
                "pipelines.*.source.kafka.schema_registry.url",
                "pipelines.*.source.kafka.schema_registry.user",
                "pipelines.*.source.kafka.schema_registry.password",
                "pipelines.*.source.kafka.schema_registry.tls.cert",
                "pipelines.*.source.kafka.schema_registry.tls.key",
            ],
        ),
        ("V-165", &["pipelines.*.source.kafka.prefix"]),
    ];

    /// Rules whose text has a word of [`REQUIRING_WORDS`] but require no key, and why.
    const REQUIRES_NO_KEY: &[(&str, &str)] = &[
        (
            "V-001",
            "a block: the source's engine block (its keys: V-011, V-144)",
        ),
        ("V-002", "a block: one catalog sub-block"),
        ("V-003", "a block, matching source.type"),
        ("V-004", "the top-level pipelines map"),
        ("V-005", "the top-level globals block"),
        ("V-013", "a block: the Iceberg catalog"),
        ("V-020", "`require` is an ssl_mode value"),
        ("V-028", "a value of globals.cloud"),
        ("V-029", "a value of globals.cloud"),
        (
            "V-036",
            "a warning on the flush triggers, which have defaults",
        ),
        ("V-047", "a value of globals.cloud"),
        ("V-059", "a name that needs quoting warns"),
        ("V-067", "the fields a credentials file holds"),
        ("V-084", "a block: the sink's block of sink.type"),
        ("V-102", "`require_existing` is a slot_management value"),
        ("V-103", "a value of auto_cleanup"),
        ("V-150", "names librdkafka's request.required.acks"),
    ];

    /// Keys the config requires without a V-rule: `required_fields` in `rules/structure.rs`
    /// reports them missing as a parse error.
    const PARSE_REQUIRED: &[&str] = &[
        "pipelines.*.tables.partitioning.*[].column",
        "pipelines.*.tables.partitioning.*[].transform",
        "pipelines.*.sink.iceberg.catalog.glue.name",
        "pipelines.*.sink.iceberg.catalog.hive.url",
        "pipelines.*.sink.iceberg.catalog.rest.url",
    ];

    fn requiring(text: &str) -> bool {
        let text = text.to_lowercase();
        REQUIRING_WORDS.iter().any(|w| text.contains(w))
    }

    /// Every rule that may require a key is read: listed with its keys, or with why it requires
    /// none. A new rule worded so fails here until it is placed.
    #[test]
    fn every_requiring_rule_is_placed() {
        let with_keys: BTreeSet<&str> = REQUIRES.iter().map(|(id, _)| *id).collect();
        let without: BTreeSet<&str> = REQUIRES_NO_KEY.iter().map(|(id, _)| *id).collect();
        assert!(
            with_keys.is_disjoint(&without),
            "{:?}",
            with_keys.intersection(&without)
        );
        for rule in RULES.iter().filter(|r| requiring(r.text)) {
            assert!(
                with_keys.contains(rule.id) || without.contains(rule.id),
                "{}: {:?} may require a key: list it in REQUIRES or REQUIRES_NO_KEY",
                rule.id,
                rule.text
            );
        }
        for id in with_keys.iter().chain(&without) {
            assert!(RULES.iter().any(|r| r.id == *id), "{id}: no such rule");
        }
        for id in &without {
            let rule = RULES.iter().find(|r| r.id == *id).unwrap();
            assert!(
                requiring(rule.text),
                "{id}: no requiring word, drop it from REQUIRES_NO_KEY"
            );
        }
    }

    /// A key a rule requires says so in its Default (`required`, with its case): `—` would read
    /// as "no default", not "you must give it". And a Default says `required` only for such a key.
    #[test]
    fn required_keys_say_so() {
        let docs: BTreeMap<&str, _> = FIELD_DOCS.iter().map(|d| (d.path, d)).collect();
        let required: BTreeSet<&str> = REQUIRES
            .iter()
            .flat_map(|(_, keys)| keys.iter().copied())
            .chain(PARSE_REQUIRED.iter().copied())
            .collect();
        for path in &required {
            let doc = docs
                .get(path)
                .unwrap_or_else(|| panic!("{path}: no such key"));
            let default = default_of(doc.default);
            assert!(
                default.starts_with("required"),
                "{path}: its Default is {default:?}, not `required …`"
            );
        }
        for d in FIELD_DOCS {
            if default_of(d.default).starts_with("required") {
                assert!(
                    required.contains(d.path),
                    "{}: says required, but no rule requires it",
                    d.path
                );
            }
        }
        // A rule worded as a requirement of the key it names lists that key.
        for (id, target) in targets() {
            let RuleTarget::Key(path) = target else {
                continue;
            };
            let rule = RULES.iter().find(|r| r.id == id).unwrap();
            let names_a_requirement = ["Present", "Required", "Resolvable", "At least one"]
                .iter()
                .any(|w| rule.text.starts_with(w));
            if names_a_requirement {
                assert!(
                    required.contains(path.as_str()),
                    "{id} requires {path}: list it in REQUIRES"
                );
            }
        }
        // V-156 names the registry's block; its `url` is what must be given.
        for side in ["sink", "source"] {
            let url = format!("pipelines.*.{side}.kafka.schema_registry.url");
            assert_eq!(
                default_of(docs[url.as_str()].default),
                format!("required with {side}.kafka.encoding avro or protobuf"),
                "{url}"
            );
        }
    }

    /// A Default's case names the key it depends on as the page shows it: a key of the row's own
    /// section as its Key column does, any other by its path without `globals.` or
    /// `pipelines.<name>.` (`required with {prefix} in topic` names `topic`).
    #[test]
    fn required_cases_name_their_keys_one_way() {
        let keys: BTreeSet<String> = config_keys().into_iter().map(|k| k.path).collect();
        for d in FIELD_DOCS {
            let default = default_of(d.default);
            let Some(case) = default.strip_prefix("required with ") else {
                continue;
            };
            let case = case.split_once(" in ").map_or(case, |(placeholder, key)| {
                if placeholder.starts_with('{') {
                    key
                } else {
                    case
                }
            });
            let word = case.split([' ', ',', ';']).next().unwrap_or_default();
            let section = if d.path.starts_with(ICEBERG) {
                ICEBERG
            } else {
                block_of(d.path)
            };
            let sibling = keys.contains(&format!("{section}.{word}"));
            let path = word.contains('.')
                && ["globals", "pipelines.*"]
                    .iter()
                    .any(|root| keys.contains(&format!("{root}.{word}")));
            assert!(
                sibling || path,
                "{}: `{default}` names `{word}`, neither a key of its section nor a path",
                d.path
            );
        }
    }
}
