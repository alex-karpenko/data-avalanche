//! `reference/limits.md`: the fixed bounds a user can meet, each with what it bounds and what
//! happens past it. Every number is formatted from the constant the code enforces (or, for a
//! configurable default, from the configuration reference's row, which a config test ties to the
//! resolved default), so the page can't state a bound the code no longer holds (D-M21f.1).

use std::fmt::Write;
use std::time::Duration;

use data_avalanche_api::{MAX_BODY, MAX_CONNECTIONS, MAX_NOTE, MAX_POINTS};
use data_avalanche_cluster::{FEED_CAPACITY, MAX_STREAMS};
use data_avalanche_codec::{MAX_FILE_NODES, MAX_SCHEMA_DEPTH, MAX_SCHEMA_NODES};
use data_avalanche_config::{ByteSize, DocDefault, FIELD_DOCS};
use data_avalanche_core::MAX_LIST_DEPTH;
use data_avalanche_kafka::{MAX_REFERENCES, REGISTRY_TIMEOUT};
use data_avalanche_sink_delta::MAX_WALK_BACK;
use data_avalanche_state::{KEPT_ENDED_JOBS, MAX_EVENTS};

use crate::{BASE, cell, header};

/// One bound: what it bounds, the bound, and where a user meets it.
struct Limit {
    what: &'static str,
    limit: String,
    bites: String,
}

fn limit(what: &'static str, limit: String, bites: impl Into<String>) -> Limit {
    Limit {
        what,
        limit,
        bites: bites.into(),
    }
}

/// A count as the docs write it: `1024` plain, `100,000` grouped from five digits on.
fn count(n: u64) -> String {
    let digits = n.to_string();
    if digits.len() < 5 {
        return digits;
    }
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

fn usize_count(n: usize) -> String {
    count(u64::try_from(n).expect("a bound fits u64"))
}

/// A byte size in the largest binary unit that divides it.
fn bytes(n: u64) -> String {
    for (unit, size) in [
        ("GiB", ByteSize::GIB),
        ("MiB", ByteSize::MIB),
        ("KiB", ByteSize::KIB),
    ] {
        if n >= size && n.is_multiple_of(size) {
            return format!("{} {unit}", count(n / size));
        }
    }
    format!("{} bytes", count(n))
}

fn seconds(d: Duration) -> String {
    format!("{} s", d.as_secs())
}

/// A key's default as the configuration reference states it (a `Value`).
fn stated_default(path: &str) -> &'static str {
    match FIELD_DOCS
        .iter()
        .find(|d| d.path == path)
        .map(|d| d.default)
    {
        Some(DocDefault::Value(v)) => v,
        other => panic!("{path}: no stated default ({other:?})"),
    }
}

/// The page's sections, each a title, a sentence above its table, and its bounds.
fn sections() -> Vec<(&'static str, &'static str, Vec<Limit>)> {
    let body = u64::try_from(MAX_BODY).expect("fits");
    let buffer: ByteSize = stated_default("pipelines.*.sink.max_transaction_buffer_bytes")
        .parse()
        .expect("the default parses as a byte size");
    vec![
        (
            "The management API",
            "Each node's API listener, the console's included.",
            vec![
                limit(
                    "Connections open at once on a node, TLS handshakes included",
                    usize_count(MAX_CONNECTIONS),
                    "A new connection waits in the listener's backlog until one closes.",
                ),
                limit(
                    "The body of a request that changes something (pause, reload, a snapshot job…)",
                    bytes(body),
                    format!(
                        "Refused with `413`: nothing changes and nothing is recorded \
                         ([who did it]({BASE}/deployment/events/#who-did-it))."
                    ),
                ),
                limit(
                    "An action's `note`",
                    format!("{} characters", usize_count(MAX_NOTE)),
                    "A longer one is refused with `422`, and the action isn't run.",
                ),
                limit(
                    "Events in one page of `GET /v1/events`",
                    usize_count(MAX_EVENTS),
                    format!(
                        "A `limit` above it is refused with `400`; read the next page with \
                         `after` ([reading it]({BASE}/deployment/events/#reading-it))."
                    ),
                ),
            ],
        ),
        (
            "The live stream",
            "`GET /v1/stream`, which the console follows.",
            vec![
                limit(
                    "Messages a stream may fall behind by",
                    usize_count(FEED_CAPACITY),
                    format!(
                        "Past it the stream misses messages and is sent `reset` with \
                         `lagged`: read the current state again \
                         ([the live stream]({BASE}/deployment/observability/#the-live-stream))."
                    ),
                ),
                limit(
                    "Streams open on a node at once, the other nodes' that follow it included",
                    usize_count(MAX_STREAMS),
                    "Another is refused with `503` and a `Retry-After`.",
                ),
            ],
        ),
        (
            "History and jobs",
            "What the cluster keeps for the console and the API.",
            vec![
                limit(
                    "Points in one series of `GET /v1/history`",
                    count(u64::try_from(MAX_POINTS).expect("positive")),
                    format!(
                        "The step is coarsened to keep the range within it; a finer `step` \
                         asked is coarsened too \
                         ([chart history]({BASE}/deployment/observability/#chart-history))."
                    ),
                ),
                limit(
                    "Ended snapshot jobs a pipeline keeps",
                    usize_count(KEPT_ENDED_JOBS),
                    format!(
                        "When a job ends, the older ended jobs past it are deleted \
                         ([snapshot jobs]({BASE}/runbooks/snapshot-jobs/))."
                    ),
                ),
            ],
        ),
        (
            "Delta tables and transactions",
            "The Delta sink's own reads, and the buffer of one source transaction.",
            vec![
                limit(
                    "Commits a Delta table's log is read back through for the pipeline's own last commit",
                    count(MAX_WALK_BACK),
                    format!(
                        "Past it the position is unknown. A mirror table takes the replay again \
                         (an idempotent re-write); a changelog table halts `SINK_REJECTED` \
                         rather than repeat events \
                         ([halt codes]({BASE}/reference/halt-codes/#sink_rejected))."
                    ),
                ),
                limit(
                    "One source transaction's buffer (`sink.max_transaction_buffer_bytes`, its default)",
                    bytes(buffer.bytes()),
                    format!(
                        "A transaction that reaches it halts the pipeline, unless \
                         `max_transaction_batch_rows` slices it \
                         ([flushing]({BASE}/configuration/sink/#flushing))."
                    ),
                ),
            ],
        ),
        (
            "The Kafka source and sink",
            "The schema registry, and the writers' schemas the Kafka source reads.",
            vec![
                limit(
                    "One schema registry request",
                    seconds(REGISTRY_TIMEOUT),
                    "A slower answer counts as none, and is retried: the source reopens its \
                     stream from its last position, the sink tries again.",
                ),
                limit(
                    "Kafka Connect types one writer's schema expands to (a named type counts at each use)",
                    usize_count(MAX_SCHEMA_NODES),
                    format!(
                        "The table halts `TABLE_NOT_REPLICABLE` \
                         ([halt codes]({BASE}/reference/halt-codes/#table_not_replicable))."
                    ),
                ),
                limit(
                    "How deep a writer's schema's types nest (a struct, a list or a map in another)",
                    usize_count(MAX_SCHEMA_DEPTH),
                    "The table halts `TABLE_NOT_REPLICABLE`.",
                ),
                limit(
                    "Kafka Connect types all the messages of one Protobuf schema expand to, together",
                    usize_count(MAX_FILE_NODES),
                    "The table halts `TABLE_NOT_REPLICABLE`.",
                ),
                limit(
                    "Schemas one writer's schema references, theirs included",
                    usize_count(MAX_REFERENCES),
                    "The table halts `TABLE_NOT_REPLICABLE`.",
                ),
            ],
        ),
        (
            "The type grammar",
            "The logical types of `tables.column_type_overrides`.",
            vec![limit(
                "`list<…>` nesting",
                usize_count(MAX_LIST_DEPTH),
                format!(
                    "A deeper type is refused when the config is validated \
                     ([V-078]({BASE}/reference/validation-rules/#v-078))."
                ),
            )],
        ),
    ]
}

pub(crate) fn page() -> String {
    let mut out = header(
        "Limits",
        "The fixed bounds of the API, the live stream, the history, the Delta sink, the Kafka source and the type grammar, and what happens past each.",
        8,
        "the constants the code enforces",
    );
    let _ = writeln!(
        out,
        "These bounds are fixed in the code: no config key changes them, except the transaction \
         buffer, whose default is listed. The [configuration reference]({BASE}/reference/configuration/) \
         lists the bounds you set.\n"
    );
    for (title, about, limits) in sections() {
        let _ = writeln!(
            out,
            "## {title}\n\n{about}\n\n| What | Limit | Where it bites |\n|---|---|---|"
        );
        for l in limits {
            let _ = writeln!(
                out,
                "| {} | {} | {} |",
                cell(l.what),
                cell(&l.limit),
                cell(&l.bites)
            );
        }
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The bound a row states, by the start of its `what`.
    fn bound(what: &str) -> String {
        sections()
            .into_iter()
            .flat_map(|(_, _, limits)| limits)
            .find(|l| l.what.starts_with(what))
            .unwrap_or_else(|| panic!("no row {what:?}"))
            .limit
    }

    #[test]
    fn limits_read_their_constants() {
        // Each is the constant formatted, and reads as the page says.
        let rows = [
            ("Connections", usize_count(MAX_CONNECTIONS), "1024"),
            (
                "One schema registry request",
                seconds(REGISTRY_TIMEOUT),
                "30 s",
            ),
            (
                "Kafka Connect types one",
                usize_count(MAX_SCHEMA_NODES),
                "100,000",
            ),
            ("How deep", usize_count(MAX_SCHEMA_DEPTH), "64"),
            (
                "Kafka Connect types all",
                usize_count(MAX_FILE_NODES),
                "1,000,000",
            ),
            ("Schemas one", usize_count(MAX_REFERENCES), "256"),
            ("`list<…>`", usize_count(MAX_LIST_DEPTH), "8"),
            ("The body", bytes(u64::try_from(MAX_BODY).unwrap()), "1 MiB"),
            ("One source transaction", bytes(ByteSize::GIB), "1 GiB"),
            (
                "An action's",
                format!("{} characters", usize_count(MAX_NOTE)),
                "500 characters",
            ),
            ("Events in one page", usize_count(MAX_EVENTS), "1000"),
            ("Messages a stream", usize_count(FEED_CAPACITY), "1024"),
            ("Streams open", usize_count(MAX_STREAMS), "64"),
            (
                "Points in one series",
                count(u64::try_from(MAX_POINTS).unwrap()),
                "1440",
            ),
            ("Ended snapshot jobs", usize_count(KEPT_ENDED_JOBS), "100"),
            ("Commits a Delta", count(MAX_WALK_BACK), "1000"),
        ];
        for (what, formatted, text) in rows {
            assert_eq!(bound(what), formatted, "{what}");
            assert_eq!(formatted, text, "{what}");
        }
        let page = page();
        assert!(
            page.contains("| 1024 |") && page.contains("| 100,000 |"),
            "{page}"
        );
    }

    #[test]
    fn counts_and_sizes_read_as_the_docs_write_them() {
        assert_eq!(count(1440), "1440");
        assert_eq!(count(100_000), "100,000");
        assert_eq!(count(1_000_000), "1,000,000");
        assert_eq!(bytes(1 << 20), "1 MiB");
        assert_eq!(bytes(3 << 30), "3 GiB");
        assert_eq!(bytes(1000), "1000 bytes");
    }
}
