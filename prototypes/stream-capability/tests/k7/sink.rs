//! K7, the consumers: Debezium's JDBC sink rebuilds each server's `types` table from our topic
//! (`k7_jdbc_sink_rebuilds_from_our_topic` in `probe_k7.rs`). A module of that test file; it uses
//! the capture's fixtures, workloads, source driving and cleanup.

use super::*;

use data_avalanche_codec::{
    Connector, DebeziumAvro, DebeziumJson, DebeziumSource, KafkaMessage, debezium_avro,
    debezium_avro_schemas, debezium_json,
};
use rdkafka::producer::{FutureRecord, Producer};
use stream_capability::k7::{BROKER, delete_groups, group_at_end, register_schema};
use stream_capability::kafka::{Topics, producer, uuid_like};

/// The JDBC sink's target schema, on test-infra's PostgreSQL.
const TARGET_SCHEMA: &str = "k7_target";
/// How long a sink run may take to rebuild its table and commit its topic's end: Connect
/// commits a sink's offsets, and the JDBC sink flushes, every 60 s (`offset.flush.interval.ms`).
const SINK_DEADLINE: Duration = Duration::from_secs(200);
/// How long a run is watched after it has rebuilt its table and committed its topic's end: one
/// more commit interval, and a little, for a failure at the next flush to show.
const WATCH: Duration = Duration::from_secs(70);

/// One sink run: a server's `types` log in one encoding, with or without tombstones, on its own
/// topic into its own target table.
#[derive(Debug, Clone, Copy)]
pub(super) struct SinkRun {
    /// `pg` or `my`.
    srv: &'static str,
    /// `json` or `avro`.
    encoding: &'static str,
    tombstones: bool,
}

impl SinkRun {
    fn all(srv: &'static str) -> Vec<Self> {
        let mut runs = Vec::new();
        for tombstones in [false, true] {
            for encoding in ["json", "avro"] {
                runs.push(Self {
                    srv,
                    encoding,
                    tombstones,
                });
            }
        }
        runs
    }

    fn suffix(&self) -> &'static str {
        if self.tombstones { "-t" } else { "" }
    }

    /// `k7-pg-sink-json`, `k7-pg-sink-json-t`, …
    fn connector(&self) -> String {
        format!("k7-{}-sink-{}{}", self.srv, self.encoding, self.suffix())
    }

    /// Our envelope's `source.name`, the topic prefix: `k7oursj`, `k7oursjt`, `k7oursa`, …
    fn source_name(&self) -> String {
        let t = if self.tombstones { "t" } else { "" };
        format!("k7ours{}{t}", &self.encoding[..1])
    }

    /// The target table: `k7_pg_json`, `k7_pg_json_t`, …
    fn table(&self) -> String {
        let t = if self.tombstones { "_t" } else { "" };
        format!("k7_{}_{}{t}", self.srv, self.encoding)
    }
}

impl std::fmt::Display for SinkRun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let t = if self.tombstones { "on" } else { "off" };
        write!(f, "{} {} tombstones {t}", self.srv, self.encoding)
    }
}

/// What a sink run did; each time from the run's own connector start.
#[derive(Debug)]
pub(super) enum Outcome {
    /// The target's rows equal the source table's (with the measured differences), and the
    /// sink's consumer group committed the topic's end with its task running; then the task ran
    /// on to `watched`, a commit interval later. The columns the sink created, with their types.
    Rebuilt {
        landed: Duration,
        at_end: Duration,
        watched: Duration,
        columns: Vec<(String, String)>,
    },
    /// The sink's task failed: its trace's first line and last cause, and what the target held
    /// then.
    Failed {
        elapsed: Duration,
        error: String,
        rows: String,
    },
    /// After the run met its end (at `at_end`), its task left `RUNNING` without failing (its
    /// `state`), or the target stopped matching: the state and what the target held then.
    Lost {
        at_end: Duration,
        elapsed: Duration,
        state: String,
        rows: String,
    },
    /// Neither by its deadline: the columns created (if any), the last comparison's
    /// differences and the consumer group's offsets.
    TimedOut {
        landed: Option<Duration>,
        columns: Vec<(String, String)>,
        last: String,
    },
}

/// A table's rows, each column's value as text, ordered by `id`; and the column names.
struct Rows {
    columns: Vec<String>,
    rows: Vec<Vec<Option<String>>>,
}

/// A column of a table and its type, as `information_schema` gives them (an array's element
/// type as `udt_name`, `_int4`).
async fn pg_columns(c: &Client, schema: &str, table: &str) -> Result<Vec<(String, String)>> {
    Ok(c.query(
        "SELECT column_name::text, CASE WHEN data_type = 'ARRAY' THEN udt_name::text \
         ELSE data_type::text END FROM information_schema.columns \
         WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position",
        &[&schema, &table],
    )
    .await?
    .iter()
    .map(|r| (r.get(0), r.get(1)))
    .collect())
}

/// A PostgreSQL table's rows as text: `bytea` as upper-case hex, every other type as its text.
async fn pg_rows(c: &Client, schema: &str, table: &str, columns: &[String]) -> Result<Rows> {
    let types: BTreeMap<String, String> = pg_columns(c, schema, table).await?.into_iter().collect();
    let exprs: Vec<String> = columns
        .iter()
        .map(|col| match types.get(col).map(String::as_str) {
            Some("bytea") => format!("upper(encode(\"{col}\", 'hex'))"),
            Some(_) => format!("\"{col}\"::text"),
            None => "NULL::text".to_string(),
        })
        .collect();
    let missing: Vec<&String> = columns.iter().filter(|c| !types.contains_key(*c)).collect();
    if !missing.is_empty() {
        bail!("{schema}.{table} has no column {missing:?}");
    }
    let rows = c
        .query(
            &format!(
                "SELECT {} FROM \"{schema}\".\"{table}\" ORDER BY id",
                exprs.join(", ")
            ),
            &[],
        )
        .await?
        .iter()
        .map(|r| (0..columns.len()).map(|i| r.get(i)).collect())
        .collect();
    Ok(Rows {
        columns: columns.to_vec(),
        rows,
    })
}

/// The MySQL fixture's rows as text: binary types as upper-case hex, every other `CAST(… AS
/// CHAR)`.
async fn mysql_rows(c: &mut mysql_async::Conn) -> Result<Rows> {
    let columns: Vec<(String, String)> = c
        .query(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_schema = 'k7_my' AND table_name = 'types' ORDER BY ordinal_position",
        )
        .await?;
    let exprs: Vec<String> = columns
        .iter()
        .map(|(col, ty)| match ty.as_str() {
            "blob" | "bit" | "binary" | "varbinary" => format!("HEX(`{col}`)"),
            _ => format!("CAST(`{col}` AS CHAR)"),
        })
        .collect();
    let rows: Vec<mysql_async::Row> = c
        .query(format!(
            "SELECT {} FROM k7_my.types ORDER BY id",
            exprs.join(", ")
        ))
        .await?;
    let rows = rows
        .into_iter()
        .map(|r| {
            (0..columns.len())
                .map(|i| r.get::<Option<String>, _>(i).flatten())
                .collect()
        })
        .collect();
    Ok(Rows {
        columns: columns.into_iter().map(|(c, _)| c).collect(),
        rows,
    })
}

/// A column whose text differs between the source table and the sink's target, measured: the
/// encoding it is measured in (`json`, `avro`, or `""` for both), the column, the source's text
/// and the target's.
type Known = (&'static str, &'static str, &'static str, &'static str);

/// The rows' `id`s.
fn ids(rows: &Rows) -> Vec<Option<String>> {
    rows.rows.iter().map(|r| r[0].clone()).collect()
}

/// The target's rows against the source's: the same rows, each column's text equal, or equal to
/// a `known` difference of that column, and each `known` difference of the encoding met (a stale
/// one is an error). Every difference otherwise.
fn compare(source: &Rows, target: &Rows, known: &[Known], encoding: &str) -> Result<(), String> {
    if ids(source) != ids(target) {
        return Err(format!(
            "ids {:?}, the source's {:?}",
            ids(target),
            ids(source)
        ));
    }
    let applies = |e: &str| e.is_empty() || e == encoding;
    let mut diffs = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for (s, t) in source.rows.iter().zip(&target.rows) {
        for (i, col) in source.columns.iter().enumerate() {
            let (sv, tv) = (s[i].as_deref(), t[i].as_deref());
            if sv == tv {
                continue;
            }
            let met = known.iter().position(|(e, c, ks, kt)| {
                applies(e) && c == col && sv == Some(*ks) && tv == Some(*kt)
            });
            match met {
                Some(k) => {
                    seen.insert(k);
                }
                None => diffs.push(format!("id {:?}: {col} {sv:?} -> {tv:?}", s[0])),
            }
        }
    }
    for (k, (e, c, ks, kt)) in known.iter().enumerate() {
        if applies(e) && !seen.contains(&k) {
            diffs.push(format!(
                "the known difference {c} {ks:?} -> {kt:?} wasn't met"
            ));
        }
    }
    match diffs.is_empty() {
        true => Ok(()),
        false => Err(diffs.join("; ")),
    }
}

/// A failed task's trace: its first line, and its last `Caused by`.
fn cause(trace: &str) -> String {
    let first = trace.lines().next().unwrap_or_default();
    match trace.lines().rfind(|l| l.starts_with("Caused by")) {
        Some(c) => format!("{first} / {c}"),
        None => first.to_string(),
    }
}

/// Our messages of a run: the envelope in its encoding (JSON with schemas, for the sink's
/// `JsonConverter`), the Avro schemas registered under the topic's subjects.
async fn our_messages(
    log: &TableChangeLog,
    source: &DebeziumSource,
    run: SinkRun,
    topic: &str,
) -> Result<Vec<KafkaMessage>> {
    let now_micros = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_micros() as i64;
    Ok(match run.encoding {
        "json" => debezium_json(
            log,
            source,
            &DebeziumJson {
                schemas: true,
                tombstones: run.tombstones,
                now_micros,
                table_in_key: false,
            },
        )?,
        _ => {
            let schemas = debezium_avro_schemas(log, source, false)?;
            let key = schemas
                .key
                .as_deref()
                .ok_or_else(|| anyhow!("the types table has a key"))?;
            let key_schema_id = register_schema(&format!("{topic}-key"), key).await?;
            let value_schema_id =
                register_schema(&format!("{topic}-value"), &schemas.value).await?;
            println!("{run}: registered {topic}-key {key_schema_id}, -value {value_schema_id}");
            debezium_avro(
                log,
                source,
                &DebeziumAvro {
                    tombstones: run.tombstones,
                    now_micros,
                    key_schema_id,
                    value_schema_id,
                    table_in_key: false,
                },
            )?
        }
    })
}

/// The messages to `topic` in one transaction of a transactional producer.
async fn produce(topic: &str, messages: &[KafkaMessage]) -> Result<()> {
    let p = producer(BROKER, &format!("k7-{}", uuid_like()))?;
    p.init_transactions(T)?;
    p.begin_transaction()?;
    let mut delivered = Vec::new();
    for m in messages {
        let mut r = FutureRecord::<[u8], [u8]>::to(topic);
        if let Some(k) = &m.key {
            r = r.key(k.as_slice());
        }
        if let Some(v) = &m.value {
            r = r.payload(v.as_slice());
        }
        delivered.push(
            p.send_result(r)
                .map_err(|(e, _)| anyhow!("enqueue to {topic}: {e}"))?,
        );
    }
    for d in delivered {
        d.await?
            .map_err(|(e, _)| anyhow!("deliver to {topic}: {e}"))?;
    }
    p.commit_transaction(T)?;
    Ok(())
}

/// The JDBC sink of a run on its topic, into `k7_target.<run table>` (D-M20b.7's settings).
fn sink_connector(run: SinkRun, topic: &str) -> Value {
    merged(
        json!({
            "connector.class": "io.debezium.connector.jdbc.JdbcSinkConnector",
            "tasks.max": "1",
            "topics": topic,
            "connection.url": "jdbc:postgresql://host.docker.internal:55419/avalanche",
            "connection.username": "avalanche",
            "connection.password": "avalanche",
            "insert.mode": "upsert",
            "delete.enabled": "true",
            "primary.key.mode": "record_key",
            "schema.evolution": "basic",
            "collection.name.format": format!("{TARGET_SCHEMA}.{}", run.table()),
            "consumer.override.isolation.level": "read_committed",
        }),
        converters(run.encoding),
    )
}

/// A run's progress: its connector's start, when the target first held the source's ids, when
/// the run first met its end (rows equal, the topic's end committed, the task running), and the
/// last check's state.
#[derive(Default)]
struct State {
    start: Option<tokio::time::Instant>,
    landed: Option<Duration>,
    at_end: Option<Duration>,
    last: String,
}

/// What a run's target held at one check.
struct Target {
    columns: Vec<(String, String)>,
    ids_equal: bool,
    /// Against the source's rows, `known` aside.
    compared: Result<(), String>,
    /// For the record: the ids, and whether the rows were equal.
    held: String,
}

async fn target_rows(
    admin: &Client,
    run: &SinkRun,
    expected: &Rows,
    known: &[Known],
) -> Result<Target> {
    let columns = pg_columns(admin, TARGET_SCHEMA, &run.table()).await?;
    if columns.is_empty() {
        return Ok(Target {
            columns,
            ids_equal: false,
            compared: Err("no table yet".into()),
            held: "no table".into(),
        });
    }
    Ok(
        match pg_rows(admin, TARGET_SCHEMA, &run.table(), &expected.columns).await {
            Ok(rows) => {
                let compared = compare(expected, &rows, known, run.encoding);
                let held = format!(
                    "ids {:?}, {}",
                    ids(&rows),
                    match &compared {
                        Ok(()) => "rows equal".to_string(),
                        Err(e) => e.clone(),
                    }
                );
                Target {
                    columns,
                    ids_equal: ids(&rows) == ids(expected),
                    compared,
                    held,
                }
            }
            Err(e) => Target {
                columns,
                ids_equal: false,
                compared: Err(e.to_string()),
                held: e.to_string(),
            },
        },
    )
}

/// One server's sink runs, all four at once, from one log: each run's messages on its own topic
/// and a JDBC sink on it. A run ends when its task fails; or when its target's rows equal the
/// source table's (`known` aside), the sink's consumer group has committed the topic's end and
/// the task runs, and the task still runs [`WATCH`] later; or after [`SINK_DEADLINE`] without
/// that end. Each connector is removed once its run ends.
async fn sink_runs(
    log: &TableChangeLog,
    source: &DebeziumSource,
    schema: &str,
    expected: &Rows,
    known: &[Known],
) -> Result<Vec<(SinkRun, Outcome)>> {
    let srv = if source.connector == Connector::Postgresql {
        "pg"
    } else {
        "my"
    };
    let runs = SinkRun::all(srv);
    let mut guards = Vec::new();
    let mut topics = Vec::new();
    let mut records = Vec::new();
    let connect = Connect::new();
    let admin = pg_utc().await?;
    for run in &runs {
        let source = DebeziumSource {
            name: run.source_name(),
            ..source.clone()
        };
        let topic = format!("{}.{schema}.types", run.source_name());
        guards.push(Topics::create(BROKER, &[(&topic, 1)]).await?);
        let messages = our_messages(log, &source, *run, &topic).await?;
        produce(&topic, &messages).await?;
        println!(
            "{run}: {} messages ({} tombstones) to {topic}",
            messages.len(),
            messages.iter().filter(|m| m.value.is_none()).count()
        );
        admin
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {TARGET_SCHEMA}.{}",
                run.table()
            ))
            .await?;
        topics.push(topic);
        records.push(messages.len() as i64);
    }
    let mut runs_state: Vec<State> = runs.iter().map(|_| State::default()).collect();
    for (i, run) in runs.iter().enumerate() {
        if i > 0 {
            // A second between starts, so each run's times are its own.
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        connect
            .start(&run.connector(), sink_connector(*run, &topics[i]))
            .await?;
        runs_state[i].start = Some(tokio::time::Instant::now());
    }
    let mut outcomes: Vec<Option<Outcome>> = runs.iter().map(|_| None).collect();
    while outcomes.iter().any(Option::is_none) {
        for (i, run) in runs.iter().enumerate() {
            if outcomes[i].is_some() {
                continue;
            }
            let st = &mut runs_state[i];
            let start = st.start.expect("started");
            let (state, trace) = connect.task_state(&run.connector()).await?;
            let target = target_rows(&admin, run, expected, known).await?;
            if state == "FAILED" {
                outcomes[i] = Some(Outcome::Failed {
                    elapsed: start.elapsed(),
                    error: cause(trace.as_deref().unwrap_or_default()),
                    rows: target.held,
                });
                connect.remove(&run.connector()).await?;
                continue;
            }
            if st.landed.is_none() && target.ids_equal {
                st.landed = Some(start.elapsed());
            }
            let group = format!("connect-{}", run.connector());
            let (at_end, offsets) = group_at_end(&group, &topics[i], records[i])?;
            let rows_equal = target.compared.as_ref().map(|_| ());
            st.last = match &target.compared {
                Ok(()) => format!("rows equal; {group} at {offsets}"),
                Err(e) => format!("{e}; {group} at {offsets}"),
            };
            match st.at_end {
                None if rows_equal.is_ok() && at_end && state == "RUNNING" => {
                    st.at_end = Some(start.elapsed());
                }
                // Past its end, a task that stops running (without failing) or a target that
                // stops matching ends the run, as what it is.
                Some(t) if state != "RUNNING" || rows_equal.is_err() => {
                    outcomes[i] = Some(Outcome::Lost {
                        at_end: t,
                        elapsed: start.elapsed(),
                        state,
                        rows: target.held,
                    });
                    connect.remove(&run.connector()).await?;
                    continue;
                }
                Some(t) if start.elapsed() >= t + WATCH => {
                    // Watched a commit interval on: still running, the rows still equal.
                    outcomes[i] = Some(Outcome::Rebuilt {
                        landed: st.landed.unwrap_or(t),
                        at_end: t,
                        watched: start.elapsed(),
                        columns: target.columns,
                    });
                    connect.remove(&run.connector()).await?;
                    continue;
                }
                _ => {}
            }
            // The deadline holds in every phase: without the end by `SINK_DEADLINE`, and in all
            // by `SINK_DEADLINE + WATCH`.
            let deadline = match st.at_end {
                None => SINK_DEADLINE,
                Some(_) => SINK_DEADLINE + WATCH,
            };
            if start.elapsed() > deadline {
                outcomes[i] = Some(Outcome::TimedOut {
                    landed: st.landed,
                    columns: target.columns,
                    last: st.last.clone(),
                });
                connect.remove(&run.connector()).await?;
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    drop(guards);
    Ok(runs
        .into_iter()
        .zip(outcomes.into_iter().map(|o| o.expect("every run ended")))
        .collect())
}

/// The outcomes printed; every run without tombstones must have rebuilt its table. The runs with
/// tombstones are measurements (D-M20b.7): either outcome is recorded.
pub(super) fn report(outcomes: &[(SinkRun, Outcome)]) -> Result<()> {
    let types = |columns: &[(String, String)]| -> String {
        let c: Vec<String> = columns.iter().map(|(c, t)| format!("{c} {t}")).collect();
        c.join(", ")
    };
    let secs = |d: &Duration| format!("{:.1} s", d.as_secs_f64());
    let mut failed = Vec::new();
    for (run, o) in outcomes {
        match o {
            Outcome::Rebuilt {
                landed,
                at_end,
                watched,
                columns,
            } => println!(
                "{run}: rebuilt, rows equal; rows landed {}, the topic's end committed {}, the \
                 task still running at {}; columns: {}",
                secs(landed),
                secs(at_end),
                secs(watched),
                types(columns)
            ),
            Outcome::Failed {
                elapsed,
                error,
                rows,
            } => {
                println!(
                    "{run}: the sink's task failed at {}: {error}; the target held: {rows}",
                    secs(elapsed)
                );
                if !run.tombstones {
                    failed.push(format!("{run}: {error}"));
                }
            }
            Outcome::Lost {
                at_end,
                elapsed,
                state,
                rows,
            } => {
                println!(
                    "{run}: met its end at {}, then at {} the task was {state} and the target \
                     held: {rows}",
                    secs(at_end),
                    secs(elapsed)
                );
                if !run.tombstones {
                    failed.push(format!("{run}: {state}, {rows}"));
                }
            }
            Outcome::TimedOut {
                landed,
                columns,
                last,
            } => {
                println!(
                    "{run}: not rebuilt after {SINK_DEADLINE:?} (rows landed {:?}): {last}; \
                     columns: {}",
                    landed.as_ref().map(secs),
                    types(columns)
                );
                if !run.tombstones {
                    failed.push(format!("{run}: {last}"));
                }
            }
        }
    }
    match failed.is_empty() {
        true => Ok(()),
        false => bail!("the sink didn't rebuild: {failed:?}"),
    }
}

/// The measured differences between PostgreSQL's `k7_pg.types` and the sink's target, as text
/// (2026-12-23):
/// - in JSON, the infinities become 0: `JsonConverter` reads the string form of a non-finite
///   float (Debezium's, and ours, golden-pinned) as 0. Avro carries them;
/// - `jsonb` is our compact text (D-M20b.3's fourth divergence) in the `json` column the sink
///   creates, which keeps the text as written.
const PG_KNOWN: [Known; 3] = [
    ("json", "c_real", "-Infinity", "0"),
    ("json", "c_double", "Infinity", "0"),
    (
        "",
        "c_jsonb",
        r#"{"a": [1, 2.5, null], "b": "x"}"#,
        r#"{"a":[1,2.5,null],"b":"x"}"#,
    ),
];

/// The measured differences between MySQL's `k7_my.types` and the sink's PostgreSQL target, as
/// text (2026-12-23, both encodings). The same values, each engine printing its own type's text,
/// but for the two divergences of our log:
/// - `tinyint(1)` is our boolean (D-M20b.3), a `boolean` column;
/// - a double's exponent, and a `timestamp` (MySQL's session at UTC) in a `timestamptz` column
///   (PostgreSQL's session at UTC): the same values in each engine's text;
/// - `json` is our compact text in the `json` column the sink creates; MySQL prints it spaced;
/// - `set` is our list (the log doesn't mark a set: D-M20b.3's seventh divergence), a `text[]`
///   column; Debezium's `EnumSet` text would make a `text` column.
const MYSQL_KNOWN: [Known; 5] = [
    ("", "c_bool", "1", "true"),
    ("", "c_double", "1.5e300", "1.5e+300"),
    (
        "",
        "c_timestamp",
        "2026-12-23 10:11:12.123456",
        "2026-12-23 10:11:12.123456+00",
    ),
    (
        "",
        "c_json",
        r#"{"a": [1, 2.5, null], "b": "x"}"#,
        r#"{"a":[1,2.5,null],"b":"x"}"#,
    ),
    ("", "c_set", "a,b", "{a,b}"),
];

/// The MySQL workload the sink rebuilds from: K7's, but row 1's `time` within a day. The JDBC
/// sink can't write the fixture's `-123:45:06.789012` (`MicroTime` -445506789012, as Debezium
/// writes it too) to PostgreSQL's `time`: its task fails with "Invalid value for NanoOfDay"
/// (measured 2026-12-23, both encodings).
fn mysql_sink_workload() -> Vec<String> {
    MYSQL_WORKLOAD
        .iter()
        .map(|st| st.replace("'-123:45:06.789012'", "'12:45:06.789012'"))
        .collect()
}

/// A PostgreSQL session at UTC: the comparisons' text of a `timestamptz`.
async fn pg_utc() -> Result<Client> {
    let c = pg().await?;
    c.batch_execute("SET TimeZone = 'UTC'").await?;
    Ok(c)
}

pub(super) async fn sink_pg() -> Result<Vec<(SinkRun, Outcome)>> {
    let admin = pg_utc().await?;
    admin.batch_execute(PG_FIXTURE).await?;
    admin
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS {TARGET_SCHEMA} CASCADE; CREATE SCHEMA {TARGET_SCHEMA}"
        ))
        .await?;
    install_crypto_provider();
    let yaml = PG_PIPELINE
        .replace("k7_pg_ours", "k7_pg_sink")
        .replace("[k7_pg.types, k7_pg.keyed]", "[k7_pg.types]");
    let p = pipeline(&yaml);
    let c = data_avalanche_source_pg::PgConnector::new(&p)?;
    let (mut s, tables, from) = start_ours(&c).await?;
    let workload = &PG_WORKLOAD[..4];
    for st in workload {
        admin.batch_execute(st).await?;
    }
    let lineage = Lineage {
        source_db: format!("{}/{}", p.source.host, p.source.db),
        pipeline: p.name.clone(),
    };
    let mut logs = read_ours(&mut s, &tables, &from, &lineage, workload.len(), T).await?;
    s.close().await?;
    let log = logs.pop().ok_or_else(|| anyhow!("no types log"))?;
    let columns: Vec<String> = pg_columns(&admin, "k7_pg", "types")
        .await?
        .into_iter()
        .map(|(c, _)| c)
        .collect();
    let expected = pg_rows(&admin, "k7_pg", "types", &columns).await?;
    let source = DebeziumSource {
        connector: Connector::Postgresql,
        name: String::new(),
        version: "3.8.0.Final".into(),
        server_id: None,
        binlog_base: None,
    };
    sink_runs(&log, &source, "k7_pg", &expected, &PG_KNOWN).await
}

pub(super) async fn sink_mysql() -> Result<Vec<(SinkRun, Outcome)>> {
    let mut admin = mysql_async::Conn::from_url(MYSQL_URL).await?;
    admin.query_drop(MYSQL_FIXTURE).await?;
    pg().await?
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS {TARGET_SCHEMA} CASCADE; CREATE SCHEMA {TARGET_SCHEMA}"
        ))
        .await?;
    install_crypto_provider();
    let p = pipeline(&mysql_pipeline());
    let c = data_avalanche_source_mysql::MySqlConnector::new(&p)?;
    let (mut s, tables, from) = start_ours(&c).await?;
    admin.query_drop("SET time_zone = '+00:00'").await?;
    let workload = mysql_sink_workload();
    for st in &workload {
        admin.query_drop(st).await?;
    }
    let lineage = Lineage {
        source_db: format!("{}/{}", p.source.host, p.source.db),
        pipeline: p.name.clone(),
    };
    let mut logs = read_ours(&mut s, &tables, &from, &lineage, workload.len(), T).await?;
    s.close().await?;
    let log = logs.pop().ok_or_else(|| anyhow!("no types log"))?;
    let expected = mysql_rows(&mut admin).await?;
    // Q-M20b-1 (B): the source's server id and the binlog files' base name, from the server.
    let server_id: Option<u64> = admin.query_first("SELECT @@server_id").await?;
    let basename: Option<String> = admin.query_first("SELECT @@log_bin_basename").await?;
    let binlog_base = basename
        .as_deref()
        .map(|b| b.rsplit('/').next().unwrap_or(b).to_string())
        .ok_or_else(|| anyhow!("no binlog base name"))?;
    let source = DebeziumSource {
        connector: Connector::Mysql,
        name: String::new(),
        version: "3.8.0.Final".into(),
        server_id,
        binlog_base: Some(binlog_base),
    };
    sink_runs(&log, &source, "k7_my", &expected, &MYSQL_KNOWN).await
}

/// Every step is tried, its error printed; an error of any fails the cleanup at the end.
pub(super) async fn cleanup_sink() -> Result<()> {
    let mut failed = Failures::default();
    let connect = Connect::new();
    // Connect's listing failing (Connect down or restarting after a failed run) is noted, and
    // the steps after it still run: the slot would otherwise hold the server's WAL.
    for srv in ["pg", "my"] {
        match connect.named(&format!("k7-{srv}-sink-")).await {
            Ok(names) => {
                for name in names {
                    failed.note(&name, connect.remove(&name).await);
                }
            }
            Err(e) => failed.note(&format!("the {srv} sink connectors"), Err(e)),
        }
    }
    failed.note(
        "the slots, publications and schema",
        drop_pg_objects().await,
    );
    let target = async {
        pg().await?
            .batch_execute(&format!("DROP SCHEMA IF EXISTS {TARGET_SCHEMA} CASCADE"))
            .await?;
        Ok(())
    };
    failed.note("the target schema", target.await);
    let db = async {
        let mut admin = mysql_async::Conn::from_url(MYSQL_URL).await?;
        admin.query_drop("DROP DATABASE IF EXISTS k7_my").await?;
        Ok(())
    };
    failed.note("the database", db.await);
    failed.note("the topics", delete_topics("k7ours").await);
    failed.note("the subjects", delete_subjects("k7ours").await);
    failed.note("the consumer groups", delete_groups("connect-k7-").await);
    failed.result()
}
