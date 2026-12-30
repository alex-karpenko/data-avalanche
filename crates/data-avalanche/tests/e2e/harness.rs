//! One E2E test's world on the source under test ([`Source::from_env`]): PostgreSQL's schema
//! `e2e_<test>` with its slot and publication, or MySQL's database `e2e_<test>` with a user of
//! that name; a prefix for `globals.state` and the lake on the run's [`Store`] (RustFS unless
//! `DATA_AVALANCHE_E2E_STORE` names another), a config file, and the binary as a child process.

use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use data_avalanche_core::{Sink, SourcePosition, TableRef};
use data_avalanche_sink_delta::{DeltaLocation, DeltaSink, DeltaSinkConfig};
use data_avalanche_state::{
    ConfigGenerations, DocStore, HaltsDoc, LeaseDoc, Leases, PipelineDocs, StateError,
    TableSnapshotDoc, Versioned,
};
use data_avalanche_storage::{
    ObjectStoreVersioned, StoreError, colocated_state, explicit_state, table_root,
};
use data_avalanche_testkit::{delete_prefix, unique_prefix};
use futures_util::TryStreamExt;
use jiff::Timestamp;
use rustls::pki_types::{CertificateDer, ServerName};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_rustls::TlsConnector;

pub use crate::source::{Db, Source};

/// test-infra's broker, its PLAINTEXT listener.
pub const KAFKA: &str = "127.0.0.1:59092";
pub use crate::store::Store;

/// Polls `cond` every 100 ms until it holds, for at most `within`.
pub async fn eventually<F, Fut>(what: &str, within: Duration, mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let until = Instant::now() + within;
    while !cond().await {
        assert!(Instant::now() < until, "timed out waiting until {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A free TCP port on loopback: a node's API port, or one nothing listens on.
pub fn free_port() -> u16 {
    next_port(|port| std::net::TcpListener::bind(("127.0.0.1", port)).is_ok())
}

/// A free UDP port on loopback: a node's gossip port.
pub fn free_udp_port() -> u16 {
    next_port(|port| std::net::UdpSocket::bind(("127.0.0.1", port)).is_ok())
}

/// The next port `free` takes, each given once: a node binds it only later, and again at each
/// restart. So it is below the ports the system gives out itself (Linux from 32768, macOS from
/// 49152), or any other program could be given it in between.
fn next_port(free: impl Fn(u16) -> bool) -> u16 {
    const FIRST: u16 = 20_000;
    const COUNT: u16 = 12_000;
    static NEXT: OnceLock<AtomicU32> = OnceLock::new();
    // Another run starts elsewhere: a node a killed run left may still hold its ports.
    let next = NEXT.get_or_init(|| {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        AtomicU32::new(now.map_or(0, |t| t.subsec_micros() % u32::from(COUNT)))
    });
    (0..COUNT)
        .map(|_| {
            let n = next.fetch_add(1, Ordering::Relaxed) % u32::from(COUNT);
            FIRST + u16::try_from(n).expect("below COUNT")
        })
        .find(|port| free(*port))
        .expect("a free port")
}

/// What a test sets beyond the defaults (YAML flow entries, each starting with `, `).
#[derive(Debug, Clone, Default)]
pub struct Options<'a> {
    /// `tables` entries, e.g. `, snapshots: { mode: never }`. `@SCHEMA@.` qualifies a table
    /// name as the source's patterns do: `e2e_<test>.` on PostgreSQL, nothing on MySQL (V-064).
    pub tables: &'a str,
    /// `sink` entries, e.g. `, flush: { rows: 10 }`.
    pub sink: &'a str,
    /// `sink.type: object_store` with these `sink.object_store` entries (the inside of a flow
    /// map, e.g. `encoding: jsonl, compression: gzip`); `None` is the Delta sink.
    pub object_store: Option<&'a str>,
    /// `sink.type: kafka` on the test broker's PLAINTEXT listener, with these `sink.kafka`
    /// entries beyond `brokers` and `security_protocol`, each starting with `, ` (e.g.
    /// `, encoding: avro`): `Some("")` for the defaults. Its `sink.prefix` is
    /// [`E2e::topic_prefix`] ([`E2e::out_prefix`] with [`Options::kafka_source`], so it doesn't
    /// read the topics it writes), and its state is under the store's bucket, `<prefix>/state`.
    pub kafka: Option<&'a str>,
    /// `source.type: kafka`: the pipeline reads the topics prefixed [`E2e::topic_prefix`] (the
    /// Debezium connector's topic prefix, a Kafka sink's `sink.prefix`), with these
    /// `source.kafka` entries beyond `prefix` (the inside of a flow map, e.g.
    /// `brokers: ["127.0.0.1:59092"], security_protocol: plaintext`). The source database is
    /// still the test's: another pipeline, or Debezium, writes the topics from it.
    pub kafka_source: Option<&'a str>,
    /// `source` keys beyond the connection, one YAML line, e.g. `timeouts: { command: 2s }`.
    pub source: &'a str,
    /// `source.postgres` entries, on PostgreSQL.
    pub postgres: &'a str,
    /// `source.mysql` entries, on MySQL.
    pub mysql: &'a str,
    /// The port the pipeline connects to, when not the server's (a proxy in front of it).
    pub port: Option<u16>,
    /// Pipeline keys beyond `source`, `tables` and `sink`, one YAML line, e.g.
    /// `schema_evolution: { rescan_interval: 2s }`.
    pub pipeline: &'a str,
    /// `globals.cluster` entries, each `, key: value` a line of the block, e.g.
    /// `, rebalance_stabilization: 3s`.
    pub cluster: &'a str,
    /// `globals.cluster.memberlist` entries, e.g. `, join_members: ["127.0.0.1:7946"]`.
    pub memberlist: &'a str,
    /// More pipelines, YAML under `pipelines:` (2-space indent); `@SCHEMA@`, `@PREFIX@`,
    /// `@BUCKET@` and `@TOPICS@` ([`E2e::topic_prefix`]) are replaced, `@INCLUDE@` by the pattern
    /// of every table of the test, and a line
    /// `@SOURCE(<suffix>)@` by the source block ([`E2e::source_block`]).
    pub pipelines: &'a str,
    /// `globals.api` entries beyond the address, e.g. `, auth: jwt, jwt: { … }`.
    pub api: &'a str,
    /// More `globals` keys, one YAML line, e.g. `tracing: { otlp_endpoint: … }`.
    pub globals: &'a str,
    /// `globals.log`, a YAML flow map; `{ level: info, format: compact }` when empty.
    pub log: &'a str,
    /// The product's defaults for the lease (15 s, renewed every 5 s) and the test's pipeline's
    /// flush (30 s), which D-V1.3's lag targets assume: the acceptance runs. Off, the suite's
    /// shorter ones (a 6 s lease, a 1 s flush).
    pub defaults: bool,
}

/// The rows [`E2e::insert_series`] gives a key `g`.
#[derive(Debug, Clone, Copy)]
pub enum Doc {
    /// `'row <g>'`.
    Row,
    /// `n` times `x`.
    Pad(u32),
}

pub struct E2e {
    pub test: String,
    /// PostgreSQL's schema, MySQL's database: `e2e_<test>`.
    pub schema: String,
    pub source: Source,
    /// Where `globals.state` and the lake are.
    pub store: Store,
    prefix: String,
    /// The first node's (`n1`) API port.
    port: u16,
    dir: tempfile::TempDir,
    /// The config every node runs; its per-node values come from `E2E_*` variables, as a
    /// cluster's one config takes them from each pod's environment (D-3: a node runs the
    /// cluster's generation, not its own file).
    template: String,
    pub db: Db,
    /// How the tests reach each node's API.
    client: Client,
    /// Set by [`Self::cleanup`]; a test that ends without it fails ([`Drop`]).
    cleaned: bool,
    /// The suffixes of [`Options::pipelines`]' `@SOURCE(<suffix>)@`: the test's other sources,
    /// which [`Self::cleanup`] drops too.
    sources: Vec<String>,
    /// The test's pipelines write or read Kafka topics ([`Options::kafka`],
    /// [`Options::kafka_source`], `@TOPICS@`): [`Self::cleanup`] deletes them.
    kafka: bool,
    /// The pipeline writes Kafka ([`Options::kafka`]), so its documents are at an explicit
    /// `state.prefix`; a Kafka source with another sink keeps them beside its lake.
    state_apart: bool,
}

/// How a test reaches a node's API: plain HTTP, or TLS trusting one certificate.
#[derive(Clone, Default)]
struct Client {
    tls: Option<TlsConnector>,
}

impl E2e {
    /// Drops what an earlier run of `test` left in the source, creates its schema (PostgreSQL)
    /// or database and user (MySQL), runs `ddl` in it, and writes the config. On PostgreSQL it
    /// resets the server-wide `max_slot_wal_keep_size` first.
    pub async fn new(test: &str, ddl: &str, o: Options<'_>) -> Self {
        Self::on(Source::from_env(), test, ddl, o).await
    }

    /// [`Self::new`] on `source` rather than the suite's.
    pub async fn on(source: Source, test: &str, ddl: &str, o: Options<'_>) -> Self {
        let kafka =
            o.kafka.is_some() || o.kafka_source.is_some() || o.pipelines.contains("@TOPICS@");
        if kafka {
            crate::topics::delete_leftover_connectors(test).await;
        }
        let db = Db::connect(source).await;
        let schema = format!("e2e_{test}");
        match source {
            Source::Postgres { .. } => {
                // A scenario sets it (guards.rs) and restores it, but a run killed in between
                // leaves it set for the next. ALTER SYSTEM runs outside a transaction: one per
                // call.
                for sql in [
                    "ALTER SYSTEM RESET max_slot_wal_keep_size",
                    "SELECT pg_reload_conf()",
                ] {
                    db.exec(sql).await.expect(sql);
                }
                drop_slot(&db, &schema).await;
                // The other pipelines' sources, which a failed run leaves too.
                for suffix in source_suffixes(o.pipelines) {
                    drop_slot(&db, &format!("{schema}{suffix}")).await;
                    db.exec(&format!("DROP PUBLICATION IF EXISTS {schema}{suffix}_pub"))
                        .await
                        .expect("a publication dropped");
                }
                db.exec(&format!(
                    "DROP PUBLICATION IF EXISTS {schema}_pub;
                     DROP SCHEMA IF EXISTS {schema} CASCADE;
                     CREATE SCHEMA {schema};
                     SET search_path = {schema};
                     {ddl}
                     RESET search_path;"
                ))
                .await
                .expect("test DDL");
            }
            Source::Mysql(_) => {
                // The pipeline's own user: its binlog dump is the one in the process list with
                // that user ([`Self::stream_open`]).
                db.exec(&format!(
                    "DROP DATABASE IF EXISTS {schema};
                     CREATE DATABASE {schema};
                     DROP USER IF EXISTS '{schema}'@'%';
                     CREATE USER '{schema}'@'%' IDENTIFIED BY 'avalanche';
                     GRANT SELECT, REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO '{schema}'@'%';"
                ))
                .await
                .expect("the test database");
                if !ddl.is_empty() {
                    db.exec(&format!("USE {schema}; {ddl}"))
                        .await
                        .expect("test DDL");
                }
            }
        }
        let mut e = Self {
            test: test.to_owned(),
            schema,
            source,
            store: Store::from_env(),
            prefix: unique_prefix(&format!("e2e-{test}")),
            port: free_port(),
            dir: tempfile::tempdir().expect("a temp dir"),
            template: String::new(),
            db,
            client: Client::default(),
            cleaned: false,
            sources: source_suffixes(o.pipelines),
            kafka,
            state_apart: o.kafka.is_some(),
        };
        if e.kafka {
            crate::topics::delete_leftovers(test).await;
        }
        e.template = e.yaml(&o);
        std::fs::write(e.config_path(), &e.template).expect("the config file");
        e
    }

    /// The config file every node reads.
    pub fn config_path(&self) -> PathBuf {
        self.dir.path().join("config.yaml")
    }

    /// The config file every node reads.
    pub fn config(&self) -> String {
        std::fs::read_to_string(self.config_path()).expect("the config file")
    }

    /// Rewrites the config file: what the next reload publishes (Clustering §9.2).
    pub fn write_config(&self, text: &str) {
        std::fs::write(self.config_path(), text).expect("the config file");
    }

    /// Publishes the config file as the cluster's next generation in `globals.state`, as a
    /// reload does, with no node running: the next start runs it from its first step.
    pub async fn publish_config(&self) {
        let generations = ConfigGenerations::new(self.docs_at(&format!("{}/globals", self.prefix)));
        let current = generations
            .current()
            .await
            .expect("the generation reads")
            .expect("a node published one");
        generations
            .publish(&current.pointer, &self.config(), "e2e", Timestamp::now())
            .await
            .expect("the generation published");
    }

    /// The `source` block of a pipeline named `test` (on PostgreSQL the slot and publication
    /// `e2e_<test>` take `suffix`; on MySQL it is ignored, both pipelines share the test's
    /// database and user), indented for a pipeline under `pipelines:`; `extra` is one more line of
    /// `source` keys and `postgres` / `mysql` their flow entries.
    pub fn source_block(
        &self,
        suffix: &str,
        port: Option<u16>,
        extra: &str,
        postgres: &str,
        mysql: &str,
    ) -> String {
        let s = &self.schema;
        match self.source {
            Source::Postgres { port: pg } => format!(
                "    source:
      host: 127.0.0.1
      port: {port}
      db: avalanche
      user: avalanche
      password: avalanche
      ssl_mode: disable
      {extra}
      postgres: {{ publication: {s}{suffix}_pub, slot: {s}{suffix}{postgres} }}",
                port = port.unwrap_or(pg),
            ),
            Source::Mysql(t) => format!(
                "    source:
      type: mysql
      host: 127.0.0.1
      port: {port}
      db: {s}
      user: {s}
      password: avalanche
      ssl_mode: disable
      {extra}
      mysql: {{ replication_type: {repl}{mysql} }}",
                port = port.unwrap_or(t.port),
                repl = t.replication,
            ),
        }
    }

    /// The `source` block of a pipeline that reads the test's topics ([`Options::kafka_source`]):
    /// `entries` in `source.kafka` beside its `prefix`, `extra` one more line of `source` keys.
    fn kafka_source_block(&self, entries: &str, extra: &str) -> String {
        format!(
            "    source:
      type: kafka
      {extra}
      kafka: {{ prefix: {topics}, {entries} }}",
            topics = self.topic_prefix(),
        )
    }

    /// `@SCHEMA@.` as the source's table patterns qualify a name.
    fn qualify(&self, text: &str) -> String {
        let q = match self.source {
            Source::Postgres { .. } => format!("{}.", self.schema),
            Source::Mysql(_) => String::new(),
        };
        text.replace("@SCHEMA@.", &q)
    }

    fn yaml(&self, o: &Options<'_>) -> String {
        let include = self.qualify("@SCHEMA@.*");
        // A Kafka source's tables are its topics' `<schema>.<table>`, on either database.
        let main_include = match o.kafka_source {
            Some(_) => format!("{}.*", self.schema),
            None => include.clone(),
        };
        let mut more = o.pipelines.to_owned();
        while let Some(at) = more.find("@SOURCE(") {
            let end = at + more[at..].find(")@").expect("@SOURCE(<suffix>)@");
            let block = self.source_block(&more[at + 8..end], None, "", "", "");
            more.replace_range(at..end + 2, &block);
        }
        let more = more
            .replace("@INCLUDE@", &include)
            .replace("@SCHEMA@", &self.schema)
            .replace("@PREFIX@", &self.prefix)
            .replace("@BUCKET@", &self.store.bucket())
            .replace("@TOPICS@", &self.topic_prefix());
        format!(
            r#"config_version: 1
globals:
  cloud: {cloud}
  state: {{ bucket: {bucket}, prefix: {prefix}/globals }}
  api: {{ address: "127.0.0.1:${{E2E_API_PORT}}"{api} }}
  log: {log}
  cluster:{lease}
    drain_timeout: 30s{cluster}
    memberlist: {{ node_name: "${{E2E_NODE}}", bind_addr: [127.0.0.1], bind_port: "${{E2E_GOSSIP_PORT}}", advertise_addr: 127.0.0.1, advertise_port: "${{E2E_ADVERTISE_PORT}}"{memberlist} }}
  {globals}
pipelines:
  {test}:
    id: {test}
{source}
    tables: {{ include: ['{main_include}']{tables} }}
    {sink_line}
    {pipeline}
{more}
"#,
            bucket = self.store.bucket(),
            cloud = self.store.cloud(),
            prefix = self.prefix,
            test = self.test,
            source = match o.kafka_source {
                Some(entries) => self.kafka_source_block(entries, o.source),
                None => self.source_block("", o.port, o.source, o.postgres, o.mysql),
            },
            tables = self.qualify(o.tables),
            sink_line = self.sink_line(o),
            pipeline = o.pipeline,
            cluster = o.cluster.replace(", ", "\n    "),
            lease = if o.defaults {
                ""
            } else {
                "\n    lease_duration: 6s\n    lease_renewal_interval: 2s"
            },
            memberlist = o.memberlist,
            api = o.api,
            globals = o.globals,
            log = if o.log.is_empty() {
                "{ level: info, format: compact }"
            } else {
                o.log
            },
        )
    }

    /// The pipeline's `sink` line: Delta, the object store or Kafka ([`Options`]); Kafka's with
    /// its `state` line before it, since it has no bucket.
    fn sink_line(&self, o: &Options<'_>) -> String {
        let (bucket, prefix) = (self.store.bucket(), &self.prefix);
        let flush = if o.defaults {
            ""
        } else {
            ", flush: { seconds: 1 }"
        };
        let sink = o.sink;
        match (o.object_store, o.kafka) {
            (_, Some(entries)) => format!(
                "state: {{ bucket: {bucket}, prefix: {prefix}/state }}
    sink: {{ type: kafka, prefix: {topics}, kafka: {{ brokers: [\"{KAFKA}\"], security_protocol: plaintext{entries} }}{flush}{sink} }}",
                topics = match o.kafka_source {
                    Some(_) => self.out_prefix(),
                    None => self.topic_prefix(),
                },
            ),
            (Some(entries), None) => format!(
                "sink: {{ type: object_store, bucket: {bucket}, prefix: {prefix}/lake, object_store: {{ {entries} }}{flush}{sink} }}"
            ),
            (None, None) => format!(
                "sink: {{ type: delta, bucket: {bucket}, prefix: {prefix}/lake, delta: {{}}{flush}{sink} }}"
            ),
        }
    }

    /// The Kafka sink's `sink.prefix` ([`Options::kafka`]), Debezium's topic prefix: the test's
    /// own, `e2e_<test>_<12 hex digits>`, since a topic's name can't hold the store prefix's `/`.
    /// With [`Options::kafka_source`] it is the prefix the pipeline reads (the upstream writer's),
    /// and its own sink's is [`Self::out_prefix`].
    pub fn topic_prefix(&self) -> String {
        let run: String = self
            .prefix
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .chars()
            .filter(char::is_ascii_hexdigit)
            .take(12)
            .collect();
        format!("e2e_{}_{run}", self.test)
    }

    /// The table's topic, as the Kafka sink names it by default: `<prefix>.<schema>.<table>`.
    /// With [`Options::kafka_source`], the topic read; the one written is [`Self::out_topic`].
    pub fn topic(&self, table: &str) -> String {
        format!("{}.{}.{table}", self.topic_prefix(), self.schema)
    }

    /// The Kafka sink's `sink.prefix` when the pipeline also reads Kafka
    /// ([`Options::kafka_source`]): beside [`Self::topic_prefix`], which it reads.
    pub fn out_prefix(&self) -> String {
        format!("{}_out", self.topic_prefix())
    }

    /// The table's topic under [`Self::out_prefix`].
    pub fn out_topic(&self, table: &str) -> String {
        format!("{}.{}.{table}", self.out_prefix(), self.schema)
    }

    /// Starts the binary as node `n1`; `env` adds variables (a crash point).
    pub fn start(&self, env: &[(&str, &str)]) -> Proc {
        self.spawn("n1", self.port, env)
    }

    /// Starts the binary as another node, with its own name and API port.
    pub fn start_node(&self, node: &str) -> Proc {
        self.start_node_with(node, &[])
    }

    /// [`Self::start_node`] with more variables (a node's gossip ports).
    pub fn start_node_with(&self, node: &str, env: &[(&str, &str)]) -> Proc {
        self.spawn(node, free_port(), env)
    }

    /// Runs node `node` with its API on `port`, gossiping alone on a loopback port of its own;
    /// `env` adds variables (and may set `E2E_ADVERTISE_PORT`).
    fn spawn(&self, node: &str, port: u16, env: &[(&str, &str)]) -> Proc {
        let gossip = free_udp_port().to_string();
        let log = self.dir.path().join(format!(
            "run-{}.log",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let out = std::fs::File::create(&log).expect("the log file");
        let err = out.try_clone().expect("the log file");
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_data-avalanche"));
        cmd.args(["run", "--config"])
            .arg(self.config_path())
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .envs(self.store.env())
            .env("RUST_BACKTRACE", "1")
            .env("E2E_NODE", node)
            .env("E2E_API_PORT", port.to_string())
            .env("E2E_GOSSIP_PORT", &gossip)
            .env("E2E_ADVERTISE_PORT", &gossip)
            .stdin(Stdio::null())
            .stdout(out)
            .stderr(err);
        for (k, v) in env {
            cmd.env(k, v);
        }
        Proc {
            child: cmd.spawn().expect("the binary starts"),
            port,
            log,
            client: self.client.clone(),
            token: None,
        }
    }

    /// The nodes started from now on serve their API with TLS (`globals.api.tls`), on a
    /// certificate for `127.0.0.1` the tests trust.
    pub fn trust(&mut self, cert: CertificateDer<'static>) {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert).expect("the certificate");
        let config = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("TLS versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
        self.client.tls = Some(TlsConnector::from(Arc::new(config)));
    }

    pub fn table(&self, name: &str) -> TableRef {
        TableRef::new(&self.schema, name)
    }

    /// A reader of the pipeline's Delta tables.
    pub fn lake(&self) -> DeltaSink {
        self.lake_in("lake")
    }

    /// [`Self::lake`] of the pipeline whose sink prefix ends in `lake` (`lake`, `lake_b`).
    pub fn lake_in(&self, lake: &str) -> DeltaSink {
        DeltaSink::new(DeltaSinkConfig {
            pipeline_id: self.test.clone(),
            location: DeltaLocation::Bucket {
                backend: self.store.backend(),
                bucket: self.store.bucket(),
                prefix: format!("{}/{lake}", self.prefix),
                options: self.store.lake_options(),
            },
            table: Default::default(),
            merge_memory_limit: None,
            // It reads, never creates: the mode only decides how a sink makes a table.
            write_mode: data_avalanche_core::WriteMode::Mirror,
        })
    }

    /// The table's rows in the lake, `None` before it exists.
    pub async fn content(&self, table: &str) -> Option<RecordBatch> {
        self.content_in("lake", table).await
    }

    /// [`Self::content`] in the lake `lake`.
    pub async fn content_in(&self, lake: &str, table: &str) -> Option<RecordBatch> {
        self.lake_in(lake)
            .content(&self.table(table))
            .await
            .expect("the lake reads")
    }

    /// The table's `id`s in the lake, in key order.
    pub async fn ids(&self, table: &str) -> Vec<i64> {
        self.ids_in("lake", table).await
    }

    /// [`Self::ids`] in the lake `lake`.
    pub async fn ids_in(&self, lake: &str, table: &str) -> Vec<i64> {
        let content = self
            .lake_in(lake)
            .content(&self.table(table))
            .await
            .expect("the lake reads");
        match content {
            None => vec![],
            Some(b) => {
                let ids = b
                    .column_by_name("id")
                    .expect("an id column")
                    .as_primitive::<Int64Type>();
                assert_eq!(ids.null_count(), 0);
                ids.values().to_vec()
            }
        }
    }

    /// The source table's `id`s, in key order.
    pub async fn source_ids(&self, table: &str) -> Vec<i64> {
        self.source_rows(table, &["id"])
            .await
            .iter()
            .map(|r| r[0].parse().expect("an id"))
            .collect()
    }

    /// The lake's `cols` of `table` as text (`NULL` for a null), in key order.
    pub async fn rows(&self, table: &str, cols: &[&str]) -> Vec<Vec<String>> {
        self.try_rows(table, cols)
            .await
            .unwrap_or_else(|| panic!("the lake's {table} has no column among {cols:?}"))
    }

    /// `rows`, or `None` when the lake's `table` lacks one of `cols` (a pipeline that lags behind
    /// a DDL: DA-X-14). A missing table is no rows.
    pub async fn try_rows(&self, table: &str, cols: &[&str]) -> Option<Vec<Vec<String>>> {
        self.try_rows_in("lake", table, cols).await
    }

    /// [`Self::try_rows`] in the lake `lake`.
    pub async fn try_rows_in(
        &self,
        lake: &str,
        table: &str,
        cols: &[&str],
    ) -> Option<Vec<Vec<String>>> {
        let Some(b) = self.content_in(lake, table).await else {
            return Some(vec![]);
        };
        let options = FormatOptions::default().with_null("NULL");
        let columns: Vec<_> = cols
            .iter()
            .map(|c| {
                let a = b.column_by_name(c)?;
                Some(ArrayFormatter::try_new(a.as_ref(), &options).expect("a formatter"))
            })
            .collect::<Option<_>>()?;
        Some(
            (0..b.num_rows())
                .map(|i| columns.iter().map(|f| f.value(i).to_string()).collect())
                .collect(),
        )
    }

    /// The source's `cols` of `table` as the server prints them (`NULL` for a null), in key
    /// order.
    pub async fn source_rows(&self, table: &str, cols: &[&str]) -> Vec<Vec<String>> {
        let sql = format!(
            "SELECT {} FROM {}.{table} ORDER BY id",
            cols.join(", "),
            self.schema
        );
        self.db
            .text(&sql)
            .await
            .expect("the source reads")
            .into_iter()
            .map(|r| {
                r.into_iter()
                    .map(|c| c.unwrap_or_else(|| "NULL".into()))
                    .collect()
            })
            .collect()
    }

    /// Waits until the lake's `table` has the source's rows, compared on `cols`.
    pub async fn mirrored(&self, table: &str, cols: &[&str]) {
        self.mirrored_in("lake", table, cols, Duration::from_secs(60))
            .await;
    }

    /// [`Self::mirrored`] in the lake `lake`, waiting at most `within`.
    pub async fn mirrored_in(&self, lake: &str, table: &str, cols: &[&str], within: Duration) {
        let want = self.source_rows(table, cols).await;
        let what = format!(
            "{lake}/{table} has the source's {} rows on {cols:?}",
            want.len()
        );
        eventually(&what, within, async || {
            self.try_rows_in(lake, table, cols).await.as_ref() == Some(&want)
        })
        .await;
    }

    /// Waits until the lake's `table` has exactly the source's ids.
    pub async fn converged(&self, table: &str) {
        self.converged_in("lake", table, Duration::from_secs(60))
            .await;
    }

    /// [`Self::converged`] in the lake `lake`, waiting at most `within`.
    pub async fn converged_in(&self, lake: &str, table: &str, within: Duration) {
        let want = self.source_ids(table).await;
        let what = format!("{lake}/{table} has the source's {} rows", want.len());
        eventually(&what, within, async || {
            self.ids_in(lake, table).await == want
        })
        .await;
    }

    /// Whether the source streams to the pipeline now: PostgreSQL's slot has a walsender,
    /// MySQL runs a binlog dump for the pipeline's user. A slot being created is `active` too,
    /// held by the session that creates it, so the holder must be a walsender
    /// (`pg_stat_replication` lists only those).
    pub async fn stream_open(&self) -> bool {
        let sql = match self.source {
            Source::Postgres { .. } => format!(
                "SELECT 1 FROM pg_replication_slots s
                 JOIN pg_stat_replication r ON r.pid = s.active_pid
                 WHERE s.slot_name = '{}'",
                self.schema
            ),
            Source::Mysql(_) => format!(
                "SELECT 1 FROM information_schema.PROCESSLIST
                 WHERE USER = '{}' AND COMMAND LIKE 'Binlog Dump%'",
                self.schema
            ),
        };
        self.db.any(&sql).await
    }

    /// Waits until the source streams to the pipeline: from here on, a change is read.
    pub async fn streaming(&self) {
        eventually("the source streams", Duration::from_secs(60), async || {
            self.stream_open().await
        })
        .await;
    }

    /// The position the table's latest commit marker names.
    pub async fn marker(&self, table: &str) -> SourcePosition {
        self.lake()
            .table_state(&self.table(table))
            .await
            .expect("the lake reads")
            .marker
            .expect("a commit marker")
            .committed_position
    }

    /// Whether the source's acknowledged position has reached `at`: PostgreSQL's slot, MySQL's
    /// checkpoint (the binlog keeps no position for the pipeline: the checkpoint is its ack).
    pub async fn acknowledges(&self, at: &SourcePosition) -> bool {
        match self.source {
            Source::Postgres { .. } => {
                self.db
                    .any(&format!(
                        "SELECT 1 FROM pg_replication_slots
                         WHERE slot_name = '{}' AND confirmed_flush_lsn >= '{}'::pg_lsn",
                        self.schema,
                        at.untagged()
                    ))
                    .await
            }
            Source::Mysql(_) => self
                .docs()
                .position()
                .await
                .expect("the position reads")
                .is_some_and(|v| v.doc.position.covers(at).expect("one dialect")),
        }
    }

    /// Waits until the source's acknowledged position reaches `at`: everything before it is
    /// committed and checkpointed.
    pub async fn acknowledged(&self, at: &SourcePosition) {
        let what = format!("the source acknowledges {at}");
        eventually(&what, Duration::from_secs(60), async || {
            self.acknowledges(at).await
        })
        .await;
    }

    /// Runs `sql` in the test's schema or database.
    pub async fn exec(&self, sql: &str) {
        let wrapped = match self.source {
            Source::Postgres { .. } => {
                format!(
                    "SET search_path = {}; {sql}; RESET search_path;",
                    self.schema
                )
            }
            Source::Mysql(_) => format!("USE {}; {sql}", self.schema),
        };
        self.db
            .exec(&wrapped)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    /// Inserts keys 1..=`n` into `table` (`id`, `doc`) in one statement: one transaction.
    pub async fn insert_series(&self, table: &str, n: u64, doc: Doc) {
        self.exec(&self.series(table, n, doc)).await;
    }

    /// The statement of [`Self::insert_series`] (MySQL: with the session setting before it).
    pub fn series(&self, table: &str, n: u64, doc: Doc) -> String {
        match (self.source, doc) {
            (Source::Postgres { .. }, Doc::Row) => {
                format!("INSERT INTO {table} SELECT g, 'row ' || g FROM generate_series(1, {n}) g")
            }
            (Source::Postgres { .. }, Doc::Pad(w)) => format!(
                "INSERT INTO {table} SELECT g, repeat('x', {w}) FROM generate_series(1, {n}) g"
            ),
            (Source::Mysql(t), doc) => {
                let doc = match doc {
                    Doc::Row => "CONCAT('row ', g)".to_owned(),
                    Doc::Pad(w) => format!("REPEAT('x', {w})"),
                };
                // The recursion's ceiling, 1000 by default on both: MySQL's
                // `cte_max_recursion_depth`, MariaDB's `max_recursive_iterations`.
                let var = if t.mariadb {
                    "max_recursive_iterations"
                } else {
                    "cte_max_recursion_depth"
                };
                let depth = format!("SET SESSION {var} = {n}; ");
                format!(
                    "{depth}INSERT INTO {table} (id, doc) WITH RECURSIVE s (g) AS
                     (SELECT 1 UNION ALL SELECT g + 1 FROM s WHERE g < {n}) SELECT g, {doc} FROM s"
                )
            }
        }
    }

    fn docs_at(&self, root: &str) -> DocStore {
        let store = ObjectStoreVersioned::new(self.store.objects(), root).expect("a root");
        DocStore::new(std::sync::Arc::new(store))
    }

    /// The pipeline's lease in `globals.state`.
    pub async fn lease(&self) -> Option<Versioned<LeaseDoc>> {
        self.lease_of(&self.test).await
    }

    /// Pipeline `id`'s lease in `globals.state`.
    pub async fn lease_of(&self, id: &str) -> Option<Versioned<LeaseDoc>> {
        let leases = Leases::new(self.docs_at(&format!("{}/globals", self.prefix)));
        read_again(&format!("{id}'s lease"), READ_AGAIN_AFTER, async || {
            leases.observe(id).await
        })
        .await
    }

    /// Drops the slot and publication of the pipeline whose source block took `suffix`
    /// ([`Options::pipelines`]' `@SOURCE(<suffix>)@`), on PostgreSQL; [`Self::cleanup`] drops
    /// only the test's own.
    pub async fn drop_source(&self, suffix: &str) {
        if let Source::Postgres { .. } = self.source {
            let name = format!("{}{suffix}", self.schema);
            drop_slot(&self.db, &name).await;
            self.db
                .exec(&format!("DROP PUBLICATION IF EXISTS {name}_pub"))
                .await
                .expect("the publication drops");
        }
    }

    /// On PostgreSQL, whether the slot of the pipeline whose source block took `suffix` exists;
    /// `None` on MySQL, which has none.
    pub async fn slot_exists(&self, suffix: &str) -> Option<bool> {
        let Source::Postgres { .. } = self.source else {
            return None;
        };
        let slot = format!("{}{suffix}", self.schema);
        let n = self
            .db
            .pg()
            .query_one(
                "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .await
            .expect("slots read")
            .get::<_, i64>(0);
        Some(n > 0)
    }

    /// The pipeline's own documents, co-located with the lake (`<sink.prefix>/.pipeline-state`).
    pub fn docs(&self) -> PipelineDocs {
        PipelineDocs::new(self.docs_at(&self.state_root()))
    }

    /// Where the pipeline's own documents are: beside its lake (`<sink.prefix>/.pipeline-state`),
    /// or a Kafka sink's explicit `state.prefix` ([`Options::kafka`]).
    fn state_root(&self) -> String {
        if self.state_apart {
            explicit_state(
                &self.store.bucket(),
                None,
                &format!("{}/state", self.prefix),
            )
            .root
        } else {
            colocated_state(&self.store.bucket(), &self.lake_prefix()).root
        }
    }

    /// The table's snapshot document.
    pub async fn snapshot(&self, table: &str) -> Option<TableSnapshotDoc> {
        self.docs()
            .table_snapshot(&self.table(table))
            .await
            .expect("the snapshot document reads")
            .map(|v| v.doc)
    }

    /// [`Self::snapshot`] of the pipeline whose state is under `<prefix>/<state>`; `None` before it
    /// wrote one.
    #[allow(dead_code)] // the load target's
    pub async fn snapshot_in(&self, state: &str, table: &str) -> Option<TableSnapshotDoc> {
        self.docs_apart(state)
            .1
            .table_snapshot(&self.table(table))
            .await
            .expect("the snapshot document reads")
            .map(|v| v.doc)
    }

    /// The documents of the pipeline whose state is under `<prefix>/<state>`, and their root.
    fn docs_apart(&self, state: &str) -> (String, PipelineDocs) {
        let prefix = format!("{}/{state}", self.prefix);
        let root = explicit_state(&self.store.bucket(), None, &prefix).root;
        let docs = PipelineDocs::new(self.docs_at(&root));
        (root, docs)
    }

    /// Waits until the table's snapshot is completed (`completed_at` set, and not `before`'s),
    /// and returns its document.
    pub async fn completed(
        &self,
        table: &str,
        before: Option<&TableSnapshotDoc>,
    ) -> TableSnapshotDoc {
        let before = before.and_then(|b| b.completed_at);
        let until = Instant::now() + Duration::from_secs(60);
        loop {
            if let Some(s) = self.snapshot(table).await
                && s.completed_at.is_some()
                && s.completed_at != before
            {
                return s;
            }
            assert!(
                Instant::now() < until,
                "timed out waiting for {table}'s snapshot"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// The pipeline's halt registry, once the pipeline has opened ([`halts_under`]).
    pub async fn halts(&self) -> HaltsDoc {
        halts_under(&self.state_root(), &self.docs()).await
    }

    /// Neither pipeline of a chain has a halted table: the test's, and the one writing its topics,
    /// whose state is under `<prefix>/state_up` ([`crate::kafka_source::upstream`]). `when` names
    /// the moment in the failure.
    pub async fn assert_chain_unhalted(&self, when: &str) {
        let own = self.halts().await.tables;
        assert!(own.is_empty(), "halted {when}: {own:?}");
        let up = self.halts_at("state_up").await.tables;
        assert!(up.is_empty(), "the upstream halted {when}: {up:?}");
    }

    /// The halts of the pipeline whose state is under `<prefix>/<state>` ([`halts_under`]).
    async fn halts_at(&self, state: &str) -> HaltsDoc {
        let (root, docs) = self.docs_apart(state);
        halts_under(&root, &docs).await
    }

    /// The Delta table's commits in version order, each its actions.
    pub async fn log(&self, table: &str) -> Vec<Vec<serde_json::Value>> {
        self.log_in("lake", table).await
    }

    /// The events of an object-store table, in the order they were appended: its files by their
    /// sequence, which `part-<sequence>` leads with, whatever their day; each file's events in
    /// order. Every encoding the sink writes is read (`.gz` and `.zst` too): a JSON one as its
    /// objects, CSV as its cells' JSON text, CBOR as JSON, Parquet and Avro as each column's text.
    pub async fn files(&self, table: &str) -> Vec<serde_json::Value> {
        let store = self.store.objects();
        let root = object_store::path::Path::from(self.table_root(table));
        let mut files: Vec<_> = store
            .list(Some(&root))
            .try_collect::<Vec<_>>()
            .await
            .expect("the table lists")
            .into_iter()
            .map(|m| m.location)
            .filter(|l| l.as_ref().contains("/dt="))
            .collect();
        files.sort_by_key(|l| l.filename().map(str::to_owned));
        let mut events = vec![];
        for f in files {
            let bytes = store
                .get_opts(&f, object_store::GetOptions::default())
                .await
                .expect("a file")
                .bytes()
                .await
                .expect("a file");
            events.extend(file_events(f.as_ref(), bytes));
        }
        events
    }

    /// [`Self::log`] in the lake `lake`.
    pub async fn log_in(&self, lake: &str, table: &str) -> Vec<Vec<serde_json::Value>> {
        let store = self.store.objects();
        let root = table_root(
            &self.store.bucket(),
            &format!("{}/{lake}", self.prefix),
            &self.schema,
            table,
        )
        .root;
        let log = object_store::path::Path::from(format!("{root}/_delta_log"));
        let mut files: Vec<_> = store
            .list(Some(&log))
            .try_collect::<Vec<_>>()
            .await
            .expect("the log lists")
            .into_iter()
            .map(|m| m.location)
            .filter(|l| l.extension() == Some("json"))
            .collect();
        files.sort();
        let mut commits = vec![];
        for f in files {
            let bytes = store
                .get_opts(&f, object_store::GetOptions::default())
                .await
                .expect("a commit")
                .bytes()
                .await
                .expect("a commit");
            let text = String::from_utf8(bytes.to_vec()).expect("UTF-8");
            commits.push(
                text.lines()
                    .map(|l| serde_json::from_str(l).expect("an action"))
                    .collect(),
            );
        }
        commits
    }

    fn lake_prefix(&self) -> String {
        format!("{}/lake", self.prefix)
    }

    fn table_root(&self, table: &str) -> String {
        table_root(
            &self.store.bucket(),
            &self.lake_prefix(),
            &self.schema,
            table,
        )
        .root
    }

    /// The Delta table's root as an `s3://` URL (RustFS's).
    pub fn table_url(&self, table: &str) -> String {
        format!("s3://{}/{}", self.store.bucket(), self.table_root(table))
    }

    /// The Delta table's commits: its `_delta_log/*.json` files.
    pub async fn commits(&self, table: &str) -> usize {
        self.log(table).await.len()
    }

    /// Deletes the Delta table from the lake, as an operator would.
    pub async fn drop_lake_table(&self, table: &str) {
        delete_prefix(self.store.objects().as_ref(), &self.table_root(table)).await;
    }

    /// Deletes the pipeline's own documents (`<sink.prefix>/.pipeline-state`), as a lost state
    /// would: the next start meets the lake's tables with no schema cached (DA-SNAP-13).
    pub async fn wipe_state(&self) {
        delete_prefix(self.store.objects().as_ref(), &self.state_root()).await;
    }

    /// The metrics' `source_db` label: PostgreSQL's database, MySQL's (the test's).
    pub fn source_db(&self) -> &str {
        match self.source {
            Source::Postgres { .. } => "avalanche",
            Source::Mysql(_) => &self.schema,
        }
    }

    /// The `data_avalanche_pipeline_status` line of pipeline `pipeline` for `status`, set.
    pub fn status_of(&self, pipeline: &str, status: &str) -> String {
        format!(
            r#"data_avalanche_pipeline_status{{pipeline="{pipeline}",source_host="127.0.0.1",source_db="{}",status="{status}"}} 1"#,
            self.source_db()
        )
    }

    /// The `data_avalanche_pipeline_status` line for `status`, set.
    pub fn status(&self, status: &str) -> String {
        self.status_of(&self.test, status)
    }

    /// The labels of the pipeline's series.
    pub fn labels(&self) -> String {
        format!(
            r#"pipeline="{}",source_host="127.0.0.1",source_db="{}""#,
            self.test,
            self.source_db()
        )
    }

    /// Drops what the test made in the source, and the prefix.
    pub async fn cleanup(mut self) {
        let s = &self.schema;
        match self.source {
            Source::Postgres { .. } => {
                for suffix in &self.sources {
                    self.drop_source(suffix).await;
                }
                drop_slot(&self.db, s).await;
                self.db
                    .exec(&format!(
                        "DROP PUBLICATION IF EXISTS {s}_pub; DROP SCHEMA IF EXISTS {s} CASCADE;"
                    ))
                    .await
                    .expect("cleanup");
            }
            Source::Mysql(_) => self
                .db
                .exec(&format!(
                    "DROP DATABASE IF EXISTS {s}; DROP USER IF EXISTS '{s}'@'%';"
                ))
                .await
                .expect("cleanup"),
        }
        delete_prefix(self.store.objects().as_ref(), &self.prefix).await;
        if self.kafka {
            crate::topics::delete_topics(&self.topic_prefix()).await;
            crate::topics::delete_subjects(&self.topic_prefix()).await;
        }
        self.cleaned = true;
    }
}

/// A test that ends without [`E2e::cleanup`] fails: what it made in the source would stay until
/// its next run, and on PostgreSQL its slot holds the server's WAL all that time. A test that
/// failed already leaves it to its next run ([`E2e::new`] drops it).
impl Drop for E2e {
    fn drop(&mut self) {
        if !self.cleaned && !std::thread::panicking() {
            panic!(
                "{}: the test ended without `cleanup()`, leaving its slot or database",
                self.test
            );
        }
    }
}

/// The suffixes of `pipelines`' `@SOURCE(<suffix>)@` lines, in order: each names a source of its
/// own, whose slot and publication are `<schema><suffix>` ([`E2e::drop_source`]).
fn source_suffixes(pipelines: &str) -> Vec<String> {
    pipelines
        .split("@SOURCE(")
        .skip(1)
        .map(|s| s.split_once(")@").expect("@SOURCE(<suffix>)@").0.to_owned())
        .collect()
}

/// How many times [`read_again`] reads.
const READS: usize = 4;
/// The pause between [`read_again`]'s reads.
const READ_AGAIN_AFTER: Duration = Duration::from_secs(1);

/// Reads `what` through `read`, again after a transient storage failure (a brief network error)
/// up to [`READS`] reads in all, `pause` apart; any other failure, or the last read's, panics.
/// The harness's own reads aren't the product's, which `cloud.yml` (1.1.1) exercises.
async fn read_again<T>(
    what: &str,
    pause: Duration,
    mut read: impl AsyncFnMut() -> Result<T, StateError>,
) -> T {
    let mut tried = 0;
    loop {
        tried += 1;
        match read().await {
            Ok(v) => return v,
            Err(StateError::Store(StoreError::Transient { .. })) if tried < READS => {
                tokio::time::sleep(pause).await;
            }
            Err(e) => panic!("{what} doesn't read, tried {tried} of {READS}: {e}"),
        }
    }
}

/// The halts `docs` holds, a pipeline's documents under `root`. A missing registry reads as no
/// halt, so the pipeline's state document must be there: the root is right.
async fn halts_under(root: &str, docs: &PipelineDocs) -> HaltsDoc {
    assert!(
        docs.state().await.expect("the state reads").is_some(),
        "no pipeline state under {root}"
    );
    docs.halts().await.expect("the halts read")
}

/// Drops the slot, waiting for a walsender still holding it to go.
async fn drop_slot(db: &Db, slot: &str) {
    let admin = db.pg();
    for _ in 0..100 {
        let r = admin
            .execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
                 WHERE slot_name = $1 AND NOT active",
                &[&slot],
            )
            .await;
        let left = admin
            .query_one(
                "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .await
            .expect("slots read")
            .get::<_, i64>(0);
        if r.is_ok() && left == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("slot {slot} stays active");
}

/// The binary as a child process; killed when dropped.
pub struct Proc {
    child: Child,
    port: u16,
    log: PathBuf,
    client: Client,
    /// The bearer token of [`Self::call`].
    token: Option<String>,
}

/// `GET path` on the API at `127.0.0.1:port`, plain HTTP: the status code and the JSON body,
/// `None` when nothing answers or the body isn't JSON.
pub async fn get_json(port: u16, path: &str) -> Option<(u16, serde_json::Value)> {
    let request = format!("GET {path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n");
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .ok()?;
    let out = exchange(tcp, request.as_bytes()).await?;
    let (head, body) = out.split_once("\r\n\r\n")?;
    Some((
        head.get(9..12)?.parse().ok()?,
        serde_json::from_str(body).ok()?,
    ))
}

/// One HTTP/1.1 exchange on `s`: the answer's text.
async fn exchange<S: AsyncRead + AsyncWrite + Unpin>(mut s: S, request: &[u8]) -> Option<String> {
    s.write_all(request).await.ok()?;
    let mut out = String::new();
    s.read_to_string(&mut out).await.ok()?;
    Some(out)
}

/// A `GET /v1/stream` open on a node, read one message at a time.
pub struct Sse {
    read: Box<dyn AsyncRead + Send + Unpin>,
    buffer: String,
}

impl Sse {
    /// The next message's kind and data, keep-alive comments skipped; `None` once the stream
    /// ended.
    pub async fn next(&mut self) -> Option<(String, serde_json::Value)> {
        loop {
            while let Some(end) = self.buffer.find("\n\n") {
                let frame: String = self.buffer.drain(..end + 2).collect();
                let kind = frame.lines().find_map(|l| l.strip_prefix("event:"));
                let data = frame.lines().find_map(|l| l.strip_prefix("data:"));
                if let (Some(kind), Some(data)) = (kind, data) {
                    let data = serde_json::from_str(data.trim()).expect("a message's data is JSON");
                    return Some((kind.trim().to_owned(), data));
                }
            }
            let mut chunk = [0u8; 8192];
            let n = self.read.read(&mut chunk).await.ok()?;
            if n == 0 {
                return None;
            }
            self.buffer
                .push_str(std::str::from_utf8(&chunk[..n]).expect("UTF-8"));
        }
    }

    /// Reads on until a message of `kind` whose data `is` what is waited for, within `within`:
    /// its data. Panics past it, naming `what` and the messages read meanwhile.
    pub async fn until(
        &mut self,
        what: &str,
        kind: &str,
        within: Duration,
        is: impl Fn(&serde_json::Value) -> bool,
    ) -> serde_json::Value {
        let mut read = Vec::new();
        let found = tokio::time::timeout(within, async {
            while let Some((k, v)) = self.next().await {
                if k == kind && is(&v) {
                    return Some(v);
                }
                read.push(format!("{k} {v}"));
            }
            None
        })
        .await;
        match found {
            Ok(Some(v)) => v,
            _ => panic!(
                "{what}: no such {kind} within {within:?}; read meanwhile:\n{}",
                read.join("\n")
            ),
        }
    }
}

impl Proc {
    /// Opens `GET path` as a stream, with the token of [`Self::authorize`], over HTTP/1.0: its
    /// answer's body is the stream's bytes as sent. `None` when nothing answers or the answer
    /// isn't `200`.
    pub async fn stream(&self, path: &str) -> Option<Sse> {
        let auth = self.token.as_deref().map(|t| format!("Bearer {t}"));
        let headers: Vec<(&str, &str)> = auth
            .as_deref()
            .map(|a| ("Authorization", a))
            .into_iter()
            .collect();
        self.stream_with(path, &headers).await
    }

    /// [`Self::stream`], with `headers` (a session's cookie) instead of the token.
    pub async fn stream_with(&self, path: &str, headers: &[(&str, &str)]) -> Option<Sse> {
        let headers: String = headers
            .iter()
            .map(|(k, v)| format!("{k}: {v}\r\n"))
            .collect();
        let request = format!("GET {path} HTTP/1.0\r\nHost: t\r\n{headers}\r\n");
        let tcp = tokio::net::TcpStream::connect(("127.0.0.1", self.port))
            .await
            .ok()?;
        let mut read: Box<dyn AsyncRead + Send + Unpin> = match &self.client.tls {
            None => {
                let mut tcp = tcp;
                tcp.write_all(request.as_bytes()).await.ok()?;
                Box::new(tcp)
            }
            Some(tls) => {
                let name = ServerName::IpAddress(std::net::Ipv4Addr::LOCALHOST.into());
                let mut s = tls.connect(name, tcp).await.ok()?;
                s.write_all(request.as_bytes()).await.ok()?;
                Box::new(s)
            }
        };
        // The head, a byte at a time: what follows it is the stream's.
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            let mut b = [0u8; 1];
            if read.read(&mut b).await.ok()? == 0 {
                return None;
            }
            head.push(b[0]);
        }
        let head = String::from_utf8(head).ok()?;
        if head.get(9..12) != Some("200") {
            return None;
        }
        Some(Sse {
            read,
            buffer: String::new(),
        })
    }

    /// The API's port.
    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    async fn get(&self, path: &str) -> Option<(u16, String)> {
        self.request("GET", path).await
    }

    /// A request without a body, with the token of [`Self::authorize`]: the status code and
    /// the body.
    async fn request(&self, method: &str, path: &str) -> Option<(u16, String)> {
        let (code, _, body) = self.send(self.token.as_deref(), method, path, "").await?;
        Some((code, body))
    }

    /// A request with `token` as its bearer and `body` (YAML) as its body: the status code,
    /// the head and the body. `None` when nothing answers.
    pub async fn send(
        &self,
        token: Option<&str>,
        method: &str,
        path: &str,
        body: &str,
    ) -> Option<(u16, String, String)> {
        let auth = token.map(|t| format!("Bearer {t}"));
        let mut headers = vec![("Content-Type", "application/yaml")];
        if let Some(a) = &auth {
            headers.push(("Authorization", a));
        }
        self.exchange(method, path, &headers, body).await
    }

    /// A request with `headers` and `body`: the status code, the head and the body. `None` when
    /// nothing answers.
    pub async fn exchange(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Option<(u16, String, String)> {
        let headers: String = headers
            .iter()
            .map(|(k, v)| format!("{k}: {v}\r\n"))
            .collect();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: t\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let tcp = tokio::net::TcpStream::connect(("127.0.0.1", self.port))
            .await
            .ok()?;
        let out = match &self.client.tls {
            None => exchange(tcp, request.as_bytes()).await?,
            Some(tls) => {
                let name = ServerName::IpAddress(std::net::Ipv4Addr::LOCALHOST.into());
                exchange(tls.connect(name, tcp).await.ok()?, request.as_bytes()).await?
            }
        };
        let (head, body) = out.split_once("\r\n\r\n")?;
        Some((
            head.get(9..12)?.parse().ok()?,
            head.to_owned(),
            body.to_owned(),
        ))
    }

    /// [`Self::exchange`], panicking with the method and the path when nothing answers.
    pub async fn exchange_ok(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> (u16, String, String) {
        self.exchange(method, path, headers, body)
            .await
            .unwrap_or_else(|| panic!("{method} {path} answers"))
    }

    /// [`Self::call`] and the other requests carry `token` as their bearer from now on.
    pub fn authorize(&mut self, token: &str) {
        self.token = Some(token.to_owned());
    }

    /// A request without a body: the status code and the JSON body.
    pub async fn call(&self, method: &str, path: &str) -> (u16, serde_json::Value) {
        let (code, body) = self
            .request(method, path)
            .await
            .unwrap_or_else(|| panic!("{method} {path} answers"));
        let v = serde_json::from_str(&body).unwrap_or_else(|e| panic!("{e}: {body}"));
        (code, v)
    }

    /// `GET path`'s status code, `None` when nothing answers.
    pub async fn answers(&self, path: &str) -> Option<u16> {
        self.get(path).await.map(|(code, _)| code)
    }

    /// `POST /v1/pipelines/<id>/<action>`: the status code and the JSON body.
    pub async fn ask(&self, id: &str, action: &str) -> (u16, serde_json::Value) {
        self.call("POST", &format!("/v1/pipelines/{id}/{action}"))
            .await
    }

    /// Waits until `GET /v1/pipelines/<id>` shows `actual` as the pipeline's actual state: what
    /// its owner wrote in `status.json`, under the live lease.
    pub async fn shows(&self, id: &str, actual: &str) {
        let what = format!("{id} shows {actual}");
        eventually(&what, Duration::from_secs(60), async || {
            self.call("GET", &format!("/v1/pipelines/{id}")).await.1["actual_state"] == actual
        })
        .await;
    }

    /// The process's id: its memory, for the soak (`tests/load`).
    #[allow(dead_code)]
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Waits for `/health/ready`.
    pub async fn ready(&mut self) {
        let until = Instant::now() + Duration::from_secs(60);
        loop {
            if let Some(status) = self.child.try_wait().expect("the child") {
                panic!(
                    "the binary exited ({status}) before it was ready:\n{}",
                    self.log()
                );
            }
            if let Some((200, _)) = self.get("/health/ready").await {
                return;
            }
            assert!(
                Instant::now() < until,
                "not ready within 60 s:\n{}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub async fn metrics(&self) -> String {
        self.get("/metrics").await.expect("/metrics answers").1
    }

    /// `POST /v1/config/reload`: the status code and the JSON body.
    pub async fn reload(&self) -> (u16, serde_json::Value) {
        self.call("POST", "/v1/config/reload").await
    }

    /// `GET /v1/config/status`'s JSON body.
    pub async fn config_status(&self) -> serde_json::Value {
        let (code, v) = self.call("GET", "/v1/config/status").await;
        assert_eq!(code, 200, "{v}");
        v
    }

    /// Waits until the metrics have a line equal to `line`.
    pub async fn metric(&self, line: &str) {
        let what = format!("the metric line {line}");
        eventually(&what, Duration::from_secs(60), async || {
            self.metrics().await.lines().any(|l| l == line)
        })
        .await;
    }

    /// SIGTERM, then the exit (within 60 s).
    pub async fn terminate(mut self) -> ExitStatus {
        let pid = self.child.id().to_string();
        let sent = Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .expect("kill runs");
        assert!(sent.success());
        self.exit().await
    }

    /// Sends `signal` (`STOP`, `CONT`): a stop-the-world pause and its end.
    pub fn signal(&self, signal: &str) {
        let pid = self.child.id().to_string();
        let sent = Command::new("kill")
            .args([&format!("-{signal}"), &pid])
            .status()
            .expect("kill runs");
        assert!(sent.success(), "kill -{signal}");
    }

    /// `kill -9`, as a host failure would.
    pub async fn kill(mut self) -> ExitStatus {
        let pid = self.child.id().to_string();
        let sent = Command::new("kill")
            .args(["-KILL", &pid])
            .status()
            .expect("kill runs");
        assert!(sent.success());
        self.exit().await
    }

    /// Waits for the process to end by itself (a crash point), within 60 s.
    pub async fn exit(&mut self) -> ExitStatus {
        let until = Instant::now() + Duration::from_secs(60);
        loop {
            if let Some(status) = self.child.try_wait().expect("the child") {
                return status;
            }
            assert!(
                Instant::now() < until,
                "still running after 60 s:\n{}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

impl Drop for Proc {
    /// A failing test shows the process's log.
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if std::thread::panicking() {
            eprintln!("---- data-avalanche log ----\n{}", self.log());
        }
    }
}

/// The events of one object-store file, by its name's extension (see [`E2e::files`]).
fn file_events(name: &str, bytes: bytes::Bytes) -> Vec<serde_json::Value> {
    use std::io::Read as _;
    let (name, bytes) = if let Some(n) = name.strip_suffix(".gz") {
        let mut out = Vec::new();
        flate2::read::GzDecoder::new(bytes.as_ref())
            .read_to_end(&mut out)
            .expect("gzip");
        (n, bytes::Bytes::from(out))
    } else if let Some(n) = name.strip_suffix(".zst") {
        (
            n,
            bytes::Bytes::from(zstd::decode_all(bytes.as_ref()).expect("zstd")),
        )
    } else {
        (name, bytes)
    };
    let json = |b: &[u8]| -> serde_json::Value { serde_json::from_slice(b).expect("JSON") };
    match name.rsplit('.').next() {
        Some("jsonl") => bytes
            .split(|b| *b == b'\n')
            .filter(|l| !l.is_empty())
            .map(json)
            .collect(),
        Some("json") => match json(&bytes) {
            serde_json::Value::Array(events) => events,
            other => panic!("a JSON array file holds {other}"),
        },
        Some("cbor") => {
            let mut cursor = std::io::Cursor::new(bytes.as_ref());
            let mut out = vec![];
            while (cursor.position() as usize) < bytes.len() {
                let v: ciborium::value::Value =
                    ciborium::from_reader(&mut cursor).expect("a CBOR event");
                out.push(serde_json::to_value(&v).expect("CBOR as JSON"));
            }
            out
        }
        Some("csv") => {
            let mut r = csv::Reader::from_reader(bytes.as_ref());
            let header = r.headers().expect("a CSV header").clone();
            r.records()
                .map(|rec| {
                    let rec = rec.expect("a CSV record");
                    let cells = header.iter().zip(rec.iter()).map(|(h, c)| {
                        // A cell is its value's JSON text; a bare string is its text.
                        let v = match c {
                            "" => serde_json::Value::Null,
                            c => serde_json::from_str(c)
                                .unwrap_or_else(|_| serde_json::Value::String(c.into())),
                        };
                        (h.to_owned(), v)
                    });
                    serde_json::Value::Object(cells.collect())
                })
                .collect()
        }
        Some("parquet") => batch_events(
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
                .expect("a Parquet file")
                .build()
                .expect("a Parquet reader")
                .map(|b| b.expect("a Parquet batch")),
        ),
        Some("avro") => batch_events(
            arrow_avro::reader::ReaderBuilder::new()
                .build(std::io::Cursor::new(bytes))
                .expect("an Avro file")
                .map(|b| b.expect("an Avro batch")),
        ),
        other => panic!("an object-store file of an unknown encoding: {other:?} ({name})"),
    }
}

/// Each row as an object of its columns' text (a NULL as `null`).
fn batch_events(batches: impl Iterator<Item = RecordBatch>) -> Vec<serde_json::Value> {
    let opts = FormatOptions::default();
    let mut out = vec![];
    for b in batches {
        let schema = b.schema();
        let formatters: Vec<_> = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).expect("a formatter"))
            .collect();
        for r in 0..b.num_rows() {
            let cells = schema
                .fields()
                .iter()
                .zip(b.columns())
                .zip(&formatters)
                .map(|((f, c), fmt)| {
                    let v = if c.is_null(r) {
                        serde_json::Value::Null
                    } else {
                        serde_json::Value::String(fmt.value(r).to_string())
                    };
                    (f.name().clone(), v)
                });
            out.push(serde_json::Value::Object(cells.collect()));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Every encoding the object-store sink writes, plain and compressed, reads back as the
    /// events' `_op` and `id` (the E2E's `events` reads an `id` as a number or its text).
    #[test]
    fn every_object_store_encoding_reads_back() {
        use std::io::Write as _;

        use data_avalanche_codec::{Encoding, encode};
        use data_avalanche_core::position::Lsn;
        use data_avalanche_core::{
            CdcEvent, ColumnSchema, ColumnValue as C, ColumnValueType as V, Op, PositionRange, Row,
            SourceSeq, TableSchema,
        };
        use data_avalanche_pipeline::{Lineage, TableLog};

        let table = TableRef::new("public", "items");
        let schema = TableSchema::new(
            table.clone(),
            vec![
                ColumnSchema::new("id", V::Int64, "bigint").not_null(),
                ColumnSchema::new("doc", V::Text, "text"),
            ],
            vec!["id".into()],
        )
        .unwrap();
        let mut tl = TableLog::new(schema);
        let txn = SourcePosition::Pg(Lsn(95));
        for (i, id) in [3i64, 1, 2].into_iter().enumerate() {
            tl.apply(&CdcEvent {
                op: Op::Insert,
                table: table.clone(),
                before: None,
                after: Some(Row(vec![
                    ("id".into(), C::Int64(id)),
                    ("doc".into(), C::Text(format!("d{id}"))),
                ])),
                source_pos: txn.clone(),
                change_seq: SourceSeq::Pg(Lsn(1000 + i as u64)),
                xid: 100,
                commit_ts_micros: 0,
            })
            .unwrap();
        }
        tl.commit_txn(&txn, &SourcePosition::Pg(Lsn(100)), true);
        let log = tl.flush(
            &Lineage {
                source_db: "db".into(),
                pipeline: "p".into(),
            },
            PositionRange {
                start: SourcePosition::Pg(Lsn(1)),
                end: SourcePosition::Pg(Lsn(100)),
                last_change: SourcePosition::Pg(Lsn(100)),
            },
            None,
        );
        for encoding in Encoding::ALL {
            let plain = encode(&log, encoding).unwrap();
            let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            gz.write_all(&plain).unwrap();
            let files = [
                (format!("part.{}", encoding.extension()), plain.clone()),
                (
                    format!("part.{}.gz", encoding.extension()),
                    gz.finish().unwrap(),
                ),
                (
                    format!("part.{}.zst", encoding.extension()),
                    zstd::encode_all(plain.as_slice(), 0).unwrap(),
                ),
            ];
            for (name, bytes) in files {
                let got: Vec<(String, i64)> = file_events(&name, bytes.into())
                    .iter()
                    .map(|v| {
                        let id = v["id"]
                            .as_i64()
                            .or_else(|| v["id"].as_str().and_then(|s| s.parse().ok()))
                            .unwrap_or_else(|| panic!("{name}: an id in {v}"));
                        (v["_op"].as_str().unwrap().to_owned(), id)
                    })
                    .collect();
                let want: Vec<(String, i64)> = [3, 1, 2]
                    .into_iter()
                    .map(|id| ("I".to_owned(), id))
                    .collect();
                assert_eq!(got, want, "{name}");
            }
        }
    }

    fn transient() -> StateError {
        StateError::Store(StoreError::Transient {
            key: "leases/p".into(),
            reason: "error sending request".into(),
        })
    }

    #[tokio::test]
    async fn a_transient_failure_is_read_again() {
        let reads = AtomicUsize::new(0);
        let v = read_again("the lease", Duration::ZERO, async || {
            match reads.fetch_add(1, Ordering::SeqCst) {
                0 | 1 => Err(transient()),
                _ => Ok(7),
            }
        })
        .await;
        assert_eq!((v, reads.load(Ordering::SeqCst)), (7, 3));
    }

    #[tokio::test]
    async fn a_failure_that_lasts_fails_after_the_last_read() {
        use futures_util::FutureExt;
        let reads = AtomicUsize::new(0);
        let read = read_again("the lease", Duration::ZERO, async || {
            reads.fetch_add(1, Ordering::SeqCst);
            Err::<(), _>(transient())
        });
        let why = std::panic::AssertUnwindSafe(read)
            .catch_unwind()
            .await
            .expect_err("it fails");
        let why = why.downcast_ref::<String>().expect("a message");
        assert!(
            why.starts_with("the lease doesn't read, tried 4 of 4: transient storage failure"),
            "{why}"
        );
        assert_eq!(reads.load(Ordering::SeqCst), READS);
    }

    #[tokio::test]
    #[should_panic(expected = "the lease doesn't read, tried 1 of 4: leases/p: not a valid lease")]
    async fn any_other_failure_isnt_read_again() {
        read_again("the lease", Duration::ZERO, async || {
            Err::<(), _>(StateError::Corrupt {
                key: "leases/p".into(),
                kind: "lease",
                reason: "no holder".into(),
            })
        })
        .await;
    }

    #[test]
    fn a_node_s_port_is_never_one_the_system_gives_out() {
        let ports: Vec<u16> = (0..200)
            .flat_map(|_| [free_port(), free_udp_port()])
            .collect();
        // Linux gives out 32768 and up, macOS 49152 and up.
        assert!(
            ports.iter().all(|p| (1024..32_768).contains(p)),
            "{ports:?}"
        );
        let distinct: std::collections::BTreeSet<_> = ports.iter().collect();
        assert_eq!(distinct.len(), ports.len(), "a port given twice: {ports:?}");
    }

    #[test]
    fn the_other_pipelines_sources_are_found() {
        let pipelines = "  b:\n    id: b\n@SOURCE(_b)@\n  p07:\n    id: p07\n@SOURCE(_p07)@\n";
        assert_eq!(source_suffixes(pipelines), ["_b", "_p07"]);
        assert!(source_suffixes("").is_empty());
    }
}
