//! The source under test (Q-M7b-1): PostgreSQL by default, MySQL or MariaDB with
//! `DATA_AVALANCHE_E2E_SOURCE=mysql` (the server `DATA_AVALANCHE_MYSQL` names, else [`DEFAULT_TARGET`]),
//! and an admin connection that speaks either.

use mysql_async::prelude::Queryable;
use tokio::sync::Mutex;
use tokio_postgres::{NoTls, SimpleQueryMessage};

/// The PostgreSQL port under test: `DATA_AVALANCHE_PG_PORT`, else `postgres-19` (55419).
pub fn pg_port() -> u16 {
    std::env::var("DATA_AVALANCHE_PG_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(55419)
}

/// A MySQL or MariaDB server of `test-infra/compose.yaml`, and the position mode a pipeline
/// reads it in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Target {
    pub name: &'static str,
    pub port: u16,
    pub mariadb: bool,
    /// `replication_type`: `gtid` or `binlog`.
    pub replication: &'static str,
    /// The compose service (its container is `data-avalanche-test-<service>-1`).
    pub service: &'static str,
    /// The server runs with `gtid_mode = OFF`.
    pub gtid_off: bool,
    /// The server offers TLS.
    pub tls: bool,
    /// The same line's GTID server, which the file/position failover scenario fails over to.
    pub twin: Option<&'static str>,
    /// The server writes MariaDB's InnoDB-based binlog (`binlog_storage_engine = innodb`): GTID
    /// positions only, and no purge check before the dump.
    pub innodb_binlog: bool,
}

const TARGETS: [Target; 11] = [
    Target {
        name: "mysql-97",
        port: 53397,
        mariadb: false,
        replication: "gtid",
        service: "mysql-97",
        gtid_off: false,
        tls: true,
        twin: None,
        innodb_binlog: false,
    },
    Target {
        name: "mysql-97-nogtid",
        port: 53398,
        mariadb: false,
        replication: "binlog",
        service: "mysql-97-nogtid",
        gtid_off: true,
        tls: false,
        twin: Some("mysql-97"),
        innodb_binlog: false,
    },
    Target {
        name: "mysql-84",
        port: 53384,
        mariadb: false,
        replication: "gtid",
        service: "mysql-84",
        gtid_off: false,
        tls: true,
        twin: None,
        innodb_binlog: false,
    },
    Target {
        name: "mysql-84-nogtid",
        port: 53385,
        mariadb: false,
        replication: "binlog",
        service: "mysql-84-nogtid",
        gtid_off: true,
        tls: false,
        twin: Some("mysql-84"),
        innodb_binlog: false,
    },
    Target {
        name: "mariadb-123",
        port: 53323,
        mariadb: true,
        replication: "gtid",
        service: "mariadb-123",
        gtid_off: false,
        tls: true,
        twin: None,
        innodb_binlog: false,
    },
    Target {
        name: "mariadb-123-innodb",
        port: 53324,
        mariadb: true,
        replication: "gtid",
        service: "mariadb-123-innodb",
        gtid_off: false,
        tls: true,
        twin: None,
        innodb_binlog: true,
    },
    Target {
        name: "mariadb-123-binlog",
        port: 53323,
        mariadb: true,
        replication: "binlog",
        service: "mariadb-123",
        gtid_off: false,
        tls: true,
        twin: None,
        innodb_binlog: false,
    },
    Target {
        name: "mariadb-118",
        port: 53318,
        mariadb: true,
        replication: "gtid",
        service: "mariadb-118",
        gtid_off: false,
        tls: true,
        twin: None,
        innodb_binlog: false,
    },
    Target {
        name: "mariadb-118-binlog",
        port: 53318,
        mariadb: true,
        replication: "binlog",
        service: "mariadb-118",
        gtid_off: false,
        tls: true,
        twin: None,
        innodb_binlog: false,
    },
    Target {
        name: "mariadb-114",
        port: 53314,
        mariadb: true,
        replication: "gtid",
        service: "mariadb-114",
        gtid_off: false,
        tls: true,
        twin: None,
        innodb_binlog: false,
    },
    Target {
        name: "mariadb-1011",
        port: 53311,
        mariadb: true,
        replication: "gtid",
        service: "mariadb-1011",
        gtid_off: false,
        tls: false,
        twin: None,
        innodb_binlog: false,
    },
];

/// The default target: the newest MySQL line, on every change (P-8).
pub const DEFAULT_TARGET: &str = "mysql-97";

/// A MySQL target by name.
///
/// # Panics
/// When `name` isn't one of [`TARGETS`].
pub fn target(name: &str) -> Target {
    TARGETS
        .into_iter()
        .find(|t| t.name == name)
        .unwrap_or_else(|| panic!("{name}: not a test-infra MySQL target"))
}

/// The source the suite runs against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Postgres { port: u16 },
    Mysql(Target),
}

impl Source {
    /// From `DATA_AVALANCHE_E2E_SOURCE` (`postgres`, the default, or `mysql`).
    ///
    /// # Panics
    /// On another value, or a `DATA_AVALANCHE_MYSQL` that names no target.
    pub fn from_env() -> Self {
        match std::env::var("DATA_AVALANCHE_E2E_SOURCE").as_deref() {
            Err(_) | Ok("" | "postgres") => Self::Postgres { port: pg_port() },
            Ok("mysql") => Self::Mysql(target(
                &std::env::var("DATA_AVALANCHE_MYSQL").unwrap_or_else(|_| DEFAULT_TARGET.into()),
            )),
            Ok(other) => panic!("DATA_AVALANCHE_E2E_SOURCE={other}: postgres or mysql"),
        }
    }

    pub fn is_postgres(self) -> bool {
        matches!(self, Self::Postgres { .. })
    }

    /// The server's compose service: `postgres-<major>` on `554<major>`, a MySQL target's own; the
    /// chaos run restarts it (`tests/load`).
    #[allow(dead_code)]
    pub fn service(self) -> String {
        match self {
            Self::Postgres { port } => format!("postgres-{}", port - 55400),
            Self::Mysql(t) => t.service.to_owned(),
        }
    }

    /// The server's container: `postgres-<major>` on `554<major>`, a MySQL target's service.
    pub fn container(self) -> String {
        match self {
            Self::Postgres { port } => format!("data-avalanche-test-postgres-{}-1", port - 55400),
            Self::Mysql(t) => format!("data-avalanche-test-{}-1", t.service),
        }
    }
}

/// Skips the test, with a line saying so, unless the suite runs against PostgreSQL.
#[macro_export]
macro_rules! postgres_only {
    () => {
        if !$crate::source::Source::from_env().is_postgres() {
            eprintln!("skipped: a PostgreSQL scenario");
            return;
        }
    };
}

/// Skips the test, with a line saying so, unless the suite runs against MySQL or MariaDB; else
/// the target.
#[macro_export]
macro_rules! mysql_only {
    () => {
        match $crate::source::Source::from_env() {
            $crate::source::Source::Mysql(t) => t,
            $crate::source::Source::Postgres { .. } => {
                eprintln!("skipped: a MySQL scenario");
                return;
            }
        }
    };
}

/// An admin connection to the source: PostgreSQL's `avalanche` database, or MySQL's server as
/// `root`.
pub enum Db {
    Pg(tokio_postgres::Client),
    Mysql(Mutex<mysql_async::Conn>),
}

impl Db {
    pub async fn connect(source: Source) -> Self {
        Self::try_connect(source)
            .await
            .unwrap_or_else(|e| panic!("connect to the test source: {e}"))
    }

    /// [`Self::connect`], its failure returned: a source that is restarting.
    pub async fn try_connect(source: Source) -> Result<Self, String> {
        match source {
            Source::Postgres { port } => {
                let dsn = format!(
                    "host=127.0.0.1 port={port} user=avalanche password=avalanche dbname=avalanche"
                );
                let (client, conn) = tokio_postgres::connect(&dsn, NoTls)
                    .await
                    .map_err(|e| e.to_string())?;
                tokio::spawn(conn);
                Ok(Self::Pg(client))
            }
            Source::Mysql(t) => {
                let opts = mysql_async::OptsBuilder::default()
                    .ip_or_hostname("127.0.0.1")
                    .tcp_port(t.port)
                    .user(Some("root"))
                    .pass(Some("avalanche"))
                    .prefer_socket(false);
                let conn = mysql_async::Conn::new(opts)
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(Self::Mysql(Mutex::new(conn)))
            }
        }
    }

    /// Runs `sql`, one or more statements.
    pub async fn exec(&self, sql: &str) -> Result<(), String> {
        match self {
            Self::Pg(c) => c.batch_execute(sql).await.map_err(|e| e.to_string()),
            Self::Mysql(c) => c
                .lock()
                .await
                .query_drop(sql)
                .await
                .map_err(|e| e.to_string()),
        }
    }

    /// The rows of one query, each cell as the server prints it (`None` for a NULL).
    pub async fn text(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
        match self {
            Self::Pg(c) => Ok(c
                .simple_query(sql)
                .await
                .map_err(|e| e.to_string())?
                .into_iter()
                .filter_map(|m| match m {
                    SimpleQueryMessage::Row(r) => {
                        Some((0..r.len()).map(|i| r.get(i).map(str::to_owned)).collect())
                    }
                    _ => None,
                })
                .collect()),
            Self::Mysql(c) => {
                let rows: Vec<mysql_async::Row> =
                    c.lock().await.query(sql).await.map_err(|e| e.to_string())?;
                Ok(rows
                    .into_iter()
                    .map(|r| {
                        r.unwrap()
                            .into_iter()
                            .map(|v| match v {
                                mysql_async::Value::NULL => None,
                                mysql_async::Value::Bytes(b) => {
                                    Some(String::from_utf8_lossy(&b).into_owned())
                                }
                                // The text protocol sends every value as bytes.
                                other => Some(other.as_sql(true)),
                            })
                            .collect()
                    })
                    .collect())
            }
        }
    }

    /// Whether `sql` returns a row.
    pub async fn any(&self, sql: &str) -> bool {
        !self.text(sql).await.expect("the source reads").is_empty()
    }

    /// The PostgreSQL client, for a PostgreSQL scenario.
    ///
    /// # Panics
    /// On MySQL.
    pub fn pg(&self) -> &tokio_postgres::Client {
        match self {
            Self::Pg(c) => c,
            Self::Mysql(_) => panic!("a PostgreSQL scenario on MySQL"),
        }
    }
}
