//! The server behind the source: MySQL or MariaDB, its version, and the start checks on its
//! settings and the user's privileges (config §11.2, the MySQL rows; P-8 versions). The checks
//! are pure functions over what the server reported, so every refusal is unit-tested.

use data_avalanche_config::ReplicationType;
use data_avalanche_core::{SourceEngine, SourceOrigin, TableRef};

/// The binlog dialect: GTIDs, status statements, row events and types differ (S-MY10).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flavour {
    Mysql,
    Mariadb,
}

impl Flavour {
    /// From `VERSION()`: MariaDB's carries `-MariaDB` (S-MY10a).
    pub fn of(version: &str) -> Self {
        if version.contains("MariaDB") {
            Self::Mariadb
        } else {
            Self::Mysql
        }
    }

    /// The oldest supported release (P-8): MySQL 8.4 LTS, MariaDB 10.11 LTS.
    pub fn minimum(self) -> (u16, u16) {
        match self {
            Self::Mysql => (8, 4),
            Self::Mariadb => (10, 11),
        }
    }

    /// The statement that reads the binlog write position: MySQL 8.4 accepts only `SHOW BINARY
    /// LOG STATUS`, MariaDB 10.11 and 11.4 only `SHOW BINLOG STATUS` (S-MY10a).
    pub fn status_statement(self) -> &'static str {
        match self {
            Self::Mysql => "SHOW BINARY LOG STATUS",
            Self::Mariadb => "SHOW BINLOG STATUS",
        }
    }

    /// The privilege that statement needs, as the server names it.
    pub fn status_privilege(self) -> &'static str {
        match self {
            Self::Mysql => "REPLICATION CLIENT",
            Self::Mariadb => "BINLOG MONITOR (or REPLICATION CLIENT)",
        }
    }

    /// The setting that has a replica log what it applies: MariaDB 10.11–11.8 has only the old
    /// name (measured).
    pub fn replica_updates(self) -> &'static str {
        match self {
            Self::Mysql => "log_replica_updates",
            Self::Mariadb => "log_slave_updates",
        }
    }

    /// The statement that lists the servers this one replicates from, one row each.
    pub fn replica_statement(self) -> &'static str {
        match self {
            Self::Mysql => "SHOW REPLICA STATUS",
            Self::Mariadb => "SHOW ALL REPLICAS STATUS",
        }
    }

    /// The privilege that statement needs, as the server names it (measured: MySQL 8.4 takes
    /// REPLICATION CLIENT, MariaDB 10.11–11.8 SLAVE MONITOR).
    pub fn replica_privilege(self) -> &'static str {
        match self {
            Self::Mysql => "REPLICATION CLIENT",
            Self::Mariadb => "SLAVE MONITOR (REPLICA MONITOR)",
        }
    }
}

/// How the server compares table and database names (`lower_case_table_names`): as written
/// under 0, without case under 1 and 2.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Fold {
    pub fold: bool,
}

impl Fold {
    /// From `@@lower_case_table_names`.
    pub fn of(lower_case_table_names: i64) -> Self {
        Self {
            fold: lower_case_table_names != 0,
        }
    }

    /// Whether `a` and `b` name one table or database.
    pub fn eq(self, a: &str, b: &str) -> bool {
        match self.fold {
            true => a == b || a.to_lowercase() == b.to_lowercase(),
            false => a == b,
        }
    }

    /// Whether `a` and `b` are one table.
    pub fn same(self, a: &TableRef, b: &TableRef) -> bool {
        self.eq(&a.schema, &b.schema) && self.eq(&a.name, &b.name)
    }

    /// `t` as the server compares it: lower case when folding.
    pub fn key(self, t: &TableRef) -> TableRef {
        match self.fold {
            true => TableRef::new(t.schema.to_lowercase(), t.name.to_lowercase()),
            false => t.clone(),
        }
    }
}

impl std::fmt::Display for Flavour {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Mysql => "MySQL",
            Self::Mariadb => "MariaDB",
        })
    }
}

/// `major.minor` from a `VERSION()` string (`8.4.6`, `11.8.3-MariaDB-ubu2404-log`).
pub fn version_of(version: &str) -> Option<(u16, u16)> {
    let mut parts = version.split(['.', '-']);
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    Some((major, minor))
}

/// The server settings the start checks read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    /// `VERSION()`.
    pub version: String,
    pub log_bin: bool,
    pub binlog_format: String,
    pub binlog_row_image: String,
    /// `None` on a server without the variable.
    pub binlog_row_metadata: Option<String>,
    /// MySQL `@@gtid_mode`; `None` on MariaDB, whose GTIDs are always on.
    pub gtid_mode: Option<String>,
    /// MariaDB's `binlog_storage_engine` (12.3+): `innodb` for the InnoDB-based binlog, empty for
    /// the file binlog; `None` on MySQL and on MariaDB before 12.3.
    pub binlog_storage_engine: Option<String>,
}

/// MariaDB's `binlog_storage_engine`, read from the variables table so that a server without it
/// (before 12.3) gives NULL instead of an error.
pub(crate) const MARIADB_BINLOG_ENGINE: &str = "(SELECT VARIABLE_VALUE FROM \
     information_schema.GLOBAL_VARIABLES WHERE VARIABLE_NAME = 'BINLOG_STORAGE_ENGINE')";

/// The server writes MariaDB's InnoDB-based binlog, which has GTID positions only.
pub(crate) fn innodb_binlog(binlog_storage_engine: Option<&str>) -> bool {
    binlog_storage_engine.is_some_and(|e| e.eq_ignore_ascii_case("innodb"))
}

/// The pipeline-level checks on `settings` (config §11.2): `Err` refuses the pipeline, the `Ok`
/// warnings let it start.
pub(crate) fn check_settings(
    flavour: Flavour,
    replication: ReplicationType,
    s: &Settings,
) -> Result<Vec<String>, String> {
    let (major, minor) = version_of(&s.version)
        .ok_or_else(|| format!("can't read the server version from {:?}", s.version))?;
    let (min_major, min_minor) = flavour.minimum();
    if (major, minor) < (min_major, min_minor) {
        return Err(format!(
            "{flavour} {}: the source needs {flavour} {min_major}.{min_minor} or newer",
            s.version
        ));
    }
    if !s.log_bin {
        return Err("the binary log is off (log_bin); the source reads the binlog".into());
    }
    if !s.binlog_format.eq_ignore_ascii_case("ROW") {
        return Err(format!(
            "binlog_format is {}; the source needs binlog_format = ROW",
            s.binlog_format
        ));
    }
    if !s.binlog_row_image.eq_ignore_ascii_case("FULL") {
        return Err(format!(
            "binlog_row_image is {}; the source needs binlog_row_image = FULL",
            s.binlog_row_image
        ));
    }
    if let (ReplicationType::Gtid, Some(mode)) = (replication, &s.gtid_mode)
        && !mode.eq_ignore_ascii_case("ON")
    {
        return Err(format!(
            "gtid_mode is {mode}; replication_type: gtid needs gtid_mode = ON (or use replication_type: binlog)"
        ));
    }
    if replication == ReplicationType::Binlog && innodb_binlog(s.binlog_storage_engine.as_deref()) {
        return Err(
            "binlog_storage_engine is innodb, which has no file positions; \
             replication_type: binlog needs a file-based binlog (or use replication_type: gtid)"
                .into(),
        );
    }
    match &s.binlog_row_metadata {
        Some(m) if m.eq_ignore_ascii_case("FULL") => Ok(vec![]),
        other => Err(format!(
            "binlog_row_metadata is {}; the source needs binlog_row_metadata = FULL (SET GLOBAL \
             binlog_row_metadata = FULL)",
            other.as_deref().unwrap_or("not available")
        )),
    }
}

/// What the server reports about which changes reach its binlog (config §11.2).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct Coverage {
    /// The status statement's `Binlog_Do_DB` and `Binlog_Ignore_DB`: comma-separated, empty for
    /// none.
    pub(crate) do_db: String,
    pub(crate) ignore_db: String,
    /// `log_replica_updates` (MariaDB `log_slave_updates`) is on.
    pub(crate) replica_updates: bool,
    /// Whether the server replicates from another; `None` when the user can't read it.
    pub(crate) replica: Option<bool>,
    /// A Galera node (`wsrep_on`): it applies the other nodes' writesets without a replica
    /// connection, so `replica` doesn't show it (DA-SRC-24).
    pub(crate) galera: bool,
}

/// Whether the source database's changes reach the binlog (config §11.2): `Err` refuses the
/// pipeline under any binlog filter, or when the server replicates from another without logging
/// what it applies; `Ok(Some)` warns when the user can't read whether it replicates. A filter
/// that lets the source database through still leaves out its DDL and `TRUNCATE` issued from
/// another default database: the server filters a statement by the session's database, not by
/// its tables'.
pub(crate) fn check_coverage(flavour: Flavour, c: &Coverage) -> Result<Option<String>, String> {
    for (setting, list) in [
        ("binlog_do_db", &c.do_db),
        ("binlog_ignore_db", &c.ignore_db),
    ] {
        if !list.trim().is_empty() {
            return Err(format!(
                "{setting} is {list}: the server filters a DDL or TRUNCATE statement by the \
                 session's default database, so one on the source's tables issued from another \
                 database can be missing from the binlog; remove the binlog filter"
            ));
        }
    }
    let setting = flavour.replica_updates();
    if c.galera && !c.replica_updates {
        return Err(format!(
            "this server is a Galera node (wsrep_on = ON) and doesn't log the writesets it \
             applies from the other nodes ({setting} = OFF): the binlog lacks their changes; set \
             {setting} = ON"
        ));
    }
    match (c.replica_updates, c.replica) {
        (true, _) | (false, Some(false)) => Ok(None),
        (false, Some(true)) => Err(format!(
            "this server replicates from another and doesn't log what it applies ({setting} = \
             OFF): the binlog lacks the replicated changes; set {setting} = ON"
        )),
        (false, None) => Ok(Some(format!(
            "{setting} is OFF, and the user can't read whether this server replicates from \
             another ({}; grant {}): if it does, the binlog lacks the replicated changes",
            flavour.replica_statement(),
            flavour.replica_privilege()
        ))),
    }
}

/// True when `SHOW GRANTS` lines give `REPLICATION SLAVE` on `*.*` (directly or through `ALL
/// PRIVILEGES`). MariaDB 10.5+ still prints the privilege under that name; its separate
/// `REPLICATION SLAVE ADMIN` doesn't allow a binlog dump, so names are compared whole.
pub fn grants_replication(grants: &[String]) -> bool {
    grants.iter().any(|g| {
        let g = g.to_ascii_uppercase();
        let Some((privileges, on)) = g
            .strip_prefix("GRANT ")
            .and_then(|rest| rest.split_once(" ON "))
        else {
            return false;
        };
        on.starts_with("*.* ")
            && privileges
                .split(',')
                .map(str::trim)
                .any(|p| p == "ALL PRIVILEGES" || p == "ALL" || p == "REPLICATION SLAVE")
    })
}

/// The binlog files' base name (Debezium's `source.file` is `<base>.<index:06>`):
/// `@@log_bin_basename`'s file name when the server sets it, else the first file
/// `SHOW BINARY LOGS` lists without its index and extension (MariaDB's InnoDB binlog leaves
/// the setting NULL and names its files `binlog-000001.ibb`).
pub fn binlog_base(log_bin_basename: Option<&str>, first_file: Option<&str>) -> Option<String> {
    if let Some(name) = log_bin_basename
        .and_then(|p| p.rsplit('/').next())
        .filter(|n| !n.is_empty())
    {
        return Some(name.to_owned());
    }
    let file = first_file?;
    let stem = match file.rsplit_once('.') {
        Some((stem, ext)) if !ext.chars().all(|c| c.is_ascii_digit()) => stem,
        _ => file,
    };
    let base = stem.trim_end_matches(|c: char| c.is_ascii_digit());
    let base = base.strip_suffix(['.', '-']).unwrap_or(base);
    (!base.is_empty()).then(|| base.to_owned())
}

/// The server's origin, for a sink's envelope (Q-M20b-1).
pub fn origin(flavour: Flavour, server_id: u64, binlog_base: Option<String>) -> SourceOrigin {
    SourceOrigin {
        engine: match flavour {
            Flavour::Mysql => SourceEngine::Mysql,
            Flavour::Mariadb => SourceEngine::Mariadb,
        },
        server_id: Some(server_id),
        binlog_base,
        topics: None,
    }
}

/// True for a server error that refuses a statement for want of a privilege:
/// `ER_DBACCESS_DENIED_ERROR` (1044), `ER_TABLEACCESS_DENIED_ERROR` (1142),
/// `ER_SPECIFIC_ACCESS_DENIED_ERROR` (1227).
pub(crate) fn access_denied(code: u16) -> bool {
    matches!(code, 1044 | 1142 | 1227)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_binlog_base_is_the_setting_or_the_first_files_stem() {
        assert_eq!(
            binlog_base(Some("/var/lib/mysql/mysql-bin"), Some("other.000001")).as_deref(),
            Some("mysql-bin")
        );
        assert_eq!(
            binlog_base(None, Some("mariadb-bin.000070")).as_deref(),
            Some("mariadb-bin")
        );
        assert_eq!(
            binlog_base(None, Some("binlog-004477.ibb")).as_deref(),
            Some("binlog")
        );
        assert_eq!(
            binlog_base(Some(""), Some("binlog.000003")).as_deref(),
            Some("binlog")
        );
        assert_eq!(
            binlog_base(Some("/var/lib/mysql/mysql-bin"), None).as_deref(),
            Some("mysql-bin")
        );
        assert_eq!(
            binlog_base(Some("/var/lib/mysql/mariadb-bin"), Some("other.000001")).as_deref(),
            Some("mariadb-bin")
        );
        assert_eq!(
            binlog_base(Some(""), Some("mysql-bin.000003")).as_deref(),
            Some("mysql-bin")
        );
        assert_eq!(
            binlog_base(Some("/var/lib/mysql/"), Some("mysql-bin.000003")).as_deref(),
            Some("mysql-bin")
        );
        assert_eq!(binlog_base(Some("/var/lib/mysql/"), None), None);
        assert_eq!(binlog_base(None, None), None);
    }

    fn settings(version: &str) -> Settings {
        Settings {
            version: version.into(),
            log_bin: true,
            binlog_format: "ROW".into(),
            binlog_row_image: "FULL".into(),
            binlog_row_metadata: Some("FULL".into()),
            gtid_mode: Flavour::of(version)
                .eq(&Flavour::Mysql)
                .then(|| "ON".into()),
            binlog_storage_engine: None,
        }
    }

    /// MariaDB's InnoDB binlog has GTID positions only: file/position mode on it is refused at
    /// start, naming the setting and the mode that works; GTID mode starts. The file binlog of
    /// 12.3 (an empty engine) and older servers (no variable) take both modes.
    #[test]
    fn an_innodb_binlog_refuses_file_positions() {
        let (maria, gtid, binlog) = (
            Flavour::Mariadb,
            ReplicationType::Gtid,
            ReplicationType::Binlog,
        );
        let mut s = settings("12.3.4-MariaDB-ubu2404-log");
        s.binlog_storage_engine = Some("innodb".into());
        assert_eq!(
            check_settings(maria, binlog, &s),
            Err(
                "binlog_storage_engine is innodb, which has no file positions; \
                 replication_type: binlog needs a file-based binlog (or use \
                 replication_type: gtid)"
                    .into()
            )
        );
        assert_eq!(check_settings(maria, gtid, &s), Ok(vec![]));
        for engine in [Some(""), None] {
            s.binlog_storage_engine = engine.map(Into::into);
            assert_eq!(check_settings(maria, binlog, &s), Ok(vec![]), "{engine:?}");
        }
        assert!(innodb_binlog(Some("InnoDB")));
        assert!(!innodb_binlog(Some("")));
        assert!(!innodb_binlog(None));
    }

    #[test]
    fn the_flavour_and_version_come_from_the_version_string() {
        assert_eq!(Flavour::of("8.4.6"), Flavour::Mysql);
        assert_eq!(Flavour::of("11.8.3-MariaDB-ubu2404-log"), Flavour::Mariadb);
        assert_eq!(version_of("8.4.6"), Some((8, 4)));
        assert_eq!(version_of("10.11.14-MariaDB-log"), Some((10, 11)));
        assert_eq!(version_of("8"), None);
    }

    #[test]
    fn supported_servers_with_the_settings_pass() {
        for (v, f) in [
            ("8.4.6", Flavour::Mysql),
            ("9.4.0", Flavour::Mysql),
            ("10.11.14-MariaDB", Flavour::Mariadb),
            ("11.8.3-MariaDB-log", Flavour::Mariadb),
        ] {
            for r in [ReplicationType::Gtid, ReplicationType::Binlog] {
                assert_eq!(check_settings(f, r, &settings(v)), Ok(vec![]), "{v}");
            }
        }
    }

    #[test]
    fn old_servers_and_wrong_settings_refuse_the_pipeline() {
        let refused = |f, r, s: Settings, needle: &str| {
            let e = check_settings(f, r, &s).unwrap_err();
            assert!(e.contains(needle), "{e}");
        };
        let (my, maria, gtid, binlog) = (
            Flavour::Mysql,
            Flavour::Mariadb,
            ReplicationType::Gtid,
            ReplicationType::Binlog,
        );
        refused(my, gtid, settings("8.0.39"), "needs MySQL 8.4 or newer");
        refused(
            maria,
            gtid,
            settings("10.6.21-MariaDB"),
            "needs MariaDB 10.11",
        );
        let mut s = settings("8.4.6");
        s.log_bin = false;
        refused(my, binlog, s, "log_bin");
        let mut s = settings("8.4.6");
        s.binlog_format = "MIXED".into();
        refused(my, binlog, s, "binlog_format = ROW");
        let mut s = settings("11.8.3-MariaDB");
        s.binlog_row_image = "MINIMAL".into();
        refused(maria, gtid, s, "binlog_row_image = FULL");
        let mut s = settings("8.4.6");
        s.gtid_mode = Some("ON_PERMISSIVE".into());
        refused(my, gtid, s.clone(), "gtid_mode = ON");
        // File/position mode reads a server without GTIDs.
        assert_eq!(check_settings(my, binlog, &s), Ok(vec![]));
    }

    #[test]
    fn row_metadata_other_than_full_refuses_the_pipeline() {
        for (flavour, version, m) in [
            (Flavour::Mysql, "8.4.6", Some("MINIMAL")),
            (Flavour::Mariadb, "11.8.3-MariaDB", Some("NO_LOG")),
            (Flavour::Mysql, "8.4.6", None),
        ] {
            let mut s = settings(version);
            s.binlog_row_metadata = m.map(str::to_owned);
            let e = check_settings(flavour, ReplicationType::Gtid, &s).unwrap_err();
            assert!(
                e.starts_with(&format!(
                    "binlog_row_metadata is {}; the source needs binlog_row_metadata = FULL",
                    m.unwrap_or("not available")
                )) && e.contains("SET GLOBAL binlog_row_metadata = FULL"),
                "{e}"
            );
        }
    }

    #[test]
    fn the_binlog_must_carry_the_source_database() {
        let (my, maria) = (Flavour::Mysql, Flavour::Mariadb);
        let cover = |do_db: &str, ignore_db: &str, updates: bool, replica: Option<bool>| Coverage {
            do_db: do_db.into(),
            ignore_db: ignore_db.into(),
            replica_updates: updates,
            replica,
            galera: false,
        };
        let ok = cover("", "", true, None);
        assert_eq!(check_coverage(my, &ok), Ok(None));
        // Any binlog filter, even one that lets the source database through.
        let e = check_coverage(my, &cover("a, shop", "", true, None)).unwrap_err();
        assert!(
            e.starts_with("binlog_do_db is a, shop: the server filters"),
            "{e}"
        );
        let e = check_coverage(my, &cover("", "other", true, None)).unwrap_err();
        assert!(e.starts_with("binlog_ignore_db is other"), "{e}");
        // A replica that doesn't log what it applies.
        assert_eq!(
            check_coverage(maria, &cover("", "", false, Some(false))),
            Ok(None)
        );
        let e = check_coverage(maria, &cover("", "", false, Some(true))).unwrap_err();
        assert!(
            e.contains("replicates from another") && e.contains("log_slave_updates = OFF"),
            "{e}"
        );
        let e = check_coverage(my, &cover("", "", false, Some(true))).unwrap_err();
        assert!(e.contains("log_replica_updates = OFF"), "{e}");
        assert_eq!(
            check_coverage(my, &cover("", "", true, Some(true))),
            Ok(None)
        );
        // A Galera node is a replica of every other node, with no replica connection.
        let galera = |updates| Coverage {
            replica: Some(false),
            replica_updates: updates,
            galera: true,
            ..Coverage::default()
        };
        let e = check_coverage(maria, &galera(false)).unwrap_err();
        assert!(
            e.starts_with("this server is a Galera node (wsrep_on = ON)")
                && e.contains("set log_slave_updates = ON"),
            "{e}"
        );
        assert_eq!(check_coverage(maria, &galera(true)), Ok(None));
        // Unreadable: a warning naming the grant.
        let w = check_coverage(maria, &cover("", "", false, None))
            .unwrap()
            .unwrap();
        assert!(
            w.contains("SHOW ALL REPLICAS STATUS") && w.contains("grant SLAVE MONITOR"),
            "{w}"
        );
    }

    #[test]
    fn names_fold_under_lower_case_table_names() {
        let (exact, folded) = (Fold::of(0), Fold::of(2));
        let (a, b) = (
            TableRef::new("Shop", "Orders"),
            TableRef::new("shop", "orders"),
        );
        assert!(!exact.same(&a, &b) && folded.same(&a, &b));
        assert_eq!(folded.key(&a), b);
        assert_eq!(exact.key(&a), a);
        assert!(folded.eq("ÄB", "äb"));
    }

    #[test]
    fn replication_comes_from_a_global_grant() {
        let g = |lines: &[&str]| {
            grants_replication(&lines.iter().map(|l| l.to_string()).collect::<Vec<_>>())
        };
        assert!(g(&[
            "GRANT ALL PRIVILEGES ON *.* TO `root`@`%` WITH GRANT OPTION"
        ]));
        assert!(g(&[
            "GRANT USAGE ON *.* TO `u`@`%`",
            "GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `u`@`%`",
        ]));
        assert!(!g(&["GRANT SELECT, REPLICATION CLIENT ON *.* TO `u`@`%`"]));
        // MariaDB's REPLICATION SLAVE ADMIN is another privilege.
        assert!(!g(&["GRANT REPLICATION SLAVE ADMIN ON *.* TO `u`@`%`"]));
        assert!(g(&[
            "GRANT REPLICATION SLAVE ADMIN, REPLICATION SLAVE ON *.* TO `u`@`%`"
        ]));
        // A database grant can't hold it.
        assert!(!g(&["GRANT ALL PRIVILEGES ON `shop`.* TO `u`@`%`"]));
    }

    #[test]
    fn only_a_privilege_error_refuses_the_status_statement() {
        assert!(access_denied(1227));
        assert!(access_denied(1044));
        assert!(access_denied(1142));
        // A shutdown, a lock wait or a syntax error isn't a missing grant.
        assert!(!access_denied(1053));
        assert!(!access_denied(1205));
        assert!(!access_denied(1064));
    }
}
