//! `reference/supported-versions.md`: every server the test setup runs, how often a run covers it,
//! and the floors the start refuses below. The images come from `test-infra/compose.yaml`, the
//! cadence from the workflows (read as text, from the repository's root), the floors from the
//! constants in the source crates, so the page can't claim a version or a cadence the repository
//! doesn't run (D-M21f.1).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use data_avalanche_source_mysql::Flavour;
use data_avalanche_source_pg::MIN_SERVER_VERSION;
use serde::Deserialize;

use crate::{cell, header, repo_root};

#[derive(Debug, Deserialize)]
struct Compose {
    services: BTreeMap<String, Service>,
}

#[derive(Debug, Deserialize)]
struct Service {
    image: Option<String>,
    #[serde(default)]
    profiles: Vec<String>,
    build: Option<Build>,
}

#[derive(Debug, Deserialize)]
struct Build {
    #[serde(default)]
    args: BTreeMap<String, String>,
}

/// One compose service: its name, image, profiles and the build args of an image built here.
#[derive(Debug, Clone)]
struct Svc {
    name: String,
    image: String,
    profiles: Vec<String>,
    build_args: BTreeMap<String, String>,
}

fn services(text: &str) -> Vec<Svc> {
    let compose: Compose = serde_saphyr::from_str(text).expect("compose.yaml parses");
    compose
        .services
        .into_iter()
        .filter_map(|(name, s)| {
            Some(Svc {
                name,
                image: s.image?,
                profiles: s.profiles,
                build_args: s.build.map(|b| b.args).unwrap_or_default(),
            })
        })
        .collect()
}

/// How often a run covers a service.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Cadence {
    EveryChange,
    Weekly,
}

impl Cadence {
    fn text(self) -> &'static str {
        match self {
            Self::EveryChange => "every change",
            Self::Weekly => "weekly",
        }
    }
}

/// The workflows' text, with comment lines dropped (a comment naming a service runs nothing).
struct Workflows {
    ci: String,
    weekly: String,
    cloud: String,
}

fn code_lines(text: &str) -> String {
    text.lines()
        .filter(|l| !l.trim_start().starts_with('#'))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Whether `text` holds `name` as a whole token (a service name's neighbours are never letters,
/// digits, `-` or `_`: `mysql-97` is not in `mysql-97-nogtid`).
fn names(text: &str, name: &str) -> bool {
    let token = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
    text.match_indices(name).any(|(at, _)| {
        let before = text[..at].chars().next_back();
        let after = text[at + name.len()..].chars().next();
        !before.is_some_and(token) && !after.is_some_and(token)
    })
}

/// The entries of the first `key: [a, b, c]` list in `text`.
fn list(text: &str, key: &str) -> Vec<String> {
    let prefix = format!("{key}: [");
    text.lines()
        .find_map(|l| {
            l.trim()
                .strip_prefix(&prefix)?
                .split_once(']')
                .map(|(l, _)| l)
        })
        .map(|l| l.split(',').map(|v| v.trim().to_owned()).collect())
        .unwrap_or_default()
}

impl Workflows {
    fn read() -> Self {
        let read = |f: &str| {
            let path = repo_root().join(".github/workflows").join(f);
            code_lines(&std::fs::read_to_string(&path).unwrap_or_else(|e| {
                panic!("{}: {e}", path.display());
            }))
        };
        Self {
            ci: read("ci.yml"),
            weekly: read("weekly.yml"),
            cloud: read("cloud.yml"),
        }
    }

    /// A service's cadence: `ci.yml` covers it when it names the service, or when the service
    /// has no profile and `ci.yml` runs `test-infra/up.sh` (which starts the default profile);
    /// `weekly.yml` covers it when it names the service, or when its PostgreSQL matrix's
    /// `version` list has the service's version. Neither: `None`.
    fn cadence(&self, name: &str, profiles: &[String]) -> Option<Cadence> {
        let up = profiles.is_empty() && names(&self.ci, "test-infra/up.sh");
        if up || names(&self.ci, name) {
            return Some(Cadence::EveryChange);
        }
        let matrix = name
            .strip_prefix("postgres-")
            .is_some_and(|v| list(&self.weekly, "version").iter().any(|n| n == v));
        (matrix || names(&self.weekly, name)).then_some(Cadence::Weekly)
    }
}

/// The jobs of a workflow's text (its `jobs:` entries, two spaces in), each with its lines.
fn jobs(text: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut inside = false;
    let lines = text
        .lines()
        .filter(|l| !l.trim().is_empty() && !l.trim_start().starts_with('#'));
    for line in lines {
        if !line.starts_with(' ') {
            inside = line.trim_end() == "jobs:";
            continue;
        }
        if !inside {
            continue;
        }
        let entry = !line.starts_with("   ") && line.trim_end().ends_with(':');
        match out.last_mut() {
            Some(job) if !entry => {
                job.push('\n');
                job.push_str(line);
            }
            _ => out.push(line.to_owned()),
        }
    }
    out
}

/// What a job runs of the MySQL source, told by its command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Suite {
    /// The source's own tests (`-p data-avalanche-source-mysql`).
    Source,
    /// The end-to-end suite (`--test e2e`).
    EndToEnd,
}

impl Suite {
    fn command(self) -> &'static str {
        match self {
            Self::Source => "-p data-avalanche-source-mysql",
            Self::EndToEnd => "--test e2e",
        }
    }
}

/// The MySQL source's modes beyond a server's default (GTIDs), by the suffix of a test target's
/// name (`DATA_AVALANCHE_MYSQL`). A target is a compose service, or a service's name with
/// `-binlog` (the same server, read by file and position).
const MODES: &[(&str, &str)] = &[
    ("-nogtid", "without GTIDs"),
    ("-binlog", "in file and position mode"),
    ("-innodb", "with its InnoDB-based binlog (GTIDs only)"),
];

/// The `mysql-<n>…` and `mariadb-<n>…` tokens of `text`: the MySQL source's targets and the
/// services the workflows name.
fn mysql_targets(text: &str) -> BTreeSet<String> {
    text.split(|c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '_'))
        .filter(|t| {
            t.strip_prefix("mysql-")
                .or_else(|| t.strip_prefix("mariadb-"))
                .is_some_and(|v| v.starts_with(|c: char| c.is_ascii_digit()))
        })
        .map(str::to_owned)
        .collect()
}

/// One mode of a server: the target, the server's product and version, and the mode's text.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Mode {
    target: String,
    product: &'static str,
    version: String,
    mode: &'static str,
}

/// The MySQL source's modes the compose file and the workflows name: every target with a
/// [`MODES`] suffix, on the service it runs against.
///
/// # Panics
/// When a target names no compose service, by itself or less its suffix: the page couldn't say
/// what it runs.
fn modes(all: &[Svc], wf: &Workflows) -> Vec<Mode> {
    let named = [&wf.ci, &wf.weekly]
        .into_iter()
        .flat_map(|t| mysql_targets(t))
        .chain(all.iter().map(|s| s.name.clone()))
        .filter(|t| t.starts_with("mysql-") || t.starts_with("mariadb-"));
    let mut out: Vec<Mode> = Vec::new();
    for target in named.collect::<BTreeSet<_>>() {
        let service = |name: &str| all.iter().find(|s| s.name == name);
        let Some((suffix, mode)) = MODES.iter().find(|(s, _)| target.ends_with(s)) else {
            assert!(
                service(&target).is_some(),
                "{target}: a MySQL target that is no compose service and has no known mode"
            );
            continue;
        };
        let s = service(&target)
            .or_else(|| service(&target[..target.len() - suffix.len()]))
            .unwrap_or_else(|| panic!("{target}: no compose service runs it"));
        out.push(Mode {
            target,
            product: product(&s.image),
            version: tag(&s.image).to_owned(),
            mode,
        });
    }
    let order = |p: &str| ["MySQL", "MariaDB"].iter().position(|x| *x == p);
    out.sort_by(|a, b| {
        (order(a.product), std::cmp::Reverse(key(&a.version)), a.mode).cmp(&(
            order(b.product),
            std::cmp::Reverse(key(&b.version)),
            b.mode,
        ))
    });
    out
}

impl Workflows {
    /// How often `suite` runs on `target`: a `ci.yml` job that runs the suite and names the
    /// target, or else a `weekly.yml` one.
    fn suite_cadence(&self, target: &str, suite: Suite) -> Option<Cadence> {
        let runs = |text: &str| {
            jobs(text)
                .iter()
                .any(|j| j.contains(suite.command()) && names(j, target))
        };
        if runs(&self.ci) {
            Some(Cadence::EveryChange)
        } else if runs(&self.weekly) {
            Some(Cadence::Weekly)
        } else {
            None
        }
    }
}

fn modes_table(out: &mut String, all: &[Svc], wf: &Workflows) {
    out.push_str(
        "Beside each server's default mode (GTIDs), the MySQL source is tested in these modes, \
         its own tests and the end-to-end suite each on its cadence:\n\n\
         | Server and mode | Source tests | End-to-end |\n|---|---|---|\n",
    );
    for m in modes(all, wf) {
        let tested = |suite| {
            wf.suite_cadence(&m.target, suite)
                .map_or("not in a run", Cadence::text)
        };
        let _ = writeln!(
            out,
            "| {} {} {} | {} | {} |",
            m.product,
            m.version,
            m.mode,
            tested(Suite::Source),
            tested(Suite::EndToEnd)
        );
    }
    out.push('\n');
}

/// The tag of an image reference.
fn tag(image: &str) -> &str {
    image.rsplit_once(':').map_or(image, |(_, t)| t)
}

/// A version's parts, to sort newest first.
fn key(version: &str) -> Vec<u64> {
    version
        .trim_start_matches('v')
        .split(|c: char| !c.is_ascii_digit())
        .filter_map(|p| p.parse().ok())
        .collect()
}

/// What a server is, from its image.
fn product(image: &str) -> &'static str {
    let repo = image.rsplit_once(':').map_or(image, |(r, _)| r);
    match repo {
        "postgres" => "PostgreSQL",
        "mysql" => "MySQL",
        "mariadb" => "MariaDB",
        "apache/kafka" => "Apache Kafka (the broker)",
        "confluentinc/cp-schema-registry" => "Confluent Schema Registry",
        "data-avalanche-test-connect" => "Debezium Connect",
        "rustfs/rustfs" => "RustFS (an S3 store)",
        "mcr.microsoft.com/azure-storage/azurite" => "Azurite (an Azure Blob emulator)",
        "rancher/k3s" => "k3s (Kubernetes)",
        _ => "",
    }
}

/// One row of a table: the product with its version, and the best cadence of its services.
struct Row {
    product: &'static str,
    version: String,
    note: String,
    cadence: Option<Cadence>,
}

fn rows(all: &[Svc], wf: &Workflows, products: &[&str]) -> Vec<Row> {
    let mut by: BTreeMap<(usize, std::cmp::Reverse<Vec<u64>>, String), Row> = BTreeMap::new();
    for s in all {
        let p = product(&s.image);
        let Some(order) = products.iter().position(|x| *x == p) else {
            continue;
        };
        let version = tag(&s.image).to_owned();
        let note = match s.build_args.get("CONFLUENT") {
            Some(base) => format!(", on the Confluent Platform {base} base image"),
            None => String::new(),
        };
        let cadence = wf.cadence(&s.name, &s.profiles);
        let row = by
            .entry((order, std::cmp::Reverse(key(&version)), version.clone()))
            .or_insert(Row {
                product: p,
                version,
                note,
                cadence: None,
            });
        row.cadence = row.cadence.into_iter().chain(cadence).min();
    }
    by.into_values().collect()
}

fn table(out: &mut String, rows: &[Row]) {
    out.push_str("| Server | Tested |\n|---|---|\n");
    for r in rows {
        let tested = r.cadence.map_or("not in a run", Cadence::text);
        let _ = writeln!(
            out,
            "| {} | {tested} |",
            cell(&format!("{} {}{}", r.product, r.version, r.note))
        );
    }
    out.push('\n');
}

/// The floors, in the sentence the page uses; `configuration/sources.md` repeats it (a test
/// checks).
fn floors() -> String {
    let (mysql_major, mysql_minor) = Flavour::Mysql.minimum();
    let (maria_major, maria_minor) = Flavour::Mariadb.minimum();
    format!(
        "PostgreSQL older than {}, MySQL older than {mysql_major}.{mysql_minor} and MariaDB \
         older than {maria_major}.{maria_minor}",
        MIN_SERVER_VERSION / 10_000
    )
}

pub(crate) fn page() -> String {
    let root = repo_root();
    let compose = std::fs::read_to_string(root.join("test-infra/compose.yaml"))
        .expect("test-infra/compose.yaml");
    page_from(&services(&compose), &Workflows::read())
}

fn page_from(all: &[Svc], wf: &Workflows) -> String {
    let mut out = header(
        "Supported versions",
        "The servers the test setup runs, how often, and the versions below which a pipeline refuses to start.",
        7,
        "`test-infra/compose.yaml`, the CI workflows and the source crates' version floors",
    );
    out.push_str(
        "Each version below runs in the repository's tests, from the images of `test-infra/compose.yaml`. \
         \"Every change\" is the pull-request workflow (`ci.yml`); \"weekly\" is `weekly.yml` or `cloud.yml`, \
         which run on a schedule.\n\n",
    );

    out.push_str("## Sources\n\n");
    table(
        &mut out,
        &rows(all, wf, &["PostgreSQL", "MySQL", "MariaDB"]),
    );
    modes_table(&mut out, all, wf);

    out.push_str("## Kafka\n\n");
    table(
        &mut out,
        &rows(
            all,
            wf,
            &[
                "Apache Kafka (the broker)",
                "Confluent Schema Registry",
                "Debezium Connect",
            ],
        ),
    );

    out.push_str("## Storage\n\n");
    let stores = list(&wf.cloud, "store");
    let gcs_every_change = names(&wf.ci, "DATA_AVALANCHE_E2E_STORE: gcs");
    let real = |store: &str, label: &str| {
        let weekly = stores.iter().any(|s| s == store);
        let tested = match (store == "gcs" && gcs_every_change, weekly) {
            (true, true) => "every change (not from forks, which have no credentials), and weekly",
            (true, false) => "every change (not from forks, which have no credentials)",
            (false, true) => "weekly",
            (false, false) => "not in a run",
        };
        format!("| {label} (a real bucket) | {tested} |\n")
    };
    out.push_str("| Store | Tested |\n|---|---|\n");
    for r in rows(
        all,
        wf,
        &["RustFS (an S3 store)", "Azurite (an Azure Blob emulator)"],
    ) {
        let tested = r.cadence.map_or("not in a run", Cadence::text);
        let _ = writeln!(out, "| {} {} | {tested} |", cell(r.product), r.version);
    }
    out.push_str(&real("s3", "Amazon S3"));
    out.push_str(&real("gcs", "Google Cloud Storage"));
    out.push_str(&real("azure", "Azure Blob Storage"));
    out.push('\n');

    out.push_str("## Kubernetes\n\n");
    table(&mut out, &rows(all, wf, &["k3s (Kubernetes)"]));

    out.push_str("## Floors\n\n");
    let _ = writeln!(
        out,
        "The start refuses {}. A version not listed above may run: only a version below these floors is refused.",
        floors()
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wf() -> Workflows {
        Workflows::read()
    }

    fn services_of() -> Vec<Svc> {
        let text = std::fs::read_to_string(repo_root().join("test-infra/compose.yaml")).unwrap();
        services(&text)
    }

    fn cadence(name: &str) -> Option<Cadence> {
        let s = services_of()
            .into_iter()
            .find(|s| s.name == name)
            .unwrap_or_else(|| panic!("{name} is a compose service"));
        wf().cadence(&s.name, &s.profiles)
    }

    #[test]
    fn a_comment_between_jobs_is_not_the_job_above() {
        let text = "jobs:\n  a:\n    run: x\n    # about mysql-97-nogtid\n  # mysql-97-nogtid\n  b:\n    run: y\n";
        let j = jobs(text);
        assert_eq!(j.len(), 2);
        assert!(!j[0].contains("mysql-97-nogtid"), "{j:?}");
    }

    #[test]
    fn cadences_follow_the_workflows() {
        for n in ["postgres-19", "mysql-97", "mariadb-123", "kafka"] {
            assert_eq!(cadence(n), Some(Cadence::EveryChange), "{n}");
        }
        for n in ["postgres-15", "mysql-84", "mariadb-1011"] {
            assert_eq!(cadence(n), Some(Cadence::Weekly), "{n}");
        }
        // A service neither workflow names, with a profile `up.sh` doesn't start.
        let ghost = Svc {
            name: "postgres-99".into(),
            image: "postgres:99".into(),
            profiles: vec!["matrix".into()],
            build_args: BTreeMap::new(),
        };
        assert_eq!(wf().cadence(&ghost.name, &ghost.profiles), None);
        let mut all = services_of();
        all.push(ghost);
        let page = page_from(&all, &wf());
        assert!(page.contains("PostgreSQL 99 | not in a run"), "{page}");
    }

    #[test]
    fn floors_come_from_the_code() {
        let page = page();
        assert!(
            page.contains(
                "PostgreSQL older than 14, MySQL older than 8.4 and MariaDB older than 10.11"
            ),
            "{page}"
        );
    }

    #[test]
    fn every_listed_image_appears_with_its_tag() {
        let page = page();
        for s in services_of() {
            if product(&s.image).is_empty() {
                continue;
            }
            let version = tag(&s.image);
            assert!(
                page.contains(&format!(
                    "{} {version}",
                    product(&s.image).replace('|', "\\|")
                )),
                "{}",
                s.name
            );
        }
        assert!(page.contains("on the Confluent Platform 8.4.1 base image"));
    }

    #[test]
    fn modes_follow_the_workflows() {
        let page = page();
        for row in [
            "| MySQL 9.7 without GTIDs | every change | every change |",
            "| MySQL 8.4 without GTIDs | weekly | weekly |",
            "| MariaDB 12.3 in file and position mode | every change | weekly |",
            "| MariaDB 12.3 with its InnoDB-based binlog (GTIDs only) | every change | weekly |",
            "| MariaDB 11.8 in file and position mode | weekly | not in a run |",
        ] {
            assert!(page.contains(row), "{row}\n{page}");
        }
        // A mode's service that no workflow names.
        let ghost = Svc {
            name: "mysql-99-nogtid".into(),
            image: "mysql:9.9".into(),
            profiles: vec!["matrix".into()],
            build_args: BTreeMap::new(),
        };
        let mut all = services_of();
        all.push(ghost);
        let page = page_from(&all, &wf());
        assert!(
            page.contains("| MySQL 9.9 without GTIDs | not in a run | not in a run |"),
            "{page}"
        );
    }

    #[test]
    #[should_panic(expected = "no compose service runs it")]
    fn a_mode_without_its_server_fails() {
        let wf = Workflows {
            ci: "jobs:\n  t:\n    run: DATA_AVALANCHE_MYSQL=mysql-98-binlog cargo test -p data-avalanche-source-mysql".into(),
            weekly: String::new(),
            cloud: String::new(),
        };
        let _ = modes(&services_of(), &wf);
    }

    #[test]
    #[should_panic(expected = "no known mode")]
    fn a_target_of_an_unknown_mode_fails() {
        let wf = Workflows {
            ci: "jobs:\n  t:\n    run: DATA_AVALANCHE_MYSQL=mysql-97-semisync cargo test".into(),
            weekly: String::new(),
            cloud: String::new(),
        };
        let _ = modes(&services_of(), &wf);
    }

    /// The hand-written pages that state versions say what the generated page does: README's
    /// sources and `configuration/sources.md`'s PostgreSQL range and floors.
    #[test]
    fn the_hand_written_versions_match() {
        let all = services_of();
        let tested = |p: &str| -> Vec<String> {
            let mut v: Vec<String> = rows(&all, &wf(), &[p])
                .into_iter()
                .filter(|r| r.cadence.is_some())
                .map(|r| r.version)
                .collect();
            v.sort_by_key(|v| key(v));
            v
        };
        let range = |p: &str, dash: &str| {
            let v = tested(p);
            format!("{p} {}{dash}{}", v[0], v[v.len() - 1])
        };
        let mysql = tested("MySQL").join(" and ");
        // The text with its line breaks as spaces: a sentence may wrap anywhere.
        let read = |path: &str| {
            let text = std::fs::read_to_string(repo_root().join(path)).unwrap();
            text.split_whitespace().collect::<Vec<_>>().join(" ")
        };
        let readme = read("README.md");
        for want in [
            range("PostgreSQL", "–"),
            format!("MySQL {mysql} LTS"),
            range("MariaDB", "–"),
        ] {
            assert!(readme.contains(&want), "README.md doesn't say {want:?}");
        }
        let sources = read("docs/src/content/docs/configuration/sources.md");
        for want in [
            format!("Tested on {}.", range("PostgreSQL", " to ")),
            format!("The start refuses {}.", floors()),
        ] {
            assert!(sources.contains(&want), "sources.md doesn't say {want:?}");
        }
    }

    #[test]
    fn the_cloud_stores_follow_the_workflows() {
        let page = page();
        assert!(
            page.contains("| Google Cloud Storage (a real bucket) | every change (not from forks, which have no credentials), and weekly |")
        );
        assert!(page.contains("| Amazon S3 (a real bucket) | weekly |"));
        assert!(page.contains("| Azure Blob Storage (a real bucket) | weekly |"));
    }
}
