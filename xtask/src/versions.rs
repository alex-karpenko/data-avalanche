//! `reference/supported-versions.md`: every server the test setup runs, how often a run covers it,
//! and the floors the start refuses below. The images come from `test-infra/compose.yaml`, the
//! cadence from the workflows (read as text, from the repository's root), the floors from the
//! constants in the source crates, so the page can't claim a version or a cadence the repository
//! doesn't run (D-M21f.1).

use std::collections::BTreeMap;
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

/// The floors, in the sentence the page and `sources.md` use.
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
    out.push_str(
        "On every change the MySQL source's tests also run on MySQL 9.7 without GTIDs and on \
         MariaDB 12.3 in file and position mode and with its InnoDB-based binlog (GTIDs only); \
         the full end-to-end run on the InnoDB-based binlog is weekly.\n\n",
    );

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
        let page = page_from(&[ghost], &wf());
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
    fn the_cloud_stores_follow_the_workflows() {
        let page = page();
        assert!(
            page.contains("| Google Cloud Storage (a real bucket) | every change (not from forks, which have no credentials), and weekly |")
        );
        assert!(page.contains("| Amazon S3 (a real bucket) | weekly |"));
        assert!(page.contains("| Azure Blob Storage (a real bucket) | weekly |"));
    }
}
