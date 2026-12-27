//! The sink's ACLs against the test broker's authorizer (`DATA_AVALANCHE_IT`; test-infra's
//! `kafka-tls.sh` runs `StandardAuthorizer`, allowing what no ACL names): each test denies the
//! SASL user one operation on one of its own resources, and the sink's start (or an append)
//! shows that it needs it. The Kafka sink page's Permissions table rests on these.

use std::process::Command;

use super::*;

/// test-infra's broker container (`compose.yaml`'s `kafka`).
const KAFKA_CONTAINER: &str = "data-avalanche-test-kafka-1";

/// The broker's PLAINTEXT listener, inside its container.
const ADMIN_LISTENER: &str = "localhost:59092";

/// The broker's SASL_PLAINTEXT listener.
const SASL_LISTENER: &str = "localhost:59093";

/// The SASL user of test-infra's broker.
const PRINCIPAL: &str = "User:avalanche";

/// `kafka-acls.sh <args>` in the broker, on its PLAINTEXT listener (whose principal,
/// `ANONYMOUS`, is a super user).
///
/// # Panics
/// When the command fails, or the broker runs without an authorizer (started from a checkout
/// before M21d), saying so.
fn acls(args: &[&str]) {
    let out = Command::new("docker")
        .args([
            "exec",
            KAFKA_CONTAINER,
            "/opt/kafka/bin/kafka-acls.sh",
            "--bootstrap-server",
            ADMIN_LISTENER,
        ])
        .args(args)
        .output()
        .expect("docker runs");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !text.contains("SecurityDisabledException"),
        "test-infra's kafka runs without an authorizer: start it again from a checkout with M21d's kafka-tls.sh"
    );
    assert!(out.status.success(), "kafka-acls.sh {args:?}: {text}");
}

/// One operation on one resource (`--group <name>`, `--topic <name>`, `--transactional-id
/// <name>`) denied to the SASL user, every other allowed: once an ACL names a resource,
/// `allow.everyone.if.no.acl.found` no longer applies to it, so a DENY alone would deny the
/// rest too (a denied `Read` would hide the topic from the metadata). Both ACLs are removed when
/// dropped: on every path out of the test, a failed assertion's included.
struct Denied {
    operation: &'static str,
    resource: [String; 2],
}

impl Denied {
    fn new(operation: &'static str, kind: &str, name: &str) -> Self {
        let resource = [kind.to_owned(), name.to_owned()];
        // Added before the guard exists: an add that fails leaves nothing to remove.
        acls(&acl_args("--add", "--allow-principal", "All", &resource));
        let d = Self {
            operation,
            resource,
        };
        acls(&acl_args(
            "--add",
            "--deny-principal",
            operation,
            &d.resource,
        ));
        d
    }
}

impl Drop for Denied {
    fn drop(&mut self) {
        let remove = || {
            acls(&acl_args(
                "--remove",
                "--deny-principal",
                self.operation,
                &self.resource,
            ));
            acls(&acl_args(
                "--remove",
                "--allow-principal",
                "All",
                &self.resource,
            ));
        };
        // While a failed assertion unwinds, a second panic would abort the run: say it instead.
        if std::thread::panicking() {
            if std::panic::catch_unwind(remove).is_err() {
                eprintln!("the ACLs on {:?} weren't removed", self.resource);
            }
        } else {
            remove();
        }
    }
}

/// `kafka-acls.sh`'s arguments: `action` (`--add`, `--remove`) of the SASL user's `principal`
/// (`--allow-principal`, `--deny-principal`) ACL of `operation` on `resource`.
fn acl_args<'a>(
    action: &'a str,
    principal: &'a str,
    operation: &'a str,
    resource: &'a [String; 2],
) -> Vec<&'a str> {
    let mut a = vec![action];
    if action == "--remove" {
        a.push("--force");
    }
    a.extend([
        principal,
        PRINCIPAL,
        "--operation",
        operation,
        resource[0].as_str(),
        resource[1].as_str(),
    ]);
    a
}

/// The SASL listener, as the user the ACLs name.
fn sasl_config(prefix: &str) -> KafkaSinkConfig {
    let mut c = KafkaSinkConfig::new(prefix, prefix, vec![SASL_LISTENER.into()]);
    c.client.security = Security::SaslPlaintext;
    c.client.sasl = Some(Sasl {
        mechanism: SaslMechanism::ScramSha512,
        user: "avalanche".into(),
        password: "avalanche".into(),
    });
    c
}

/// A pipeline whose markers topic holds a record: a later start reads it back (an empty one is
/// read without a poll).
async fn with_a_marker(name: &str) -> KafkaSinkConfig {
    let c = sasl_config(&unique(name));
    let s = bound(c.clone());
    s.ensure_table(&spec(true)).await.unwrap();
    append(&s, log(&[(10, &[(INS, 1, "a")])]), 1).await.unwrap();
    c
}

/// The start's outcome, the markers read included.
async fn start(c: KafkaSinkConfig) -> Result<(), SinkError> {
    bound(c).ensure_table(&spec(true)).await
}

/// The markers' reader names a group (`<transactional id>-markers`) and commits nothing to it,
/// but librdkafka looks up a named group's coordinator, which Kafka authorizes with the group's
/// `Describe`: denied, the start's read of its markers fails.
#[tokio::test]
async fn the_markers_group_needs_describe() {
    require_it!();
    let c = with_a_marker("aclgroup").await;
    let group = c.consumer().get("group.id").unwrap().to_owned();
    let _denied = Denied::new("Describe", "--group", &group);
    let e = start(c).await.unwrap_err();
    eprintln!("the markers group {group} denied Describe: {e}");
    assert!(e.to_string().contains("Group authorization failed"), "{e}");
}

/// The producer's transactions need `Write` on the pipeline's transactional id.
#[tokio::test]
async fn the_transactional_id_needs_write() {
    require_it!();
    let c = sasl_config(&unique("acltxn"));
    let _denied = Denied::new("Write", "--transactional-id", &c.transactional_id());
    let e = start(c).await.unwrap_err();
    eprintln!("the transactional id denied Write: {e}");
    assert!(e.to_string().contains("init_transactions"), "{e}");
    assert!(e.to_string().contains("uthorization"), "{e}");
}

/// The writer's start reads its markers back: `Read` on the markers topic.
#[tokio::test]
async fn the_markers_topic_needs_read() {
    require_it!();
    let c = with_a_marker("aclread").await;
    let _denied = Denied::new("Read", "--topic", &c.markers_topic());
    let e = start(c).await.unwrap_err();
    eprintln!("the markers topic denied Read: {e}");
    assert!(e.to_string().contains("uthorization"), "{e}");
}

/// The producer finds its transactions' coordinator with `Describe` on the transactional id.
#[tokio::test]
async fn the_transactional_id_needs_describe() {
    require_it!();
    let c = sasl_config(&unique("acltxnd"));
    let _denied = Denied::new("Describe", "--transactional-id", &c.transactional_id());
    let e = start(c).await.unwrap_err();
    eprintln!("the transactional id denied Describe: {e}");
    assert!(e.to_string().contains("init_transactions"), "{e}");
    assert!(e.to_string().contains("uthorization"), "{e}");
}

/// The start checks the markers topic's `cleanup.policy`: `DescribeConfigs`. Denied, the broker
/// answers without the config, which the start can't tell from a topic not yet visible: it asks
/// again until its call timeout, then fails without naming the authorization.
#[tokio::test]
async fn the_markers_topic_needs_describe_configs() {
    require_it!();
    let c = with_a_marker("aclcfg").await;
    let _denied = Denied::new("DescribeConfigs", "--topic", &c.markers_topic());
    let e = start(c).await.unwrap_err();
    eprintln!("the markers topic denied DescribeConfigs: {e}");
    assert!(e.to_string().contains("no cleanup.policy"), "{e}");
}

/// An append writes the table's messages in the transaction: `Write` on the table's topic.
/// Denied, the append fails and commits nothing.
#[tokio::test]
async fn the_table_topic_needs_write() {
    require_it!();
    let c = sasl_config(&unique("aclwrite"));
    let topic = format!("{}.public.items", c.prefix);
    let _denied = Denied::new("Write", "--topic", &topic);
    let s = bound(c);
    s.ensure_table(&spec(true)).await.unwrap();
    let e = append(&s, log(&[(10, &[(INS, 1, "a")])]), 1)
        .await
        .unwrap_err();
    eprintln!("the table's topic denied Write: {e}");
    // The broker refuses the message; the transaction is aborted, its queue purged.
    assert!(e.to_string().contains("delivering a message"), "{e}");
}
