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

/// One operation on one resource (`["--group", <name>]`, `["--topic", <name>]`,
/// `["--transactional-id", <name>]`, `["--cluster"]`) denied to the SASL user, every other
/// allowed: once an ACL names a resource, `allow.everyone.if.no.acl.found` no longer applies to
/// it, so a DENY alone would deny the rest too (a denied `Read` would hide the topic from the
/// metadata). Both ACLs are removed when dropped: on every path out of the test, a failed
/// assertion's included.
struct Denied {
    operation: &'static str,
    resource: Vec<String>,
}

impl Denied {
    fn new(operation: &'static str, resource: &[&str]) -> Self {
        let resource: Vec<String> = resource.iter().map(|&r| r.to_owned()).collect();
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
    resource: &'a [String],
) -> Vec<&'a str> {
    let mut a = vec![action];
    if action == "--remove" {
        a.push("--force");
    }
    a.extend([principal, PRINCIPAL, "--operation", operation]);
    a.extend(resource.iter().map(String::as_str));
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

/// The start's outcome, the markers read included.
async fn start(c: KafkaSinkConfig) -> Result<(), SinkError> {
    bound(c).ensure_table(&spec(true)).await
}

/// A new pipeline's start, then an append: its markers topic is empty, so the start reads
/// nothing back (`read_to` returns without a poll).
async fn start_and_append(c: KafkaSinkConfig) {
    let s = bound(c);
    s.ensure_table(&spec(true)).await.unwrap();
    let out = append(&s, log(&[(10, &[(INS, 1, "a")])]), 1).await.unwrap();
    assert!(matches!(out, CommitOutcome::Committed { .. }), "{out:?}");
}

/// The markers' reader names a group (`<transactional id>-markers`) and commits nothing to it,
/// but librdkafka looks up a named group's coordinator, which Kafka authorizes with the group's
/// `Describe`. Denied, a new pipeline starts and appends (its markers topic is empty); the next
/// start, which reads the marker back, fails transiently: the pipeline retries it.
#[tokio::test]
async fn the_markers_group_needs_describe() {
    require_it!();
    let c = sasl_config(&unique("aclgroup"));
    let group = c.consumer().get("group.id").unwrap().to_owned();
    let _denied = Denied::new("Describe", &["--group", &group]);
    start_and_append(c.clone()).await;
    let e = start(c).await.unwrap_err();
    eprintln!("the markers group {group} denied Describe: {e}");
    assert!(matches!(e, SinkError::Transient { .. }), "{e}");
    assert!(e.to_string().contains("Group authorization failed"), "{e}");
}

/// The producer's transactions need `Write` on the pipeline's transactional id.
#[tokio::test]
async fn the_transactional_id_needs_write() {
    require_it!();
    let c = sasl_config(&unique("acltxn"));
    let _denied = Denied::new("Write", &["--transactional-id", &c.transactional_id()]);
    let e = start(c).await.unwrap_err();
    eprintln!("the transactional id denied Write: {e}");
    assert!(matches!(e, SinkError::Permanent { .. }), "{e}");
    assert!(e.to_string().contains("init_transactions"), "{e}");
    assert!(e.to_string().contains("uthorization"), "{e}");
}

/// The writer's start reads its markers back: `Read` on the markers topic. Denied, a new
/// pipeline starts and appends (its markers topic is empty); the next start fails transiently.
#[tokio::test]
async fn the_markers_topic_needs_read() {
    require_it!();
    let c = sasl_config(&unique("aclread"));
    let _denied = Denied::new("Read", &["--topic", &c.markers_topic()]);
    start_and_append(c.clone()).await;
    let e = start(c).await.unwrap_err();
    eprintln!("the markers topic denied Read: {e}");
    assert!(matches!(e, SinkError::Transient { .. }), "{e}");
    assert!(e.to_string().contains("Topic authorization failed"), "{e}");
}

/// The producer finds its transactions' coordinator with `Describe` on the transactional id.
#[tokio::test]
async fn the_transactional_id_needs_describe() {
    require_it!();
    let c = sasl_config(&unique("acltxnd"));
    let _denied = Denied::new("Describe", &["--transactional-id", &c.transactional_id()]);
    let e = start(c).await.unwrap_err();
    eprintln!("the transactional id denied Describe: {e}");
    assert!(matches!(e, SinkError::Permanent { .. }), "{e}");
    assert!(e.to_string().contains("init_transactions"), "{e}");
    assert!(e.to_string().contains("uthorization"), "{e}");
}

/// The start checks the markers topic's `cleanup.policy`: `DescribeConfigs`. Denied, the broker
/// answers without the config, which the start can't tell from a topic not yet visible: it asks
/// again until its call timeout, then fails transiently without naming the authorization. A new
/// pipeline's start checks it too.
#[tokio::test]
async fn the_markers_topic_needs_describe_configs() {
    require_it!();
    let c = sasl_config(&unique("aclcfg"));
    let _denied = Denied::new("DescribeConfigs", &["--topic", &c.markers_topic()]);
    let e = start(c).await.unwrap_err();
    eprintln!("the markers topic denied DescribeConfigs: {e}");
    assert!(matches!(e, SinkError::Transient { .. }), "{e}");
    assert!(e.to_string().contains("no cleanup.policy"), "{e}");
}

/// An append writes the table's messages in the transaction: `Write` on the table's topic.
/// Denied, the append fails transiently and commits nothing, and the writer retries it. The
/// delivery reports carry only `PurgeQueue`; the reason names the transaction's own error, the
/// authorization (DA-SINK-25).
#[tokio::test]
async fn the_table_topic_needs_write() {
    require_it!();
    let c = sasl_config(&unique("aclwrite"));
    let topic = format!("{}.public.items", c.prefix);
    let _denied = Denied::new("Write", &["--topic", &topic]);
    let s = bound(c);
    s.ensure_table(&spec(true)).await.unwrap();
    let e = append(&s, log(&[(10, &[(INS, 1, "a")])]), 1)
        .await
        .unwrap_err();
    eprintln!("the table's topic denied Write: {e}");
    assert!(matches!(e, SinkError::Transient { .. }), "{e}");
    assert!(e.to_string().contains("delivering a message"), "{e}");
    assert!(
        e.to_string()
            .contains("the transaction failed with TopicAuthorizationFailed"),
        "{e}"
    );
    assert!(e.to_string().contains("Topic authorization failed"), "{e}");
    // Asking the transaction why didn't commit it: the table's marker stays where it was.
    assert!(s.table_state(&items()).await.unwrap().marker.is_none());
}

/// Every transaction writes the table's marker record: `Write` on the markers topic. Denied,
/// the start's `ensure_table` (a marker-only transaction) fails transiently, naming the
/// authorization, and commits nothing (DA-SINK-25).
#[tokio::test]
async fn the_markers_topic_needs_write() {
    require_it!();
    let c = sasl_config(&unique("aclmwrite"));
    let _denied = Denied::new("Write", &["--topic", &c.markers_topic()]);
    let e = start(c.clone()).await.unwrap_err();
    eprintln!("the markers topic denied Write: {e}");
    assert!(matches!(e, SinkError::Transient { .. }), "{e}");
    assert!(e.to_string().contains("delivering a message"), "{e}");
    assert!(
        e.to_string()
            .contains("the transaction failed with TopicAuthorizationFailed"),
        "{e}"
    );
    assert!(e.to_string().contains("Topic authorization failed"), "{e}");
    // Nothing committed: another sink that reads the markers topic back (`Read` stays allowed)
    // finds no record of the table.
    let st = bound(c).table_state(&items()).await.unwrap();
    assert!(!st.exists && st.marker.is_none(), "{st:?}");
}

/// The sink needs no ACL on the Cluster resource: with every cluster operation denied
/// (`IdempotentWrite`, `Create`, `DescribeConfigs` among them), a new pipeline starts, appends,
/// and starts again (reading its marker back).
#[tokio::test]
async fn the_cluster_needs_no_acl() {
    require_it!();
    let c = sasl_config(&unique("aclcluster"));
    let _denied = Denied::new("All", &["--cluster"]);
    start_and_append(c.clone()).await;
    start(c).await.unwrap();
}
