//! `/v1/pipelines` (Pipeline_Lifecycle §3, §6): the status any node reads from the pipeline's
//! state documents and its lease, and the lifecycle actions. Pause, stop and resume set the
//! persisted desired state; restart and flush are requests the owner takes at its next poll.
//! Both answer 202 once recorded: the owner acts within a `lease_renewal_interval`.

use axum::Extension;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::Response;
use data_avalanche_cluster::Members;
use data_avalanche_config::{Cloud, Pipeline};
use data_avalanche_core::SourcePosition;
use data_avalanche_state::{
    Action, ActualState, DesiredState, LeaseDoc, PipelineDocs, Request, StateError, StatusDoc,
    Transition,
};
use jiff::Timestamp;
use serde_json::{Value, json};

use crate::{Api, Failure, Node, Principal, READ_AT_ONCE, body, starting};

/// What a status read failed on: 503, the store is the answer.
pub(crate) fn unavailable(e: &StateError) -> Response {
    body(
        StatusCode::SERVICE_UNAVAILABLE,
        &json!({ "error": format!("the pipeline's state: {e}") }),
    )
}

/// The pipeline with this id in the generation the node runs, and its state documents.
pub(crate) async fn find(node: &Node, id: &str) -> Result<(Pipeline, PipelineDocs), Failure> {
    let config = node.coordinator.config().await;
    let Some(p) = config.pipelines.values().find(|p| p.id == id).cloned() else {
        return Err(Failure::new(
            StatusCode::NOT_FOUND,
            format!("no pipeline {id:?} in the config generation this node runs"),
        ));
    };
    let docs = (node.docs)(&p).map_err(|e| {
        Failure::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("the pipeline's state location: {e}"),
        )
    })?;
    Ok((p, docs))
}

pub(crate) fn desired_name(d: DesiredState) -> &'static str {
    match d {
        DesiredState::Running => "running",
        DesiredState::Paused => "paused",
        DesiredState::Stopped => "stopped",
    }
}

fn actual_name(a: ActualState) -> &'static str {
    match a {
        ActualState::Starting => "starting",
        ActualState::Running => "running",
        ActualState::Paused => "paused",
        ActualState::Stopped => "stopped",
        ActualState::Dumped => "dumped",
        ActualState::Retrying => "retrying",
        ActualState::Error => "error",
    }
}

/// The actual state: `unowned` when no node holds the lease, the holder's `status.json` when
/// it wrote one in this lease term, else `starting`.
fn actual<'s>(
    lease: Option<&LeaseDoc>,
    status: Option<&'s StatusDoc>,
) -> (&'static str, Option<&'s StatusDoc>) {
    let Some(lease) = lease.filter(|l| !l.released) else {
        return ("unowned", None);
    };
    match status
        .filter(|s| s.owner_epoch == lease.owner_epoch && s.holder_node_id == lease.holder_node_id)
    {
        Some(s) => (actual_name(s.actual), Some(s)),
        None => ("starting", None),
    }
}

/// The documents a status is read from.
pub(crate) struct Read {
    pub desired: DesiredState,
    pub lease: Option<LeaseDoc>,
    pub status: Option<StatusDoc>,
}

pub(crate) async fn read(
    node: &Node,
    p: &Pipeline,
    docs: &PipelineDocs,
) -> Result<Read, StateError> {
    let (state, lease, status) =
        tokio::join!(docs.state(), node.leases.observe(&p.id), docs.status());
    Ok(Read {
        desired: state?.map_or(DesiredState::Running, |v| v.doc.desired_state),
        lease: lease?.map(|v| v.doc),
        status: status?.map(|v| v.doc),
    })
}

/// A lease holder as this node's gossip sees it (DA-API-13).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Liveness {
    /// The holder's node, in the same process (its incarnation), is a member.
    Live,
    /// A member that SWIM suspects of having failed.
    Suspect,
    /// Not a member: the node is gone, or another process of it runs. Its lease reads as held
    /// until it expires and another node takes it over.
    Stale,
}

/// How `lease`'s holder stands in `members`, judged by membership, not by clocks.
pub(crate) fn liveness(members: &Members, lease: &LeaseDoc) -> Liveness {
    match members.nodes.get(&lease.holder_node_id) {
        Some(m) if m.incarnation == lease.holder_incarnation => {
            if m.suspect {
                Liveness::Suspect
            } else {
                Liveness::Live
            }
        }
        _ => Liveness::Stale,
    }
}

/// A pipeline as the list shows it: its states, its holder, and where it reads and writes (the
/// console's list names them, Admin_Console §4).
fn summary(p: &Pipeline, r: &Read, members: &Members, cloud: Cloud) -> Value {
    let (actual, _) = actual(r.lease.as_ref(), r.status.as_ref());
    let held = r.lease.as_ref().filter(|l| !l.released);
    json!({
        "id": p.id,
        "name": p.name,
        "desired_state": desired_name(r.desired),
        "actual_state": actual,
        "lag_target_seconds": p.lag_target.as_secs_f64(),
        "holder": held.map(|l| l.holder_node_id.clone()),
        "holder_stale": held.map(|l| liveness(members, l) == Liveness::Stale),
        "source": {
            "type": p.source.kind.as_str(),
            "host": p.source.host,
            "port": p.source.port,
            "db": p.source.db,
            "detail": crate::facts::source(p),
        },
        "sink": {
            "type": p.sink.kind.as_str(),
            "write_mode": p.sink.write_mode.as_str(),
            "bucket": p.sink.bucket,
            "prefix": p.sink.prefix,
            "detail": crate::facts::sink(cloud, p),
        },
    })
}

/// Every pipeline of the generation the node runs, by id, read [`READ_AT_ONCE`] at a time: the
/// console's first page waits on this list (Admin_Console §8).
pub(crate) async fn list(State(api): State<Api>) -> Response {
    use futures_util::StreamExt;
    let Some(node) = api.node.get() else {
        return starting();
    };
    let config = node.coordinator.config().await;
    let mut pipelines: Vec<&Pipeline> = config.pipelines.values().collect();
    pipelines.sort_by(|a, b| a.id.cmp(&b.id));
    let members = node.members.borrow().clone();
    let mut each = vec![];
    for p in pipelines {
        match (node.docs)(p) {
            // Owned: a stream over references doesn't make a `Send` future (rust-lang/rust#64552).
            Ok(docs) => each.push((p.clone(), docs)),
            Err(e) => {
                return body(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &json!({ "error": format!("{}: the state location: {e}", p.id) }),
                );
            }
        }
    }
    let read = futures_util::stream::iter(each)
        .map(|(p, docs)| async move {
            let r = read(node, &p, &docs).await;
            (p, r)
        })
        .buffered(READ_AT_ONCE)
        .collect::<Vec<_>>()
        .await;
    let mut out = vec![];
    for (p, r) in read {
        match r {
            Ok(r) => out.push(summary(&p, &r, &members, config.globals.cloud)),
            Err(e) => return unavailable(&e),
        }
    }
    body(StatusCode::OK, &json!({ "pipelines": out }))
}

/// One pipeline: its desired and actual states, the holder of its lease, its position, and
/// its halted tables with their reasons (System-Overview's endpoint table).
pub(crate) async fn get(State(api): State<Api>, Path(id): Path<String>) -> Response {
    let Some(node) = api.node.get() else {
        return starting();
    };
    let (p, docs) = match find(node, &id).await {
        Ok(found) => found,
        Err(f) => return f.into(),
    };
    let read_all = async {
        let r = read(node, &p, &docs).await?;
        let (slot, position, halts) = tokio::join!(docs.slot(), docs.position(), docs.halts());
        let position = match (slot?, position?) {
            (_, Some(v)) => Some(v.doc.position),
            (Some(v), None) if !v.doc.is_intent() => {
                Some(SourcePosition::Pg(v.doc.confirmed_flush_lsn))
            }
            _ => None,
        };
        Ok::<_, StateError>((r, position, halts?))
    };
    let (r, position, halts) = match read_all.await {
        Ok(all) => all,
        Err(e) => return unavailable(&e),
    };
    let (actual, status) = actual(r.lease.as_ref(), r.status.as_ref());
    let members = node.members.borrow().clone();
    let cloud = node.coordinator.config().await.globals.cloud;
    let mut v = summary(&p, &r, &members, cloud);
    v["actual_state"] = json!(actual);
    v["error"] = json!(status.and_then(|s| s.error.clone()));
    v["code"] = json!(status.and_then(|s| s.code.clone()));
    v["degraded"] = json!(status.and_then(|s| s.degraded.clone()));
    v["status_written_at"] = json!(status.map(|s| s.written_at));
    v["holder"] = match &r.lease {
        Some(l) => {
            let live = liveness(&members, l);
            json!({
                "node": l.holder_node_id,
                "owner_epoch": l.owner_epoch,
                "renewed_at": l.renewed_at,
                "released": l.released,
                "stale": !l.released && live == Liveness::Stale,
                "suspect": !l.released && live == Liveness::Suspect,
            })
        }
        None => Value::Null,
    };
    v["position"] = json!(position.map(|p| p.to_string()));
    // A copy's halt fails its job table, which says why (DA-SNAP-19).
    v["halted_tables"] = json!(
        halts
            .tables
            .iter()
            .filter(|h| !h.copy)
            .map(|h| json!({
                "table": h.table.to_string(),
                "code": h.reason.code(),
                "detail": h.reason.to_string(),
                "at": h.at.to_string(),
                "since": halts.since(&h.table),
            }))
            .collect::<Vec<_>>()
    );
    body(StatusCode::OK, &v)
}

/// Pause, stop or resume: 202 when the desired state changed, 200 when it was that already,
/// 409 for a pause of a stopped pipeline.
async fn transition(api: &Api, id: &str, to: DesiredState, by: &Principal) -> Response {
    let Some(node) = api.node.get() else {
        return starting();
    };
    let (p, docs) = match find(node, id).await {
        Ok(found) => found,
        Err(f) => return f.into(),
    };
    let opened = docs.open(&p.id, p.sink.kind.as_str()).await;
    let done = match opened {
        Ok(_) => docs.transition(to).await,
        Err(e) => Err(e),
    };
    let to_name = desired_name(to);
    match done {
        Ok(Transition::Changed { from }) => {
            tracing::info!(pipeline = %p.name, by = %by.name, from = desired_name(from), "desired state set to {to_name} through the API");
            body(
                StatusCode::ACCEPTED,
                &json!({ "desired_state": to_name, "previous": desired_name(from) }),
            )
        }
        Ok(Transition::Unchanged) => body(
            StatusCode::OK,
            &json!({ "desired_state": to_name, "unchanged": true }),
        ),
        Ok(Transition::Refused { current }) => body(
            StatusCode::CONFLICT,
            &json!({
                "error": format!("a {} pipeline can't be set {to_name}; resume it first", desired_name(current)),
                "desired_state": desired_name(current),
            }),
        ),
        Err(e @ (StateError::PipelineIdMismatch { .. } | StateError::SinkTypeMismatch { .. })) => {
            body(StatusCode::CONFLICT, &json!({ "error": e.to_string() }))
        }
        Err(e) => unavailable(&e),
    }
}

pub(crate) async fn pause(
    State(api): State<Api>,
    Path(id): Path<String>,
    Extension(by): Extension<Principal>,
) -> Response {
    transition(&api, &id, DesiredState::Paused, &by).await
}

pub(crate) async fn stop(
    State(api): State<Api>,
    Path(id): Path<String>,
    Extension(by): Extension<Principal>,
) -> Response {
    transition(&api, &id, DesiredState::Stopped, &by).await
}

pub(crate) async fn resume(
    State(api): State<Api>,
    Path(id): Path<String>,
    Extension(by): Extension<Principal>,
) -> Response {
    transition(&api, &id, DesiredState::Running, &by).await
}

/// Restart or flush, asked of the lease holder. Refused (409) with no holder, and when the
/// desired state rules it out: a restart of a paused or stopped pipeline, a flush of a stopped
/// one. A paused pipeline is flushed already: 200.
async fn ask(api: &Api, id: &str, action: Action, by: &Principal) -> Response {
    let Some(node) = api.node.get() else {
        return starting();
    };
    let (p, docs) = match find(node, id).await {
        Ok(found) => found,
        Err(f) => return f.into(),
    };
    let r = match read(node, &p, &docs).await {
        Ok(r) => r,
        Err(e) => return unavailable(&e),
    };
    let what = match action {
        Action::Restart => "restart",
        Action::Flush => "flush",
    };
    let conflict = |why: String| {
        body(
            StatusCode::CONFLICT,
            &json!({ "error": why, "desired_state": desired_name(r.desired) }),
        )
    };
    match (action, r.desired) {
        (_, DesiredState::Stopped) | (Action::Restart, DesiredState::Paused) => {
            return conflict(format!(
                "a {} pipeline can't {what}; resume it first",
                desired_name(r.desired)
            ));
        }
        (Action::Flush, DesiredState::Paused) => {
            return body(
                StatusCode::OK,
                &json!({ "desired_state": "paused", "unchanged": true }),
            );
        }
        (_, DesiredState::Running) => {}
    }
    if r.lease.as_ref().is_none_or(|l| l.released) {
        return conflict(format!(
            "no node holds the pipeline's lease, so none can {what} it"
        ));
    }
    let request = Request {
        id: uuid::Uuid::new_v4().to_string(),
        at: Timestamp::now(),
    };
    match docs.request(action, request.clone()).await {
        Ok(()) => {
            tracing::info!(pipeline = %p.name, by = %by.name, request = %request.id, "{what} asked through the API");
            body(StatusCode::ACCEPTED, &json!({ "request": request.id }))
        }
        Err(e) => unavailable(&e),
    }
}

pub(crate) async fn restart(
    State(api): State<Api>,
    Path(id): Path<String>,
    Extension(by): Extension<Principal>,
) -> Response {
    ask(&api, &id, Action::Restart, &by).await
}

pub(crate) async fn flush(
    State(api): State<Api>,
    Path(id): Path<String>,
    Extension(by): Extension<Principal>,
) -> Response {
    ask(&api, &id, Action::Flush, &by).await
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::time::Duration;

    use data_avalanche_core::{HaltReason, TableRef};
    use data_avalanche_state::{Acquired, Holder, SlotDoc, TableHalt};
    use tempfile::TempDir;

    use super::*;
    use crate::test_support::{CONFIG, Lone, api, json_of, lone, open, serve};

    /// A lone node's API: the pipeline `orders` of [`CONFIG`], its state in memory.
    async fn served() -> (SocketAddr, Lone, PipelineDocs, TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.yaml");
        std::fs::write(&file, CONFIG).unwrap();
        let lone = lone(file).await;
        let config = lone.node.coordinator.config().await;
        let docs = (lone.node.docs)(&config.pipelines["orders"]).unwrap();
        let a = api(open());
        a.node.set(lone.node.clone()).unwrap();
        (serve(a).await, lone, docs, dir)
    }

    async fn held_by(lone: &Lone, node: &str) -> data_avalanche_state::Versioned<LeaseDoc> {
        held_by_process(lone, node, 1).await
    }

    async fn held_by_process(
        lone: &Lone,
        node: &str,
        incarnation: u64,
    ) -> data_avalanche_state::Versioned<LeaseDoc> {
        let holder = Holder {
            node_id: node.into(),
            incarnation,
        };
        match lone
            .leases
            .acquire("orders", &holder, Duration::from_secs(30), Timestamp::now())
            .await
            .unwrap()
        {
            Acquired::Mine(l) => l,
            Acquired::HeldBy(l) => panic!("held by {l:?}"),
        }
    }

    fn written(node: &str, epoch: u64, actual: ActualState) -> StatusDoc {
        StatusDoc {
            holder_node_id: node.into(),
            owner_epoch: epoch,
            actual,
            error: None,
            code: None,
            degraded: None,
            written_at: Timestamp::now(),
        }
    }

    #[tokio::test]
    async fn a_pipeline_s_status_is_read_from_its_state_and_its_lease() {
        let (addr, lone, docs, _dir) = served().await;
        let (code, v) = json_of(addr, "GET", "/v1/pipelines/nope").await;
        assert_eq!(code, 404, "{v}");

        let (code, v) = json_of(addr, "GET", "/v1/pipelines/orders").await;
        assert_eq!(code, 200, "{v}");
        assert_eq!(v["desired_state"], "running", "never started: it runs");
        assert_eq!(v["actual_state"], "unowned");
        assert_eq!(v["holder"], Value::Null);
        assert_eq!(v["position"], Value::Null);
        assert_eq!(v["halted_tables"], json!([]));
        assert_eq!(
            v["source"],
            json!({
                "type": "postgres", "host": "db.example.com", "port": 5432, "db": "shop",
                "detail": { "publication": "orders_pub", "slot": "orders_slot", "ssl_mode": "require" },
            })
        );
        assert_eq!(
            v["sink"],
            json!({
                "type": "delta", "write_mode": "mirror", "bucket": "lake", "prefix": "shop",
                "detail": {
                    "location": "s3://lake/shop/", "checkpoint_interval": 20, "partitioned": [],
                    "state": "s3://lake/shop/.pipeline-state/",
                },
            })
        );

        let lease = held_by(&lone, "node-b").await;
        let v = json_of(addr, "GET", "/v1/pipelines/orders").await.1;
        assert_eq!(v["actual_state"], "starting", "held, nothing reported yet");
        assert_eq!(v["holder"]["node"], "node-b");
        assert_eq!(v["holder"]["owner_epoch"], 1);

        docs.save_status(&written("node-b", 1, ActualState::Running))
            .await
            .unwrap();
        let lsn = "0/16B3748".parse().unwrap();
        docs.save_slot(&SlotDoc {
            slot_name: "orders_slot".into(),
            confirmed_flush_lsn: lsn,
            server: None,
        })
        .await
        .unwrap();
        docs.record_halt(&TableHalt {
            table: TableRef::new("public", "orders"),
            reason: HaltReason::TableDropped,
            at: SourcePosition::Pg(lsn),
            copy: false,
        })
        .await
        .unwrap();
        docs.record_halt(&TableHalt {
            table: TableRef::new("public", "audit"),
            reason: HaltReason::TableDropped,
            at: SourcePosition::Pg(lsn),
            copy: true,
        })
        .await
        .unwrap();
        let v = json_of(addr, "GET", "/v1/pipelines/orders").await.1;
        assert_eq!(v["actual_state"], "running");
        assert_eq!(
            v["halted_tables"].as_array().unwrap().len(),
            1,
            "a copy's halt isn't shown: {v}"
        );
        assert_eq!(v["position"], "pg:0/16B3748");
        assert_eq!(v["halted_tables"][0]["table"], "public.orders");
        assert_eq!(v["halted_tables"][0]["code"], "TABLE_DROPPED");
        assert_eq!(v["halted_tables"][0]["at"], "pg:0/16B3748");
        let since = docs
            .halts()
            .await
            .unwrap()
            .since(&TableRef::new("public", "orders"));
        assert_eq!(v["halted_tables"][0]["since"], json!(since.unwrap()));
        assert!(
            v["halted_tables"][0]["detail"]
                .as_str()
                .unwrap()
                .contains("dropped"),
            "{v}"
        );

        let failed = StatusDoc {
            error: Some("no privilege".into()),
            code: Some("BINLOG_SOURCE_CHANGED".into()),
            ..written("node-b", 1, ActualState::Error)
        };
        docs.save_status(&failed).await.unwrap();
        let v = json_of(addr, "GET", "/v1/pipelines/orders").await.1;
        assert_eq!(
            (&v["actual_state"], &v["error"], &v["code"]),
            (
                &json!("error"),
                &json!("no privilege"),
                &json!("BINLOG_SOURCE_CHANGED")
            )
        );

        // Another node's status is not this term's.
        for (node, epoch) in [("node-a", 1)] {
            docs.save_status(&written(node, epoch, ActualState::Stopped))
                .await
                .unwrap();
            let v = json_of(addr, "GET", "/v1/pipelines/orders").await.1;
            assert_eq!(v["actual_state"], "starting", "{node} at epoch {epoch}");
        }

        lone.leases.release(&lease, Timestamp::now()).await.unwrap();
        let v = json_of(addr, "GET", "/v1/pipelines/orders").await.1;
        assert_eq!(v["actual_state"], "unowned");
        assert_eq!(v["holder"]["released"], true);
    }

    /// DA-API-13: a holder that isn't a member in this node's view, its node gone or another
    /// process of it running, reads as stale; this node's own process doesn't. The lone node is
    /// `node-a`, incarnation 1.
    #[tokio::test]
    async fn a_holder_that_isnt_a_member_reads_as_stale() {
        let (addr, lone, _docs, _dir) = served().await;
        let stale = async || {
            let one = json_of(addr, "GET", "/v1/pipelines/orders").await.1;
            let list = json_of(addr, "GET", "/v1/pipelines").await.1;
            let cluster = json_of(addr, "GET", "/v1/cluster/status").await.1;
            assert_eq!(one["holder"]["suspect"], false, "{one}");
            assert_eq!(list["pipelines"][0]["holder_stale"], one["holder"]["stale"]);
            assert_eq!(
                cluster["pipelines"][0]["holder_stale"],
                one["holder"]["stale"]
            );
            one["holder"]["stale"].clone()
        };
        let lease = held_by_process(&lone, "node-b", 1).await;
        assert_eq!(stale().await, true, "a node that isn't a member");
        lone.leases.release(&lease, Timestamp::now()).await.unwrap();
        let v = json_of(addr, "GET", "/v1/pipelines").await.1;
        assert_eq!(v["pipelines"][0]["holder_stale"], Value::Null, "{v}");
        let lease = held_by_process(&lone, "node-a", 2).await;
        assert_eq!(stale().await, true, "another process of this node");
        lone.leases.release(&lease, Timestamp::now()).await.unwrap();
        held_by_process(&lone, "node-a", 1).await;
        assert_eq!(stale().await, false, "this node's own process");
    }

    #[test]
    fn a_suspected_member_holds_its_lease_as_suspect() {
        let member = |incarnation, suspect| data_avalanche_cluster::Member {
            addr: "127.0.0.1:7946".parse().unwrap(),
            incarnation,
            meta: data_avalanche_cluster::NodeMeta {
                phase: data_avalanche_cluster::Phase::Active,
                config_generation: 1,
                build: "1.0.0".into(),
                api_url: String::new(),
                file_hash: String::new(),
            },
            suspect,
        };
        let members = |m| Members {
            me: "node-a".into(),
            nodes: [("node-b".to_owned(), m)].into(),
        };
        let lease = LeaseDoc {
            pipeline_id: "orders".into(),
            holder_node_id: "node-b".into(),
            holder_incarnation: 7,
            owner_epoch: 1,
            acquired_at: Timestamp::now(),
            renewed_at: Timestamp::now(),
            lease_duration_ms: 15_000,
            released: false,
        };
        assert_eq!(liveness(&members(member(7, false)), &lease), Liveness::Live);
        assert_eq!(
            liveness(&members(member(7, true)), &lease),
            Liveness::Suspect
        );
        assert_eq!(
            liveness(&members(member(8, false)), &lease),
            Liveness::Stale
        );
    }

    #[tokio::test]
    async fn a_holder_s_status_of_an_earlier_term_is_not_this_term_s() {
        let (addr, lone, docs, _dir) = served().await;
        // `held_by` first gives epoch 1: release and take the lease again for epoch 2.
        let first = held_by(&lone, "node-b").await;
        lone.leases.release(&first, Timestamp::now()).await.unwrap();
        held_by(&lone, "node-b").await;
        let v = json_of(addr, "GET", "/v1/pipelines/orders").await.1;
        assert_eq!(v["holder"]["owner_epoch"], 2, "{v}");

        docs.save_status(&written("node-b", 1, ActualState::Stopped))
            .await
            .unwrap();
        let v = json_of(addr, "GET", "/v1/pipelines/orders").await.1;
        assert_eq!(
            v["actual_state"], "starting",
            "the earlier term's status: {v}"
        );
    }

    #[tokio::test]
    async fn the_list_has_every_pipeline_s_summary() {
        let (addr, lone, docs, _dir) = served().await;
        held_by(&lone, "node-b").await;
        docs.save_status(&written("node-b", 1, ActualState::Paused))
            .await
            .unwrap();
        let (code, v) = json_of(addr, "GET", "/v1/pipelines").await;
        assert_eq!(code, 200, "{v}");
        assert_eq!(
            v,
            json!({ "pipelines": [{
                "id": "orders", "name": "orders", "desired_state": "running",
                "actual_state": "paused", "lag_target_seconds": 60.0, "holder": "node-b", "holder_stale": true,
                "source": {
                    "type": "postgres", "host": "db.example.com", "port": 5432, "db": "shop",
                    "detail": { "publication": "orders_pub", "slot": "orders_slot", "ssl_mode": "require" },
                },
                "sink": {
                    "type": "delta", "write_mode": "mirror", "bucket": "lake", "prefix": "shop",
                    "detail": {
                        "location": "s3://lake/shop/", "checkpoint_interval": 20, "partitioned": [],
                        "state": "s3://lake/shop/.pipeline-state/",
                    },
                },
            }] })
        );
    }

    #[tokio::test]
    async fn pause_stop_and_resume_move_the_desired_state() {
        let (addr, _lone, docs, _dir) = served().await;
        let post = |action: &str| {
            let path = format!("/v1/pipelines/orders/{action}");
            async move { json_of(addr, "POST", &path).await }
        };
        assert_eq!(
            post("pause").await,
            (
                202,
                json!({ "desired_state": "paused", "previous": "running" })
            )
        );
        assert_eq!(
            post("pause").await,
            (200, json!({ "desired_state": "paused", "unchanged": true }))
        );
        assert_eq!(post("stop").await.0, 202);
        let (code, v) = post("pause").await;
        assert_eq!(code, 409, "{v}");
        assert_eq!(v["desired_state"], "stopped");
        assert_eq!(
            post("resume").await,
            (
                202,
                json!({ "desired_state": "running", "previous": "stopped" })
            )
        );
        let state = docs.state().await.unwrap().unwrap().doc;
        assert_eq!(state.desired_state, DesiredState::Running);
        assert_eq!(state.sink_type, "delta", "opened for the pipeline");
        assert_eq!(
            json_of(addr, "POST", "/v1/pipelines/nope/pause").await.0,
            404
        );
    }

    #[tokio::test]
    async fn restart_and_flush_are_asked_of_the_lease_holder() {
        let (addr, lone, docs, _dir) = served().await;
        let post = |action: &str| {
            let path = format!("/v1/pipelines/orders/{action}");
            async move { json_of(addr, "POST", &path).await }
        };
        let (code, v) = post("restart").await;
        assert_eq!(code, 409, "{v}");
        assert!(v["error"].as_str().unwrap().contains("lease"), "{v}");

        held_by(&lone, "node-b").await;
        let (code, v) = post("restart").await;
        assert_eq!(code, 202, "{v}");
        let asked = docs.requests().await.unwrap();
        assert_eq!(
            Some(&v["request"]),
            asked.restart.map(|r| json!(r.id)).as_ref()
        );
        let (code, v) = post("flush").await;
        assert_eq!(code, 202, "{v}");
        let flushed = docs.requests().await.unwrap().flush.unwrap().id;
        assert_eq!(json!(flushed), v["request"]);

        assert_eq!(post("pause").await.0, 202);
        let (code, v) = post("restart").await;
        assert_eq!((code, &v["desired_state"]), (409, &json!("paused")), "{v}");
        assert_eq!(
            post("flush").await,
            (200, json!({ "desired_state": "paused", "unchanged": true }))
        );
        assert_eq!(
            docs.requests().await.unwrap().flush.unwrap().id,
            flushed,
            "a paused pipeline's flush asks nothing"
        );
        assert_eq!(post("stop").await.0, 202);
        assert_eq!(post("flush").await.0, 409);
        assert_eq!(post("restart").await.0, 409);
    }
}
