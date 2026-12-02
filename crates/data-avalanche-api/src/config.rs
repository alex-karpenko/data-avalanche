//! `/v1/config`: the check, the reload and its status (Clustering §9.2).

use std::collections::BTreeMap;
use std::time::Instant;

use axum::extract::{Extension, RawQuery, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::Response;
use data_avalanche_cluster::{Attribution, Checked, ReloadError, Reloaded, RestartFields};
use data_avalanche_config::Fingerprints;
use data_avalanche_state::Actor;
use serde_json::json;

use crate::actions::Noted;
use crate::{Api, Failure, Node, Principal, body, starting};

/// A refused reload or check: 422 with the report, 409 after the retries, 412 with the
/// generation a newer publish made (`?against=`), 503 when `globals.state` fails or the node
/// stops.
fn refused(e: &ReloadError) -> Response {
    let code = match e {
        ReloadError::Invalid(_) | ReloadError::Rejected(_) => StatusCode::UNPROCESSABLE_ENTITY,
        ReloadError::Contended => StatusCode::CONFLICT,
        ReloadError::Moved { .. } => StatusCode::PRECONDITION_FAILED,
        ReloadError::State(_) | ReloadError::Stopped => StatusCode::SERVICE_UNAVAILABLE,
    };
    let mut v = json!({ "error": e.to_string() });
    if let ReloadError::Invalid(r) | ReloadError::Rejected(r) = e {
        v["report"] = r.to_json();
    }
    if let ReloadError::Moved { generation } = e {
        v = json!({ "error": format!("{e}: nothing was published"), "generation": generation });
    }
    body(code, &v)
}

/// The node's file (config §12.1), or the 500 of its read.
async fn node_file(node: &Node) -> Result<String, Failure> {
    tokio::fs::read_to_string(&node.file).await.map_err(|e| {
        Failure::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("cannot read config file {}: {e}", node.file.display()),
        )
    })
}

/// Checks a config and publishes nothing (D-M9a.7): the request's body, or the node's file when
/// the body is empty, loaded in this node's environment and diffed against the generation it
/// runs. 200 with the warnings and what a reload would change; 422 with the report when it is
/// invalid or changes a field only a process restart applies. For the node's file the 200 names
/// its `hash`: its fingerprint under the cluster's key, the one a reload's `?hash=` takes. A body
/// gets a `null` hash: a hash of a chosen text would tell whether a guessed secret is the running
/// one. The resolved config, secrets and all, is not echoed. A body's secrets aren't compared with the running ones
/// (`secrets_compared: false`): whether a guess is the running secret isn't told. Every validate
/// is logged at info with its caller, its source, the body's size and the answer's status
/// (DA-API-20). A node takes posted bodies at [`crate::VALIDATE_PER_SECOND`] after a burst of
/// [`crate::VALIDATE_BURST`]: past it, 429 with `Retry-After`.
pub(crate) async fn validate(
    State(api): State<Api>,
    Extension(by): Extension<Principal>,
    text: String,
) -> Response {
    let Some(node) = api.node.get() else {
        return starting();
    };
    let posted = !text.trim().is_empty();
    let bytes = text.len();
    let response: Response = 'checked: {
        if posted && let Err(wait) = node.validates.take(Instant::now()) {
            let secs = wait.as_secs() + u64::from(wait.subsec_nanos() > 0);
            let mut r = body(
                StatusCode::TOO_MANY_REQUESTS,
                &json!({ "error": format!("too many posted configs validated: try again in {secs} s") }),
            );
            r.headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from(secs));
            break 'checked r;
        }
        let (checked, fingerprints, hash) = if posted {
            (
                node.coordinator.check_posted(&text).await,
                Fingerprints::Ignored,
                None,
            )
        } else {
            match node_file(node).await {
                Ok(file) => (
                    node.coordinator.check(&file).await,
                    Fingerprints::Compared,
                    Some(node.coordinator.fingerprint(&file)),
                ),
                Err(failed) => break 'checked failed.into(),
            }
        };
        match checked {
            Ok(Checked {
                generation,
                warnings,
                changes,
            }) => body(
                StatusCode::OK,
                &json!({
                    "valid": true,
                    "against_generation": generation,
                    "warnings": warnings.to_json()["warnings"],
                    "secrets_compared": fingerprints == Fingerprints::Compared,
                    "changes": { "globals": changes.globals, "pipelines": changes.pipelines },
                    "hash": hash,
                }),
            ),
            Err(e) => refused(&e),
        }
    };
    tracing::info!(
        by = %by.name,
        source = if posted { "body" } else { "node file" },
        bytes = bytes,
        status = response.status().as_u16(),
        "config validate through the API"
    );
    response
}

/// Publishes the node's file as the next config generation: 202 with it, 200 when the file is
/// the generation the cluster runs already, 422 with the validation report when it is invalid or
/// changes a field only a process restart applies. With `?restart=accept` such a field is
/// published, and each node applies it at its next start (DA-OPS-12); a field the cluster keeps
/// for good is refused all the same. Both answers name the fields this node has pending.
/// With `?hash=<a check's hash>` (the node's file's fingerprint under the cluster's key) only that
/// text is published: a file that changed since is refused (412, with its hash now), so a reload
/// publishes what its check showed. With `?against=<the check's against_generation>` it publishes
/// only over that generation: one published since refuses it (412, with that generation).
pub(crate) async fn reload(
    State(api): State<Api>,
    Extension(by): Extension<Principal>,
    noted: Option<Extension<Noted>>,
    RawQuery(query): RawQuery,
) -> Response {
    let raw = query.unwrap_or_default();
    let mut restart = RestartFields::Refuse;
    let mut checked: Option<String> = None;
    let mut against: Option<u64> = None;
    for (name, value) in url::form_urlencoded::parse(raw.as_bytes()) {
        match (&*name, value) {
            ("restart", v) if v == "accept" && restart == RestartFields::Refuse => {
                restart = RestartFields::Accept;
            }
            ("hash", v) if checked.is_none() && !v.is_empty() => checked = Some(v.into_owned()),
            ("against", v) if against.is_none() && v.parse::<u64>().is_ok() => {
                against = v.parse().ok();
            }
            _ => {
                return body(
                    StatusCode::BAD_REQUEST,
                    &json!({ "error": format!("unknown query {raw:?}: the reload takes ?restart=accept, ?hash=<a check's hash> and ?against=<a check's generation> only") }),
                );
            }
        }
    }
    let Some(node) = api.node.get() else {
        return starting();
    };
    let text = match node_file(node).await {
        Ok(text) => text,
        Err(failed) => return failed.into(),
    };
    if let Some(checked) = checked {
        let hash = node.coordinator.fingerprint(&text);
        if hash != checked {
            return body(
                StatusCode::PRECONDITION_FAILED,
                &json!({ "error": "the node's file changed since it was checked: nothing was published", "hash": hash }),
            );
        }
    }
    let asked = Attribution {
        by: Some(Actor {
            name: by.name,
            role: by.role.to_string(),
        }),
        note: noted.and_then(|Extension(Noted(note))| note),
    };
    match node
        .coordinator
        .reload_as(&text, restart, asked, against)
        .await
    {
        Ok(Reloaded {
            generation,
            published: true,
            restart_pending,
        }) => body(
            StatusCode::ACCEPTED,
            &json!({ "generation": generation, "restart_pending": restart_pending }),
        ),
        Ok(Reloaded {
            generation,
            restart_pending,
            ..
        }) => body(
            StatusCode::OK,
            &json!({ "generation": generation, "unchanged": true, "restart_pending": restart_pending }),
        ),
        Err(e) => refused(&e),
    }
}

/// The generation the cluster runs, and each member's applied one: the reload is complete when
/// every member's is it. `restart_pending` names this node's restart-only fields that wait for its
/// next start (DA-OPS-12): each node answers for itself.
pub(crate) async fn status(State(api): State<Api>) -> Response {
    let Some(node) = api.node.get() else {
        return starting();
    };
    let applied = node.coordinator.applied();
    let generation = match node.coordinator.latest().await {
        Ok(latest) => latest.unwrap_or(applied),
        Err(e) => {
            return body(
                StatusCode::SERVICE_UNAVAILABLE,
                &json!({ "error": format!("the config generation: {e}") }),
            );
        }
    };
    let nodes: BTreeMap<String, u64> = node
        .members
        .borrow()
        .nodes
        .iter()
        .map(|(name, m)| (name.clone(), m.meta.config_generation))
        .collect();
    let converged = nodes.values().all(|n| *n == generation);
    body(
        StatusCode::OK,
        &json!({
            "generation": generation,
            "applied": applied,
            "nodes": nodes,
            "converged": converged,
            "restart_pending": node.coordinator.restart_pending().await,
        }),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::{Arc, OnceLock};
    use std::time::Duration;

    use data_avalanche_state::EventQuery;
    use data_avalanche_telemetry::Metrics;
    use serde_json::Value;

    use super::*;
    use crate::test_support::{CONFIG, Vars, api, json_of, lone, lone_with, open, request, serve};

    #[tokio::test]
    async fn a_check_says_what_a_reload_would_change() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.yaml");
        std::fs::write(&file, CONFIG).unwrap();
        let lone = lone(file.clone()).await;
        let node = Arc::new(OnceLock::new());
        node.set(lone.node.clone()).unwrap();
        let addr = serve(Api {
            metrics: Metrics::new(),
            ready: Arc::new(AtomicBool::new(true)),
            node,
            auth: crate::test_support::open(),
            app: crate::App::of(&[]),
        })
        .await;
        let check = |text: String| async move {
            let (code, _, body) = request(addr, "POST", "/v1/config/validate", &[], &text).await;
            (code, serde_json::from_str::<Value>(&body).unwrap())
        };

        let (code, v) = check(String::new()).await;
        assert_eq!(code, 200, "{v}");
        assert_eq!(
            v,
            json!({ "valid": true, "against_generation": 1, "warnings": [],
                    "secrets_compared": true,
                    "changes": { "globals": [], "pipelines": [] },
                    "hash": lone.node.coordinator.fingerprint(CONFIG) }),
            "the node's file, unchanged"
        );
        let (code, v) = check(CONFIG.replace("prefix: shop", "prefix: shop2")).await;
        assert_eq!(code, 200, "{v}");
        assert_eq!(v["hash"], Value::Null, "a body names no hash: {v}");
        assert_eq!(v["changes"]["pipelines"][0]["change"], "modified", "{v}");
        assert_eq!(v["changes"]["pipelines"][0]["restart"], true, "{v}");

        let (code, v) =
            check(CONFIG.replace("lease_duration: 30s", "tokens: 64, lease_duration: 30s")).await;
        assert_eq!(code, 422, "{v}");
        assert_eq!(v["report"]["errors"][0]["rule"], "V-061", "{v}");
        let (code, v) = check("pipelines: [".into()).await;
        assert_eq!((code, &v["report"]["valid"]), (422, &json!(false)), "{v}");
        let generation = lone.node.coordinator.latest().await.unwrap();
        assert_eq!(generation, Some(1), "nothing published");
    }

    /// A body is the caller's: the check doesn't tell whether a secret in it is the running one
    /// (an oracle for a guess otherwise). The node's own file is compared in full, so a rotated
    /// secret shows. No answer holds a secret's value.
    #[tokio::test]
    async fn a_check_of_a_body_does_not_tell_whether_its_secret_is_the_running_one() {
        let templated = CONFIG.replace("password: pw", "password: ${ORDERS_PASSWORD}");
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.yaml");
        std::fs::write(&file, &templated).unwrap();
        let vars = Arc::new(Vars::default());
        vars.set("ORDERS_PASSWORD", "running-secret-1");
        let lone = lone_with(file, &templated, Arc::clone(&vars) as _).await;
        let a = api(open());
        a.node.set(lone.node.clone()).unwrap();
        let addr = serve(a).await;
        let check = |text: String| async move {
            let (code, _, body) = request(addr, "POST", "/v1/config/validate", &[], &text).await;
            assert!(
                !body.contains("running-secret") && !body.contains("wrong-guess"),
                "no secret's value: {body}"
            );
            assert_eq!(code, 200, "{body}");
            serde_json::from_str::<Value>(&body).unwrap()
        };
        let with =
            |password: &str| CONFIG.replace("password: pw", &format!("password: {password}"));

        let right = check(with("running-secret-1")).await;
        let wrong = check(with("wrong-guess")).await;
        assert_eq!(right["changes"], wrong["changes"]);
        assert_eq!(right["changes"], json!({ "globals": [], "pipelines": [] }));
        assert_eq!(right["secrets_compared"], false);
        assert_eq!(wrong["secrets_compared"], false);
        assert_eq!(right["hash"], Value::Null);
        assert_eq!(wrong["hash"], Value::Null);

        // The node's file, its secret rotated in the environment.
        vars.set("ORDERS_PASSWORD", "running-secret-2");
        let v = check(String::new()).await;
        assert_eq!(v["secrets_compared"], true, "{v}");
        assert_eq!(
            v["changes"]["pipelines"][0]["fields"][0]["path"],
            "pipelines.orders.source.credentials.password",
            "{v}"
        );
    }

    /// DA-API-20: a node takes posted bodies at a bounded rate, node-wide: past the burst, 429
    /// with `Retry-After`. The node's own file is checked all the same.
    #[tokio::test]
    async fn posted_validates_past_the_burst_wait() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.yaml");
        std::fs::write(&file, CONFIG).unwrap();
        let lone = lone(file).await;
        let a = api(open());
        a.node.set(lone.node.clone()).unwrap();
        let addr = serve(a).await;
        for _ in 0..crate::VALIDATE_BURST {
            let (code, _, body) =
                request(addr, "POST", "/v1/config/validate", &[], "pipelines: [").await;
            assert_eq!(code, 422, "{body}");
        }
        let (code, head, body) =
            request(addr, "POST", "/v1/config/validate", &[], "pipelines: [").await;
        assert_eq!(code, 429, "{body}");
        assert!(
            head.to_ascii_lowercase().contains("retry-after: 1\r\n"),
            "{head}"
        );
        assert!(body.contains("try again in 1 s"), "{body}");
        let (code, _, body) = request(addr, "POST", "/v1/config/validate", &[], "").await;
        assert_eq!(code, 200, "the node's file: {body}");
    }

    /// A posted body's pipeline id is taken as written (DA-API-19): the answer names a pipeline
    /// by its id, so expanding a `${VAR}` there would read this node's environment. The node's
    /// own file is the operator's, and expands.
    #[tokio::test]
    async fn a_posted_body_s_templated_id_is_refused_without_its_value() {
        let templated = CONFIG.replace("id: orders", "id: ${PIPE_ID}");
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.yaml");
        std::fs::write(&file, &templated).unwrap();
        let vars = Arc::new(Vars::default());
        vars.set("PIPE_ID", "sekret-value-1");
        let lone = lone_with(file, &templated, Arc::clone(&vars) as _).await;
        let a = api(open());
        a.node.set(lone.node.clone()).unwrap();
        let addr = serve(a).await;

        // A body adding a pipeline whose id is a reference.
        let added = format!(
            "{CONFIG}  shipments:\n    id: ${{PIPE_ID}}\n    source:\n      host: db.example.com\n      db: ship\n      user: cdc\n      password: pw\n      postgres: {{ publication: s_pub, slot: s_slot }}\n    tables:\n      include: [public.shipments]\n    sink:\n      type: delta\n      bucket: lake\n      prefix: ship\n      delta: {{}}\n"
        );
        let (code, _, body) = request(addr, "POST", "/v1/config/validate", &[], &added).await;
        assert!(!body.contains("sekret-value-1"), "{body}");
        assert_eq!(code, 422, "{body}");
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["report"]["errors"][0]["rule"], "V-055", "{v}");
        assert_eq!(
            v["report"]["errors"][0]["path"], "pipelines.shipments.id",
            "{v}"
        );

        // The node's file, whose id is a reference too, is validated as before.
        let (code, _, body) = request(addr, "POST", "/v1/config/validate", &[], "").await;
        assert_eq!(code, 200, "{body}");
    }

    /// The reload and its status (Clustering §9.2): 200 for the file the cluster runs, 202 and
    /// the next generation for a change, 422 with the report for a file that is invalid or
    /// changes a restart-only field, 503 once the node stops.
    #[tokio::test]
    async fn a_reload_publishes_the_file_and_the_status_follows() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.yaml");
        std::fs::write(&file, CONFIG).unwrap();
        let lone = lone(file.clone()).await;
        let coordinator = Arc::clone(&lone.node.coordinator);
        let node = Arc::new(OnceLock::new());
        node.set(lone.node.clone()).unwrap();
        let addr = serve(Api {
            metrics: Metrics::new(),
            ready: Arc::new(AtomicBool::new(true)),
            node,
            auth: crate::test_support::open(),
            app: crate::App::of(&[]),
        })
        .await;

        let (code, v) = json_of(addr, "GET", "/v1/config/status").await;
        assert_eq!(code, 200);
        assert_eq!(
            v,
            json!({ "generation": 1, "applied": 1, "nodes": { "node-a": 1 }, "converged": true, "restart_pending": [] })
        );
        let (code, v) = json_of(addr, "POST", "/v1/config/reload").await;
        assert_eq!(
            (code, v),
            (
                200,
                json!({ "generation": 1, "unchanged": true, "restart_pending": [] })
            )
        );

        std::fs::write(
            &file,
            CONFIG.replace("drain_timeout: 45s", "drain_timeout: 40s"),
        )
        .unwrap();
        let (code, v) = json_of(addr, "POST", "/v1/config/reload").await;
        assert_eq!(
            (code, v),
            (202, json!({ "generation": 2, "restart_pending": [] }))
        );
        let mut status = Value::Null;
        for _ in 0..500 {
            status = json_of(addr, "GET", "/v1/config/status").await.1;
            if status["converged"] == json!(true) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            status,
            json!({ "generation": 2, "applied": 2, "nodes": { "node-a": 2 }, "converged": true, "restart_pending": [] })
        );

        std::fs::write(
            &file,
            CONFIG.replace("lease_duration: 30s", "tokens: 64, lease_duration: 30s"),
        )
        .unwrap();
        let (code, v) = json_of(addr, "POST", "/v1/config/reload").await;
        assert_eq!(code, 422, "{v}");
        assert_eq!(v["report"]["errors"][0]["rule"], "V-061", "{v}");
        assert_eq!(
            v["report"]["errors"][0]["path"], "globals.cluster.tokens",
            "{v}"
        );
        let (code, v) = json_of(addr, "POST", "/v1/config/reload?restart=accept").await;
        assert_eq!(code, 422, "the anchor's tokens, even accepted: {v}");

        // DA-OPS-12: a restart-only field, accepted, is published and pending here.
        std::fs::write(
            &file,
            CONFIG.replace("lease_renewal_interval: 10s", "lease_renewal_interval: 8s"),
        )
        .unwrap();
        let (code, v) = json_of(addr, "POST", "/v1/config/reload").await;
        assert_eq!(code, 422, "{v}");
        let (code, _) = json_of(addr, "POST", "/v1/config/reload?restart=later").await;
        assert_eq!(code, 400);
        let (code, v) = json_of(addr, "POST", "/v1/config/reload?restart=accept").await;
        assert_eq!(
            (code, v),
            (
                202,
                json!({ "generation": 3, "restart_pending": ["globals.cluster.lease_renewal_interval"] })
            )
        );
        let v = json_of(addr, "GET", "/v1/config/status").await.1;
        assert_eq!(
            v["restart_pending"],
            json!(["globals.cluster.lease_renewal_interval"]),
            "{v}"
        );

        std::fs::write(&file, "pipelines: [").unwrap();
        let (code, v) = json_of(addr, "POST", "/v1/config/reload").await;
        assert_eq!(code, 422, "{v}");
        assert_eq!(v["report"]["valid"], false, "{v}");

        coordinator.stop().await;
        let (code, v) = json_of(addr, "POST", "/v1/config/reload").await;
        assert_eq!(code, 503, "{v}");
        assert_eq!(coordinator.latest().await.unwrap(), Some(3));
    }

    /// Review Focus #1 (M16d): a reload names the text its check hashed, and publishes only
    /// that. The hash is the file's fingerprint under the cluster's key, never the plain hash.
    /// A file that changed since is refused, 412 with its hash now, and nothing is published;
    /// the hash travels percent-encoded or not, beside `restart=accept`.
    #[tokio::test]
    async fn a_reload_publishes_only_the_text_its_check_hashed() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.yaml");
        std::fs::write(&file, CONFIG).unwrap();
        let lone = lone(file.clone()).await;
        let coordinator = Arc::clone(&lone.node.coordinator);
        let a = api(open());
        a.node.set(lone.node.clone()).unwrap();
        let addr = serve(a).await;
        let check = || async move {
            let (code, _, body) = request(addr, "POST", "/v1/config/validate", &[], "").await;
            assert_eq!(code, 200, "{body}");
            serde_json::from_str::<Value>(&body).unwrap()["hash"]
                .as_str()
                .unwrap()
                .to_owned()
        };

        let faster = CONFIG.replace("drain_timeout: 45s", "drain_timeout: 40s");
        std::fs::write(&file, &faster).unwrap();
        let checked = check().await;
        assert_eq!(checked, coordinator.fingerprint(&faster));
        assert_ne!(
            checked,
            data_avalanche_state::config_hash(&faster),
            "keyed, never the plain hash"
        );

        // Changed after its check: refused, its hash now said, nothing published.
        let fastest = CONFIG.replace("drain_timeout: 45s", "drain_timeout: 35s");
        std::fs::write(&file, &fastest).unwrap();
        let (code, v) = json_of(addr, "POST", &format!("/v1/config/reload?hash={checked}")).await;
        assert_eq!(
            (code, v),
            (
                412,
                json!({ "error": "the node's file changed since it was checked: nothing was published",
                        "hash": coordinator.fingerprint(&fastest) })
            )
        );
        assert_eq!(coordinator.latest().await.unwrap(), Some(1));
        // The refusal is recorded like any refused action.
        let mut page = lone.events.list(&EventQuery::default()).await.unwrap();
        for _ in 0..50 {
            if !page.events.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            page = lone.events.list(&EventQuery::default()).await.unwrap();
        }
        let refused: Vec<_> = page
            .events
            .iter()
            .filter(|(_, e)| e.kind.starts_with("action."))
            .map(|(_, e)| e.outcome.as_deref())
            .collect();
        assert_eq!(refused, [Some("refused")], "{page:?}");

        // Checked again: published, the hash percent-encoded beside restart=accept.
        let checked = check().await;
        let encoded = checked.replace(':', "%3A");
        let (code, v) = json_of(
            addr,
            "POST",
            &format!("/v1/config/reload?restart=accept&hash={encoded}"),
        )
        .await;
        assert_eq!(
            (code, v),
            (202, json!({ "generation": 2, "restart_pending": [] }))
        );
        for query in ["hash=a&hash=b", "restart=accept&restart=accept", "hash"] {
            let (code, v) = json_of(addr, "POST", &format!("/v1/config/reload?{query}")).await;
            assert_eq!(code, 400, "{query}: {v}");
        }
        assert_eq!(coordinator.latest().await.unwrap(), Some(2));
    }

    /// D-M16d.11: a reload names the generation its check was against, and a generation
    /// published since refuses it: 412 with that generation, nothing published, recorded as a
    /// refused action.
    #[tokio::test]
    async fn a_reload_against_an_older_generation_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.yaml");
        std::fs::write(&file, CONFIG).unwrap();
        let lone = lone(file.clone()).await;
        let coordinator = Arc::clone(&lone.node.coordinator);
        let a = api(open());
        a.node.set(lone.node.clone()).unwrap();
        let addr = serve(a).await;
        let check = || async move {
            let (code, _, body) = request(addr, "POST", "/v1/config/validate", &[], "").await;
            assert_eq!(code, 200, "{body}");
            let v = serde_json::from_str::<Value>(&body).unwrap();
            (
                v["hash"].as_str().unwrap().to_owned(),
                v["against_generation"].as_u64().unwrap(),
            )
        };

        let faster = CONFIG.replace("drain_timeout: 45s", "drain_timeout: 40s");
        std::fs::write(&file, &faster).unwrap();
        let (hash, against) = check().await;
        assert_eq!(against, 1);
        // Another node publishes meanwhile.
        let other = CONFIG.replace("drain_timeout: 45s", "drain_timeout: 30s");
        coordinator
            .reload_as(&other, RestartFields::Refuse, Attribution::default(), None)
            .await
            .unwrap();
        let (code, v) = json_of(
            addr,
            "POST",
            &format!("/v1/config/reload?hash={hash}&against={against}"),
        )
        .await;
        assert_eq!(
            (code, v),
            (
                412,
                json!({ "error": "generation 2 was published since the check: nothing was published",
                        "generation": 2 })
            )
        );
        assert_eq!(coordinator.latest().await.unwrap(), Some(2));
        let mut page = lone.events.list(&EventQuery::default()).await.unwrap();
        for _ in 0..50 {
            if page
                .events
                .iter()
                .any(|(_, e)| e.kind.starts_with("action."))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            page = lone.events.list(&EventQuery::default()).await.unwrap();
        }
        let refused: Vec<_> = page
            .events
            .iter()
            .filter(|(_, e)| e.kind.starts_with("action."))
            .map(|(_, e)| e.outcome.as_deref())
            .collect();
        assert_eq!(refused, [Some("refused")], "{page:?}");

        // Checked again: the query in either order.
        let (hash, against) = check().await;
        assert_eq!(against, 2);
        let (code, v) = json_of(
            addr,
            "POST",
            &format!("/v1/config/reload?against={against}&hash={hash}"),
        )
        .await;
        assert_eq!(
            (code, v),
            (202, json!({ "generation": 3, "restart_pending": [] }))
        );

        for query in ["against=", "against=x", "against=1&against=1"] {
            let (code, v) = json_of(addr, "POST", &format!("/v1/config/reload?{query}")).await;
            assert_eq!(code, 400, "{query}: {v}");
        }
        assert_eq!(coordinator.latest().await.unwrap(), Some(3));
    }
}
