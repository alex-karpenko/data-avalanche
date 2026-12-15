//! `GET /v1/history` (Admin_Console §7, D-M13e.5): the series the nodes sampled, read by any node
//! from the chart history in `globals.state`, over a range and at a step. A pipeline's series
//! follow it across its lease terms, a node's across its processes. A pipeline's range older than
//! the history kept comes from `globals.console.prometheus` when it is set (D-M13e.6).

use axum::extract::{RawQuery, State};
use axum::http::StatusCode;
use axum::response::Response;
use data_avalanche_config::{Pipeline, Prometheus, ResolvedConfig};
use data_avalanche_core::TableRef;
use data_avalanche_state::{
    ChartChunk, ChartScope, Fold, SERIES, Series, SeriesScope, StateError, series_of,
};
use futures_util::{StreamExt, TryStreamExt, stream};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};
use std::sync::Arc;

use crate::events::time;
use crate::prometheus::{Outcome, promql};
use crate::snapshots::{READ_AT_ONCE, named_table, table_name};
use crate::{Api, Failure, Node, body, starting};

/// The query's parameters, as a page and `curl` write them.
pub const PARAMETERS: &[(&str, &str)] = &[
    (
        "pipeline",
        "a pipeline's id, or several comma-separated; without it or `node`, every pipeline",
    ),
    (
        "table",
        "a table of the one pipeline asked, as its config key: the table's series; `*`, every table of the pipelines asked (every pipeline without `pipeline`)",
    ),
    ("node", "a node's name: the node's series"),
    (
        "series",
        "the series, comma-separated; by default every series of what is asked",
    ),
    (
        "since",
        "from this time (RFC 3339); an hour before `until` by default",
    ),
    ("until", "to this time (RFC 3339); now by default"),
    (
        "step",
        "seconds between points; by default, and at the finest, the samples' own, coarsened to at most 1440 points",
    ),
];

/// The most points a series has in an answer.
pub const MAX_POINTS: i64 = 1440;

/// The longest range a query asks.
pub const MAX_SPAN: SignedDuration = SignedDuration::from_hours(24 * 31);

/// What a query asks the series of.
#[derive(Debug)]
enum Asked {
    Pipelines(Vec<Pipeline>),
    /// A pipeline's table: as asked (its config key), and as the history keeps it.
    Table(Box<Pipeline>, String, String),
    /// Every table of the pipelines, as their history keeps them (`table=*`).
    Tables(Vec<Pipeline>),
    Node(String),
}

#[derive(Debug)]
struct Query {
    asked: Asked,
    series: Vec<&'static Series>,
    since: Timestamp,
    until: Timestamp,
    /// Seconds between points.
    step: i64,
}

fn bad(error: impl Into<String>) -> Failure {
    Failure::new(StatusCode::BAD_REQUEST, error)
}

/// The query of `params`, each once, against `config` at `now`.
fn query(
    params: &[(String, String)],
    config: &ResolvedConfig,
    now: Timestamp,
) -> Result<Query, Failure> {
    let mut given = std::collections::BTreeMap::new();
    for (name, value) in params {
        if !PARAMETERS.iter().any(|(n, _)| n == name) {
            return Err(bad(format!(
                "unknown parameter {name:?}: the history takes {}",
                PARAMETERS
                    .iter()
                    .map(|(n, _)| *n)
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
        if given.insert(name.as_str(), value.trim()).is_some() {
            return Err(bad(format!("{name} is given twice")));
        }
    }
    let list = |v: &str| -> Vec<String> {
        v.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect()
    };
    let pipeline = |id: &str| {
        config
            .pipelines
            .values()
            .find(|p| p.id == id)
            .cloned()
            .ok_or_else(|| {
                Failure::new(
                    StatusCode::NOT_FOUND,
                    format!("no pipeline {id:?} in the config generation this node runs"),
                )
            })
    };
    // The pipelines `pipeline` names, each once as first asked; every pipeline without it.
    let pipelines = |ids: Option<&str>| -> Result<Vec<Pipeline>, Failure> {
        let Some(ids) = ids else {
            let mut all: Vec<Pipeline> = config.pipelines.values().cloned().collect();
            all.sort_by(|a, b| a.id.cmp(&b.id));
            return Ok(all);
        };
        let mut ids = list(ids);
        if ids.is_empty() {
            return Err(bad("pipeline names a pipeline's id"));
        }
        let mut seen = std::collections::BTreeSet::new();
        ids.retain(|id| seen.insert(id.clone()));
        ids.iter().map(|id| pipeline(id)).collect()
    };
    let asked = match (
        given.get("pipeline").copied(),
        given.get("table").copied(),
        given.get("node").copied(),
    ) {
        (_, _, Some(_)) if given.contains_key("pipeline") || given.contains_key("table") => {
            return Err(bad("node is asked alone, without pipeline or table"));
        }
        (_, _, Some("")) => return Err(bad("node is a node's name")),
        (_, _, Some(node)) => Asked::Node(node.to_owned()),
        (ids, Some("*"), None) => Asked::Tables(pipelines(ids)?),
        (Some(ids), Some(table), None) => {
            let ids = list(ids);
            let [id] = ids.as_slice() else {
                return Err(bad("table is asked of one pipeline"));
            };
            let p = pipeline(id)?;
            let t = named_table(&p, table).map_err(bad)?;
            Asked::Table(Box::new(p), table.to_owned(), t.to_string())
        }
        (None, Some(_), None) => return Err(bad("table is asked of one pipeline")),
        (ids, None, None) => Asked::Pipelines(pipelines(ids)?),
    };
    let scope = match asked {
        Asked::Pipelines(_) => SeriesScope::Pipeline,
        Asked::Table(..) | Asked::Tables(_) => SeriesScope::Table,
        Asked::Node(_) => SeriesScope::Node,
    };
    let series: Vec<&'static Series> = match given.get("series") {
        None => SERIES.iter().filter(|s| s.scope == scope).collect(),
        Some(names) => {
            let names = list(names);
            if names.is_empty() {
                return Err(bad("series names a series"));
            }
            let mut out = Vec::new();
            for name in names {
                let Some(s) = series_of(scope, &name) else {
                    return Err(bad(format!(
                        "no series {name:?} of a {}: {}",
                        match scope {
                            SeriesScope::Pipeline => "pipeline",
                            SeriesScope::Table => "table",
                            SeriesScope::Node => "node",
                        },
                        SERIES
                            .iter()
                            .filter(|s| s.scope == scope)
                            .map(|s| s.name)
                            .collect::<Vec<_>>()
                            .join(", ")
                    )));
                };
                if !out.contains(&s) {
                    out.push(s);
                }
            }
            out
        }
    };
    let until = match given.get("until") {
        Some(v) => time("until", v)?.min(now),
        None => now,
    };
    let since = match given.get("since") {
        Some(v) => time("since", v)?,
        None => until - SignedDuration::from_hours(1),
    };
    if since >= until {
        return Err(bad("since is before until, and until isn't past now"));
    }
    if until - since > MAX_SPAN {
        return Err(bad(format!(
            "the range is at most {} days",
            MAX_SPAN.as_hours() / 24
        )));
    }
    let span = (until - since).as_secs().max(1);
    let native = series
        .iter()
        .map(|s| i64::try_from(s.every.as_secs()).unwrap_or(i64::MAX))
        .max()
        .unwrap_or(1);
    let coarse = (span + MAX_POINTS - 1) / MAX_POINTS;
    let default = native.max((coarse + native - 1) / native * native);
    let step = match given.get("step") {
        None => default,
        Some(v) => {
            let asked: i64 = v
                .parse()
                .ok()
                .filter(|n| (1..=span).contains(n))
                .ok_or_else(|| bad("step is a number of seconds within the range"))?;
            asked.max(default)
        }
    };
    Ok(Query {
        asked,
        series,
        since,
        until,
        step,
    })
}

/// The samples of series `name` in `chunks` (of a table when `table` names it) within
/// `[from, until)`, folded into points at multiples of `step`, oldest first.
fn points(
    chunks: &[Arc<ChartChunk>],
    table: Option<&str>,
    s: &Series,
    from: Timestamp,
    until: Timestamp,
    step: i64,
) -> Vec<(i64, f64)> {
    let (from, until) = (from.as_second(), until.as_second());
    let mut samples: Vec<(i64, f64)> = chunks
        .iter()
        .filter_map(|c| {
            let series = match table {
                None => c.series.get(s.name),
                Some(t) => c.tables.get(t).and_then(|t| t.get(s.name)),
            };
            series.map(|p| (c.hour.as_second(), p))
        })
        .flat_map(|(hour, p)| p.iter().map(move |(t, v)| (hour + i64::from(t), v)))
        .filter(|(t, v)| (from..until).contains(t) && v.is_finite())
        .collect();
    samples.sort_by_key(|(t, _)| *t);
    let mut out: Vec<(i64, f64, usize)> = Vec::new();
    for (t, v) in samples {
        let at = t.div_euclid(step) * step;
        match out.last_mut() {
            Some((last, folded, n)) if *last == at => {
                *folded = match s.fold {
                    Fold::Max => folded.max(v),
                    Fold::Mean => *folded + v,
                };
                *n += 1;
            }
            _ => out.push((at, v, 1)),
        }
    }
    out.into_iter()
        .map(|(at, v, n)| match s.fold {
            Fold::Max => (at, v),
            Fold::Mean => (at, v / n as f64),
        })
        .collect()
}

/// One series of the answer.
fn series_json(who: Value, s: &Series, points: &[(i64, f64)]) -> Value {
    let mut v = who;
    v["name"] = json!(s.name);
    v["unit"] = json!(s.unit);
    v["points"] = json!(
        points
            .iter()
            .map(|(t, v)| json!([t, v]))
            .collect::<Vec<_>>()
    );
    v
}

/// Reads `scope`'s chunks over `[from, until)`; none when the range is empty.
async fn chunks(
    node: &Node,
    scope: ChartScope,
    from: Timestamp,
    until: Timestamp,
    now: Timestamp,
) -> Result<Vec<Arc<ChartChunk>>, StateError> {
    if from >= until {
        return Ok(Vec::new());
    }
    node.charts.read(&scope, from, until, now).await
}

/// The answer to `q` at `now`: each asked thing's series, kept since `kept_since`.
async fn answer(
    node: &Node,
    q: &Query,
    kept_since: Timestamp,
    now: Timestamp,
) -> Result<Vec<Value>, StateError> {
    let from = q.since.max(kept_since);
    let fold = |who: Value, chunks: &[Arc<ChartChunk>], table: Option<&str>| {
        q.series
            .iter()
            .map(|s| {
                let p = points(chunks, table, s, from, q.until, q.step);
                series_json(who.clone(), s, &p)
            })
            .collect::<Vec<_>>()
    };
    Ok(match &q.asked {
        Asked::Node(name) => {
            let c = chunks(node, ChartScope::Node(name.clone()), from, q.until, now).await?;
            fold(json!({ "node": name }), &c, None)
        }
        Asked::Table(p, key, kept) => {
            let c = chunks(node, ChartScope::Pipeline(p.id.clone()), from, q.until, now).await?;
            fold(json!({ "pipeline": p.id, "table": key }), &c, Some(kept))
        }
        Asked::Pipelines(ps) => {
            let read = pipelines_chunks(node, ps, from, q.until, now).await?;
            ps.iter()
                .zip(read)
                .flat_map(|(p, c)| fold(json!({ "pipeline": p.id }), &c, None))
                .collect()
        }
        Asked::Tables(ps) => {
            let read = pipelines_chunks(node, ps, from, q.until, now).await?;
            ps.iter()
                .zip(read)
                .flat_map(|(p, c)| {
                    let kept: std::collections::BTreeSet<&String> =
                        c.iter().flat_map(|c| c.tables.keys()).collect();
                    kept.into_iter()
                        .flat_map(|kept| {
                            let who = json!({ "pipeline": p.id, "table": api_name(p, kept) });
                            fold(who, &c, Some(kept.as_str()))
                        })
                        .collect::<Vec<_>>()
                })
                .collect()
        }
    })
}

/// Each pipeline's chunks over `[from, until)`, read [`READ_AT_ONCE`] at a time, in `ps`' order.
async fn pipelines_chunks(
    node: &Node,
    ps: &[Pipeline],
    from: Timestamp,
    until: Timestamp,
    now: Timestamp,
) -> Result<Vec<Vec<Arc<ChartChunk>>>, StateError> {
    let scopes: Vec<ChartScope> = ps
        .iter()
        .map(|p| ChartScope::Pipeline(p.id.clone()))
        .collect();
    stream::iter(scopes)
        .map(|scope| chunks(node, scope, from, until, now))
        .buffered(READ_AT_ONCE)
        .try_collect()
        .await
}

/// A table the history keeps as `schema.table`, named as the API names it: MySQL's without its
/// database.
fn api_name(p: &Pipeline, kept: &str) -> String {
    match kept.split_once('.') {
        Some((schema, name)) => table_name(p, &TableRef::new(schema, name)),
        None => kept.to_owned(),
    }
}

pub(crate) async fn read(State(api): State<Api>, RawQuery(raw): RawQuery) -> Response {
    let Some(node) = api.node.get() else {
        return starting();
    };
    let params: Vec<(String, String)> =
        url::form_urlencoded::parse(raw.unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    let config = node.coordinator.config().await;
    let now = Timestamp::now();
    let q = match query(&params, &config, now) {
        Ok(q) => q,
        Err(f) => return f.into(),
    };
    let retention = config.globals.console.history.retention;
    let kept_since = SignedDuration::try_from(retention)
        .ok()
        .and_then(|r| now.checked_sub(r).ok())
        .unwrap_or(Timestamp::MIN);
    let mut series = match answer(node, &q, kept_since, now).await {
        Ok(series) => series,
        Err(e) => {
            return body(
                StatusCode::SERVICE_UNAVAILABLE,
                &json!({ "error": format!("the chart history: {e}") }),
            );
        }
    };
    let mut out = json!({
        "since": q.since,
        "until": q.until,
        "step": q.step,
        "kept_since": kept_since,
    });
    // Without a Prometheus, the history kept is the whole answer: nothing is marked missing.
    if let Some(prometheus) = &config.globals.console.prometheus {
        if q.since < kept_since {
            older(node, prometheus, &q, kept_since, &mut series).await;
        }
        out["prometheus"] = match node.prometheus.last() {
            None => json!({ "state": "unasked" }),
            Some(o) => json!({
                "state": if o.error.is_some() { "failing" } else { "ok" },
                "at": o.at,
                "error": o.error,
            }),
        };
    }
    out["series"] = json!(series);
    body(StatusCode::OK, &out)
}

/// Adds to `series` the points of their range before `kept_since` from `prometheus`, at the
/// query's step, and says where each one's older range comes from (`older`): `prometheus`,
/// `failing` (Prometheus didn't answer, or had no series of any pipeline asked; the range shows
/// the history kept only), or `not_in_prometheus` (a table's or a node's series). Records how the
/// reads went.
async fn older(
    node: &Node,
    prometheus: &Prometheus,
    q: &Query,
    kept_since: Timestamp,
    series: &mut [Value],
) {
    let Asked::Pipelines(ps) = &q.asked else {
        for s in series.iter_mut() {
            s["older"] = json!("not_in_prometheus");
        }
        return;
    };
    if ps.is_empty() {
        return;
    }
    let names: Vec<String> = ps.iter().map(|p| p.name.clone()).collect();
    let start = q.since.as_second().div_euclid(q.step) * q.step;
    // A point's step must end by `kept_since`: the step it begins is the history's.
    let last = kept_since.as_second().div_euclid(q.step) * q.step - q.step;
    let (Some(start_at), Some(end_at)) = (
        Timestamp::from_second(start).ok(),
        Timestamp::from_second(last.min(q.until.as_second())).ok(),
    ) else {
        return;
    };
    if start_at > end_at {
        // The range older than the history kept is within the step the history begins.
        return;
    }
    // Prometheus gives a step's value at its end (a peak or a rate looks back): each is asked one
    // step later and stands at its step's start, as the history's points do. Asked to the step
    // `until` falls in, though only the steps up to `last` are kept: a pipeline younger than the
    // retention has series only there, and is one the labels match.
    let step = SignedDuration::from_secs(q.step);
    let Some(until_at) =
        Timestamp::from_second(q.until.as_second().div_euclid(q.step) * q.step).ok()
    else {
        return;
    };
    let read = match node.prometheus.client(prometheus) {
        Err(e) => Err(e.to_string()),
        Ok(client) => {
            let queries = q.series.iter().map(|s| {
                let client = Arc::clone(&client);
                let query = promql(s, &names, &prometheus.extra_labels, q.step);
                async move {
                    match query {
                        None => Ok((s.name, Default::default())),
                        Some(query) => client
                            .range(&query, start_at + step, until_at + step, q.step)
                            .await
                            .map(|mut r| {
                                for (t, _) in r.values_mut().flatten() {
                                    *t -= q.step;
                                }
                                (s.name, r)
                            }),
                    }
                }
            });
            futures_util::future::join_all(queries)
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())
                .and_then(|read| {
                    // Answered, but with no series of any pipeline asked anywhere in the range:
                    // the labels match none.
                    let none = read
                        .iter()
                        .all(|(_, r)| names.iter().all(|n| !r.contains_key(n)));
                    if none {
                        Err("no series for the labels".to_owned())
                    } else {
                        Ok(read)
                    }
                })
        }
    };
    node.prometheus.record(Outcome {
        at: Timestamp::now(),
        error: read.as_ref().err().cloned(),
    });
    let Ok(read) = read else {
        for s in series.iter_mut() {
            s["older"] = json!("failing");
        }
        return;
    };
    let by_id: std::collections::BTreeMap<&str, &str> = ps
        .iter()
        .map(|p| (p.id.as_str(), p.name.as_str()))
        .collect();
    for s in series.iter_mut() {
        let name = s["pipeline"].as_str().and_then(|id| by_id.get(id)).copied();
        let found = read
            .iter()
            .find(|(n, _)| Some(*n) == s["name"].as_str())
            .and_then(|(_, r)| name.and_then(|n| r.get(n)));
        let mut points: Vec<Value> = found
            .into_iter()
            .flatten()
            .filter(|(t, _)| *t >= start && *t <= last)
            .map(|(t, v)| json!([t, v]))
            .collect();
        if let Some(kept) = s["points"].as_array() {
            points.extend(kept.iter().cloned());
        }
        s["points"] = json!(points);
        s["older"] = json!("prometheus");
    }
}

#[cfg(test)]
mod tests {
    use data_avalanche_state::{Charts, DocStore, Points};
    use data_avalanche_storage::ObjectStoreVersioned;
    use object_store::memory::InMemory;

    use super::*;
    use std::collections::BTreeMap;
    use std::net::SocketAddr;

    use data_avalanche_config::ProcessEnv;

    use crate::test_support::{
        Lone, api, config, json_of, lone_with, open, serve, served, served_with,
    };

    fn params(q: &str) -> Vec<(String, String)> {
        url::form_urlencoded::parse(q.as_bytes())
            .into_owned()
            .collect()
    }

    fn at(h: i8, m: i8, s: i8) -> Timestamp {
        jiff::tz::Offset::UTC
            .to_timestamp(jiff::civil::datetime(2026, 11, 18, h, m, s, 0))
            .unwrap()
    }

    #[test]
    fn a_query_names_what_it_asks_and_its_step() {
        let c = config();
        let now = at(12, 0, 0);
        let q = query(&params(""), &c, now).unwrap();
        assert!(matches!(&q.asked, Asked::Pipelines(p) if p.len() == 1));
        assert_eq!(q.series.len(), 5);
        assert_eq!((q.since, q.until, q.step), (at(11, 0, 0), now, 15));
        let q = query(
            &params("pipeline=orders&table=public.orders&since=2026-11-17T12:00:00Z"),
            &c,
            now,
        )
        .unwrap();
        assert!(
            matches!(&q.asked, Asked::Table(_, key, kept) if key == "public.orders" && kept == "public.orders")
        );
        // A day at a minute a sample: 1440 points.
        assert_eq!(q.step, 60);
        let q = query(
            &params("node=node-b&series=cpu_cores,memory_bytes&since=2026-11-11T12:00:00Z"),
            &c,
            now,
        )
        .unwrap();
        // A week: 420 s, a multiple of 15 s, keeps 1440 points.
        assert_eq!((q.series.len(), q.step), (2, 420));
        let q = query(&params("node=n&step=1"), &c, now).unwrap();
        assert_eq!(q.step, 15, "never below the samples' own");
        let week = "node=n&since=2026-11-11T12:00:00Z";
        let q = query(&params(&format!("{week}&step=15")), &c, now).unwrap();
        assert_eq!(q.step, 420, "an asked step keeps at most 1440 points");
        let q = query(&params(&format!("{week}&step=3600")), &c, now).unwrap();
        assert_eq!(q.step, 3600, "a coarser step is kept");
        let q = query(&params("until=2026-11-19T00:00:00Z"), &c, now).unwrap();
        assert_eq!(q.until, now, "never past now");
        let e = query(&params("until=-009999-01-02T01:59:59Z"), &c, now).unwrap_err();
        assert_eq!(e.code, StatusCode::BAD_REQUEST, "no panic before year 0000");
        let q = query(&params("pipeline=orders,orders"), &c, now).unwrap();
        assert!(
            matches!(&q.asked, Asked::Pipelines(p) if p.len() == 1),
            "a pipeline asked twice is answered once"
        );
        // Every table of every pipeline asked: a table's series.
        let names = |q: &Query| q.series.iter().map(|s| s.name).collect::<Vec<_>>();
        let q = query(&params("table=*"), &c, now).unwrap();
        assert_eq!(
            names(&q),
            ["changes_per_minute", "files_rewritten", "commit_seconds"]
        );
        let q = query(
            &params("pipeline=orders&table=*&series=changes_per_minute"),
            &c,
            now,
        )
        .unwrap();
        assert_eq!(names(&q), ["changes_per_minute"]);
    }

    #[test]
    fn a_query_that_isn_t_one_is_refused() {
        let c = config();
        let now = at(12, 0, 0);
        for (q, code, says) in [
            ("node=a&pipeline=orders", 400, "node is asked alone"),
            ("table=public.orders", 400, "one pipeline"),
            (
                "pipeline=orders,orders&table=public.orders",
                400,
                "one pipeline",
            ),
            ("pipeline=orders&table=orders", 400, "schema.table"),
            ("pipeline=nope", 404, "no pipeline \"nope\""),
            (
                "series=memory_bytes",
                400,
                "no series \"memory_bytes\" of a pipeline",
            ),
            ("since=2026-11-18T12:00:00Z", 400, "since is before until"),
            ("since=2026-10-01T00:00:00Z", 400, "at most 31 days"),
            ("since=yesterday", 400, "RFC 3339"),
            ("step=0", 400, "step"),
            ("limit=3", 400, "unknown parameter"),
            ("node=a&node=b", 400, "given twice"),
            ("node=a&table=*", 400, "node is asked alone"),
            (
                "table=*&series=lag_seconds",
                400,
                "no series \"lag_seconds\" of a table",
            ),
        ] {
            let f = query(&params(q), &c, now).unwrap_err();
            assert_eq!(f.code.as_u16(), code, "{q}");
            assert!(f.error.contains(says), "{q}: {}", f.error);
        }
    }

    fn chunk(scope: ChartScope, hour: Timestamp, writer: &str) -> ChartChunk {
        ChartChunk::new(scope, hour, writer)
    }

    fn pts(list: &[(u16, f64)]) -> Points {
        let mut p = Points::default();
        for (t, v) in list {
            p.push(*t, *v);
        }
        p
    }

    /// Each term's samples meet in one series; a coarser step folds a gauge to its peak and a
    /// rate to its mean.
    #[test]
    fn samples_fold_into_points_at_the_step() {
        let p = ChartScope::Pipeline("orders".into());
        let mut a = chunk(p.clone(), at(9, 0, 0), "e4");
        a.series
            .insert("lag_seconds".into(), pts(&[(0, 2.0), (15, 9.0), (30, 3.0)]));
        a.series
            .insert("changes_per_minute".into(), pts(&[(0, 10.0), (15, 20.0)]));
        let mut b = chunk(p, at(9, 0, 0), "e5");
        b.series
            .insert("lag_seconds".into(), pts(&[(45, 1.0), (60, 7.0)]));
        let chunks = [Arc::new(a), Arc::new(b)];
        let lag = series_of(SeriesScope::Pipeline, "lag_seconds").unwrap();
        let base = at(9, 0, 0).as_second();
        assert_eq!(
            points(&chunks, None, lag, at(9, 0, 0), at(10, 0, 0), 15),
            [
                (base, 2.0),
                (base + 15, 9.0),
                (base + 30, 3.0),
                (base + 45, 1.0),
                (base + 60, 7.0)
            ]
        );
        assert_eq!(
            points(&chunks, None, lag, at(9, 0, 0), at(10, 0, 0), 60),
            [(base, 9.0), (base + 60, 7.0)]
        );
        // Within [from, until): the first sample before it, the last at its end.
        assert_eq!(
            points(&chunks, None, lag, at(9, 0, 15), at(9, 1, 0), 15),
            [(base + 15, 9.0), (base + 30, 3.0), (base + 45, 1.0)]
        );
        let rate = series_of(SeriesScope::Pipeline, "changes_per_minute").unwrap();
        assert_eq!(
            points(&chunks, None, rate, at(9, 0, 0), at(10, 0, 0), 60),
            [(base, 15.0)]
        );
    }

    async fn written(charts: &Charts, chunks: Vec<ChartChunk>) {
        for c in chunks {
            charts.write(&c).await.unwrap();
        }
    }

    #[tokio::test]
    async fn the_history_answers_from_storage_through_any_node() {
        let charts = Arc::new(Charts::new(DocStore::new(Arc::new(
            ObjectStoreVersioned::new(Arc::new(InMemory::new()), "g").unwrap(),
        ))));
        let now = Timestamp::now();
        let hour = data_avalanche_state::hour_of(now);
        // Two samples within the last minute of the current hour, or of the hour before.
        let (t1, t2) = (
            now - SignedDuration::from_secs(40),
            now - SignedDuration::from_secs(25),
        );
        let hour = if t1 < hour {
            hour - SignedDuration::from_hours(1)
        } else {
            hour
        };
        // After the hour is settled: the offsets are from the chunk's hour, which in the first
        // 40 seconds of an hour is the one before.
        let offset = |t: Timestamp| u16::try_from((t - hour).as_secs()).unwrap();
        let mut p = chunk(ChartScope::Pipeline("orders".into()), hour, "e2");
        p.series.insert(
            "lag_seconds".into(),
            pts(&[(offset(t1), 4.0), (offset(t2), 6.0)]),
        );
        p.tables.insert(
            "public.orders".into(),
            [("commit_seconds".to_owned(), pts(&[(offset(t2), 0.5)]))].into(),
        );
        let mut n = chunk(ChartScope::Node("node-b".into()), hour, "i3");
        n.series
            .insert("cpu_cores".into(), pts(&[(offset(t1), 0.25)]));
        written(&charts, vec![p, n]).await;
        let (addr, _lone, _dir) =
            served_with("http://127.0.0.1:1", open(), |node| node.charts = charts).await;
        let (code, v) = json_of(
            addr,
            "GET",
            "/v1/history?pipeline=orders&series=lag_seconds",
        )
        .await;
        assert_eq!(code, 200, "{v}");
        let s = &v["series"][0];
        assert_eq!(
            (&s["pipeline"], &s["name"], &s["unit"]),
            (&json!("orders"), &json!("lag_seconds"), &json!("seconds"))
        );
        let values: Vec<f64> = s["points"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p[1].as_f64().unwrap())
            .collect();
        assert_eq!(values, [4.0, 6.0]);
        assert_eq!(v["step"], 15);
        let (_, v) = json_of(
            addr,
            "GET",
            "/v1/history?pipeline=orders&table=public.orders&series=commit_seconds",
        )
        .await;
        assert_eq!(v["series"][0]["table"], "public.orders");
        assert_eq!(v["series"][0]["points"][0][1], 0.5);
        // Another node's history: its process wrote it, any node reads it.
        let (_, v) = json_of(addr, "GET", "/v1/history?node=node-b").await;
        let names: Vec<&str> = v["series"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["memory_bytes", "cpu_cores", "lease_renew_seconds"]);
        assert_eq!(v["series"][1]["points"][0][1], 0.25);
        assert_eq!(v["series"][0]["points"], json!([]));
    }

    /// `table=*`: each table's series of every pipeline asked, in one read of the pipelines'
    /// chunks, each named by its pipeline and its table as the API names it.
    #[tokio::test]
    async fn every_table_s_series_are_read_at_once() {
        let (addr, lone, _dir) = served("http://127.0.0.1:1", open()).await;
        let now = Timestamp::now();
        let hour = data_avalanche_state::hour_of(now);
        let t = now - SignedDuration::from_secs(30);
        let hour = if t < hour {
            hour - SignedDuration::from_hours(1)
        } else {
            hour
        };
        let offset = u16::try_from((t - hour).as_secs()).unwrap();
        let mut p = chunk(ChartScope::Pipeline("orders".into()), hour, "e1");
        p.series.insert("lag_seconds".into(), pts(&[(offset, 3.0)]));
        for (table, n) in [("public.orders", 120.0), ("public.items", 7.0)] {
            p.tables.insert(
                table.into(),
                [("changes_per_minute".to_owned(), pts(&[(offset, n)]))].into(),
            );
        }
        written(&lone.node.charts, vec![p]).await;
        let (code, v) = json_of(addr, "GET", "/v1/history?table=*&series=changes_per_minute").await;
        assert_eq!(code, 200, "{v}");
        let got: Vec<(&str, &str, f64)> = v["series"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| {
                (
                    s["pipeline"].as_str().unwrap(),
                    s["table"].as_str().unwrap(),
                    s["points"][0][1].as_f64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            got,
            [
                ("orders", "public.items", 7.0),
                ("orders", "public.orders", 120.0)
            ]
        );
    }

    /// `table=*` names a MySQL pipeline's tables without their database, as the API names them,
    /// and a PostgreSQL pipeline's with their schema.
    #[tokio::test]
    async fn every_table_s_series_name_a_mysql_table_without_its_database() {
        let text = format!(
            "{}  billing:\n    id: billing\n    source:\n      type: mysql\n      host: db.example.com\n      db: shop\n      user: cdc\n      password: pw\n      mysql: {{ server_id: 1001 }}\n    tables:\n      include: [invoices]\n    sink:\n      type: delta\n      bucket: lake\n",
            crate::test_support::CONFIG.trim_start_matches('\n')
        );
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.yaml");
        std::fs::write(&file, &text).unwrap();
        let lone = lone_with(file, &text, Arc::new(ProcessEnv)).await;
        let a = api(open());
        a.node.set(lone.node.clone()).unwrap();
        let addr = serve(a).await;
        let now = Timestamp::now();
        let hour = data_avalanche_state::hour_of(now);
        let t = now - SignedDuration::from_secs(30);
        let hour = if t < hour {
            hour - SignedDuration::from_hours(1)
        } else {
            hour
        };
        let offset = u16::try_from((t - hour).as_secs()).unwrap();
        let mut chunks = Vec::new();
        for (pipeline, table, n) in [
            ("orders", "public.orders", 120.0),
            ("billing", "shop.invoices", 9.0),
        ] {
            let mut p = chunk(ChartScope::Pipeline(pipeline.into()), hour, "e1");
            p.tables.insert(
                table.into(),
                [("changes_per_minute".to_owned(), pts(&[(offset, n)]))].into(),
            );
            chunks.push(p);
        }
        written(&lone.node.charts, chunks).await;
        let (code, v) = json_of(addr, "GET", "/v1/history?table=*&series=changes_per_minute").await;
        assert_eq!(code, 200, "{v}");
        let mut got: Vec<(&str, &str)> = v["series"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| {
                (
                    s["pipeline"].as_str().unwrap(),
                    s["table"].as_str().unwrap(),
                )
            })
            .collect();
        got.sort();
        assert_eq!(got, [("billing", "invoices"), ("orders", "public.orders")]);
    }

    /// Past the retention nothing is shown, though storage still holds the day: the history's
    /// start is `kept_since`, and the range before it is Prometheus's.
    #[tokio::test]
    async fn nothing_older_than_the_retention_is_shown() {
        let (addr, lone, _dir) = served("http://127.0.0.1:1", open()).await;
        let now = Timestamp::now();
        let old = now - SignedDuration::from_hours(30);
        let hour = data_avalanche_state::hour_of(old);
        let mut p = chunk(ChartScope::Pipeline("orders".into()), hour, "e1");
        p.series.insert("lag_seconds".into(), pts(&[(0, 1.0)]));
        written(&lone.node.charts, vec![p]).await;
        let since = (now - SignedDuration::from_hours(31))
            .strftime("%Y-%m-%dT%H:%M:%SZ")
            .to_string();
        let (code, v) = json_of(
            addr,
            "GET",
            &format!("/v1/history?pipeline=orders&series=lag_seconds&since={since}"),
        )
        .await;
        assert_eq!(code, 200, "{v}");
        assert_eq!(v["series"][0]["points"], json!([]));
        let kept = v["kept_since"]
            .as_str()
            .unwrap()
            .parse::<Timestamp>()
            .unwrap();
        let expected = now - SignedDuration::from_hours(24);
        assert!((kept - expected).as_secs().abs() < 5, "{v}");
    }

    /// Every range query a fake Prometheus was asked: its form, and its `Authorization`.
    type Queries = Arc<std::sync::Mutex<Vec<(BTreeMap<String, String>, Option<String>)>>>;

    /// What a fake Prometheus has of `orders`.
    #[derive(Debug, Clone, Copy)]
    enum Has {
        /// A value at every step asked: 7, then 8, then 9.
        Every,
        /// A value (5) at each step asked after this time only: a pipeline younger than the
        /// retention.
        After(i64),
        /// No series at all.
        Nothing,
    }

    /// A fake Prometheus on a loopback port: it answers each range query `code` and, on 200,
    /// what it `has` of `orders` over the steps asked.
    async fn fake_prometheus(code: u16, has: Has) -> (String, Queries) {
        use axum::body::Bytes;
        use axum::http::HeaderMap;
        let asked: Queries = Arc::default();
        let seen = Arc::clone(&asked);
        let app = axum::Router::new().route(
            "/api/v1/query_range",
            axum::routing::post(move |headers: HeaderMap, body: Bytes| {
                let seen = Arc::clone(&seen);
                async move {
                    let form: BTreeMap<String, String> =
                        url::form_urlencoded::parse(&body).into_owned().collect();
                    let auth = headers
                        .get("authorization")
                        .map(|v| v.to_str().unwrap().to_owned());
                    let start: i64 = form["start"].parse().unwrap();
                    let end: i64 = form["end"].parse().unwrap();
                    let step: i64 = form["step"].trim_end_matches('s').parse().unwrap();
                    seen.lock().unwrap().push((form, auth));
                    let values: Vec<Value> = match has {
                        Has::Every => (start..=end)
                            .step_by(usize::try_from(step).unwrap())
                            .enumerate()
                            .map(|(i, t)| {
                                let v = ["7", "8"].get(i).copied().unwrap_or("9");
                                json!([t, v])
                            })
                            .collect(),
                        Has::After(born) => (start..=end)
                            .step_by(usize::try_from(step).unwrap())
                            .filter(|t| *t > born)
                            .map(|t| json!([t, "5"]))
                            .collect(),
                        Has::Nothing => Vec::new(),
                    };
                    let result = if values.is_empty() {
                        json!([])
                    } else {
                        json!([{ "metric": { "pipeline": "orders" }, "values": values }])
                    };
                    let answer = json!({
                        "status": "success",
                        "data": { "resultType": "matrix", "result": result },
                    });
                    match code {
                        200 => (StatusCode::OK, answer.to_string()),
                        c => (
                            StatusCode::from_u16(c).unwrap(),
                            "the TSDB is starting".to_owned(),
                        ),
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        (format!("http://{addr}"), asked)
    }

    /// node-a's API running [`crate::test_support::CONFIG`] with `globals.console.prometheus`
    /// at `url`.
    async fn served_prometheus(url: &str) -> (SocketAddr, Lone, tempfile::TempDir) {
        let text = crate::test_support::CONFIG.replace(
            "pipelines:\n",
            &format!(
                "  console:\n    prometheus: {{ url: \"{url}\", bearer_token: tok, extra_labels: {{ cluster: prod-eu }} }}\npipelines:\n"
            ),
        );
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.yaml");
        std::fs::write(&file, &text).unwrap();
        let lone = lone_with(file, &text, Arc::new(ProcessEnv)).await;
        let a = api(open());
        a.node.set(lone.node.clone()).unwrap();
        (serve(a).await, lone, dir)
    }

    /// A lag sample 30 s ago, in the history kept.
    async fn recent(charts: &Charts) -> i64 {
        let t = Timestamp::now() - SignedDuration::from_secs(30);
        let hour = data_avalanche_state::hour_of(t);
        let mut p = chunk(ChartScope::Pipeline("orders".into()), hour, "e1");
        let offset = u16::try_from((t - hour).as_secs()).unwrap();
        p.series.insert("lag_seconds".into(), pts(&[(offset, 2.0)]));
        written(charts, vec![p]).await;
        t.as_second()
    }

    fn since(hours: i64) -> String {
        (Timestamp::now() - SignedDuration::from_hours(hours))
            .strftime("%Y-%m-%dT%H:%M:%SZ")
            .to_string()
    }

    #[tokio::test]
    async fn a_pipeline_s_range_past_the_retention_comes_from_prometheus() {
        let (url, asked) = fake_prometheus(200, Has::Every).await;
        let (addr, lone, _dir) = served_prometheus(&url).await;
        let sampled = recent(&lone.node.charts).await;
        let (code, v) = json_of(
            addr,
            "GET",
            &format!("/v1/history?series=lag_seconds&since={}", since(30)),
        )
        .await;
        assert_eq!(code, 200, "{v}");
        let step = v["step"].as_i64().unwrap();
        assert_eq!(step, 75, "30 h at 1440 points, a multiple of 15 s");
        let timestamp = |name: &str| {
            v[name]
                .as_str()
                .unwrap()
                .parse::<Timestamp>()
                .unwrap()
                .as_second()
        };
        // The step `since` falls in, and the last step that ends by `kept_since`.
        let first = timestamp("since").div_euclid(step) * step;
        let last = timestamp("kept_since").div_euclid(step) * step - step;
        let s = &v["series"][0];
        assert_eq!(s["older"], "prometheus");
        let points = s["points"].as_array().unwrap();
        // Each value Prometheus gives at a step's end is the point of the step it ends, up to the
        // last step that ends by `kept_since`.
        let older = usize::try_from((last - first) / step + 1).unwrap();
        assert_eq!(
            &points[..2],
            [json!([first, 7.0]), json!([first + step, 8.0])]
        );
        assert_eq!(points[older - 1], json!([last, 9.0]));
        // The history kept follows, with nothing of Prometheus's in its steps.
        assert_eq!(
            points[older..],
            [json!([sampled.div_euclid(step) * step, 2.0])]
        );
        assert_eq!(v["prometheus"]["state"], "ok");
        let asked = asked.lock().unwrap();
        let (form, auth) = &asked[0];
        assert_eq!(auth.as_deref(), Some("Bearer tok"));
        assert_eq!(
            form["query"],
            r#"max by (pipeline) (max_over_time(data_avalanche_replication_lag_seconds{pipeline=~"orders",cluster="prod-eu"}[300s]))"#
        );
        assert_eq!(form["step"], "75s");
        // Evaluated at each step's end, one step past each point, over the whole range asked: a
        // series seen anywhere in it is one the labels match.
        assert_eq!(form["start"], (first + step).to_string());
        let until = timestamp("until").div_euclid(step) * step;
        assert_eq!(form["end"], (until + step).to_string());
    }

    /// A pipeline younger than the retention (or a cluster) has no series older than the history
    /// kept: nothing older, and Prometheus is fine.
    #[tokio::test]
    async fn a_pipeline_younger_than_the_retention_has_nothing_older() {
        // Created an hour after `kept_since`.
        let born = (Timestamp::now() - SignedDuration::from_hours(23)).as_second();
        let (url, _) = fake_prometheus(200, Has::After(born)).await;
        let (addr, lone, _dir) = served_prometheus(&url).await;
        recent(&lone.node.charts).await;
        let (code, v) = json_of(addr, "GET", &format!("/v1/history?since={}", since(30))).await;
        assert_eq!(code, 200, "{v}");
        let series = v["series"].as_array().unwrap();
        assert!(series.iter().all(|s| s["older"] == "prometheus"), "{v}");
        assert_eq!(series[0]["points"].as_array().unwrap().len(), 1, "{v}");
        assert_eq!(v["prometheus"]["state"], "ok", "{v}");
        assert_eq!(v["prometheus"]["error"], Value::Null);
    }

    /// A Prometheus that answers without a series of any pipeline asked (its `extra_labels` match
    /// none, or it doesn't scrape the nodes) is failing: the older range is marked.
    #[tokio::test]
    async fn a_prometheus_without_the_series_is_failing() {
        let (url, _) = fake_prometheus(200, Has::Nothing).await;
        let (addr, lone, _dir) = served_prometheus(&url).await;
        recent(&lone.node.charts).await;
        let (code, v) = json_of(addr, "GET", &format!("/v1/history?since={}", since(30))).await;
        assert_eq!(code, 200, "{v}");
        let series = v["series"].as_array().unwrap();
        assert_eq!(series.len(), 5);
        assert!(series.iter().all(|s| s["older"] == "failing"), "{v}");
        assert_eq!(series[0]["points"].as_array().unwrap().len(), 1);
        assert_eq!(v["prometheus"]["state"], "failing");
        assert_eq!(v["prometheus"]["error"], "no series for the labels");
    }

    /// Prometheus failing never fails the answer: the history kept is shown, and the older range
    /// is marked. A table's or a node's series aren't asked of it.
    #[tokio::test]
    async fn a_failing_prometheus_leaves_the_history_kept() {
        let (url, asked) = fake_prometheus(503, Has::Every).await;
        let (addr, lone, _dir) = served_prometheus(&url).await;
        recent(&lone.node.charts).await;
        let (_, v) = json_of(addr, "GET", "/v1/history?series=lag_seconds").await;
        assert_eq!(
            v["prometheus"]["state"], "unasked",
            "an hour is within the history"
        );
        assert!(v["series"][0].get("older").is_none());
        let (code, v) = json_of(
            addr,
            "GET",
            &format!("/v1/history?series=lag_seconds&since={}", since(30)),
        )
        .await;
        assert_eq!(code, 200, "{v}");
        assert_eq!(v["series"][0]["older"], "failing");
        assert_eq!(v["series"][0]["points"].as_array().unwrap().len(), 1);
        assert_eq!(v["prometheus"]["state"], "failing");
        assert!(
            v["prometheus"]["error"].as_str().unwrap().contains("503"),
            "{v}"
        );
        let before = asked.lock().unwrap().len();
        for q in ["node=node-a", "pipeline=orders&table=public.orders"] {
            let (_, v) =
                json_of(addr, "GET", &format!("/v1/history?{q}&since={}", since(30))).await;
            assert!(
                v["series"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|s| s["older"] == "not_in_prometheus"),
                "{v}"
            );
        }
        assert_eq!(asked.lock().unwrap().len(), before);
    }
}
