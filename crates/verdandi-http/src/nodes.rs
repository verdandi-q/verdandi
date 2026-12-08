use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::PathRejection;
use axum::extract::{Extension, Path, Query};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::oneshot;
use verdandi_core::chaos::Spec;

use crate::error::Fail;
use crate::hello::{Cluster, bearer_key};
use crate::route::Route;

#[derive(Clone, Debug, Serialize)]
pub struct NodeInfo {
    pub id: u64,
    pub address: String,
    pub member: bool,
    pub live: bool,
    pub draining: bool,
    pub stopping: bool,
    pub segments: usize,
}

pub enum Op {
    Info(u64),
    Drain,
    Accept(u64),
}

pub enum Reply {
    Info(Option<NodeInfo>),
    Done,
    Accept { ok: bool, quorum: bool },
}

pub type Ask = Box<dyn Fn(Op) -> oneshot::Receiver<Reply> + Send + Sync>;

fn node_id(path: Result<Path<String>, PathRejection>) -> Result<u64, Fail> {
    path.ok()
        .and_then(|Path(text)| text.parse().ok())
        .ok_or_else(|| {
            Fail::bad(
                "the node id is not a number",
                "use the id from GET /n/{node}",
            )
        })
}

async fn ask(cluster: &Cluster, op: Op) -> Result<Reply, Fail> {
    let down = || {
        Fail::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "the node does not answer",
            "retry later",
        )
    };
    let ask = cluster.ask.as_ref().ok_or_else(down)?;
    ask(op).await.map_err(|_| down())
}

fn gate(cluster: &Arc<Cluster>, headers: &HeaderMap) -> Result<Option<Route>, Fail> {
    bearer_key(cluster, headers)?;
    Route::of(Some(Extension(cluster.clone())), headers)
}

pub async fn get(
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    path: Result<Path<String>, PathRejection>,
) -> Result<Response, Fail> {
    gate(&cluster, &headers)?;
    let node = node_id(path)?;
    match ask(&cluster, Op::Info(node)).await? {
        Reply::Info(Some(info)) => Ok(Json(info).into_response()),
        _ => Err(Fail::new(
            StatusCode::NOT_FOUND,
            "this node does not know that node",
            "use an id from GET /",
        )),
    }
}

pub async fn drain(
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    path: Result<Path<String>, PathRejection>,
) -> Result<Response, Fail> {
    let route = gate(&cluster, &headers)?;
    let node = node_id(path)?;
    let me = route.as_ref().map_or(0, |r| r.me());
    if node == me {
        ask(&cluster, Op::Drain).await?;
        return Ok(Json(json!({ "drain": "started" })).into_response());
    }
    let hop = route.as_ref().is_some_and(|r| r.hop);
    let sent = match route {
        Some(route) if !hop => {
            route
                .call(
                    node,
                    Method::POST,
                    &format!("/n/{node}/drain"),
                    Default::default(),
                )
                .await
        }
        _ => None,
    };
    match sent {
        Some((status, body)) => {
            Ok((status, [(header::CONTENT_TYPE, "application/json")], body).into_response())
        }
        None => Err(Fail::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "the node cannot be reached",
            "send the request to the node itself, or retry later",
        )),
    }
}

pub async fn accept_loss(
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    path: Result<Path<String>, PathRejection>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Response, Fail> {
    gate(&cluster, &headers)?;
    let node = node_id(path)?;
    if query.get("confirm").map(String::as_str) != Some(node.to_string().as_str()) {
        return Err(Fail::bad(
            "confirm does not equal the node id",
            "send ?confirm={node} with the same id as the path",
        ));
    }
    match ask(&cluster, Op::Accept(node)).await? {
        Reply::Accept { ok: false, .. } => Err(Fail::new(
            StatusCode::CONFLICT,
            "the node is live in this node's view",
            "accept a loss only for a node that is gone for good",
        )),
        Reply::Accept { quorum: false, .. } => Ok(Json(json!({ "list": "waits" })).into_response()),
        _ => Ok(Json(json!({ "accepted": node })).into_response()),
    }
}

fn unknown_node() -> Fail {
    Fail::new(
        StatusCode::NOT_FOUND,
        "this node does not know that node",
        "use an id from GET /",
    )
}

fn no_chaos() -> Fail {
    Fail::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "chaos is not available on this node",
        "send the request to the node that runs the cluster runner",
    )
}

fn millis(value: Option<Duration>) -> Option<u64> {
    value.and_then(|duration| u64::try_from(duration.as_millis()).ok())
}

fn chaos_json(spec: &Spec) -> Value {
    json!({
        "chaos": spec.canonical(),
        "leader_loss_ms": millis(spec.leader_loss),
        "duplicate_percent": f64::from(spec.duplicate_bp) / 100.0,
        "ack_delay_ms": millis(spec.ack_delay),
        "fetch_drop_percent": f64::from(spec.fetch_drop_bp) / 100.0,
    })
}

pub async fn chaos_get(
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    path: Result<Path<String>, PathRejection>,
) -> Result<Response, Fail> {
    let route = gate(&cluster, &headers)?;
    let node = node_id(path)?;
    let me = route.as_ref().map_or(0, |r| r.me());
    if node != me {
        return Err(unknown_node());
    }
    let chaos = cluster.chaos.as_ref().ok_or_else(no_chaos)?;
    Ok(Json(chaos_json(&chaos.spec())).into_response())
}

pub async fn chaos_set(
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    path: Result<Path<String>, PathRejection>,
    body: Bytes,
) -> Result<Response, Fail> {
    let route = gate(&cluster, &headers)?;
    let node = node_id(path)?;
    let me = route.as_ref().map_or(0, |r| r.me());
    if node != me {
        return Err(unknown_node());
    }
    let chaos = cluster.chaos.as_ref().ok_or_else(no_chaos)?;
    let text = std::str::from_utf8(&body).map_err(|_| {
        Fail::bad(
            "the chaos spec is not UTF-8",
            "send name=value pairs, e.g. duplicate=1%",
        )
    })?;
    let spec = verdandi_core::chaos::parse(text)
        .map_err(|error| Fail::bad(error, "send name=value pairs, e.g. duplicate=1%"))?;
    chaos.set(spec);
    Ok(Json(chaos_json(&spec)).into_response())
}
