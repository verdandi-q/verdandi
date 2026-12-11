use std::ops::Bound;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{Extension, Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::Value;
use serde_json::json;
use serde_json::value::RawValue;
use tokio::sync::watch;
use verdandi_core::answers;
use verdandi_core::ids::MessageId;
use verdandi_store::engine::Handle;

use crate::error::{ErrorBody, Fail};
use crate::route::Route;
use crate::take::capped;
use crate::{Cluster, Node, reads, ready};

const WAIT_MAX_S: u64 = 60;
const SCAN_LIMIT: usize = 1000;
const SCAN_BYTES: usize = 1 << 20;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Wait {
    wait: Option<u64>,
}

#[utoipa::path(
    get,
    path = "/a/{handle}",
    summary = "The answer to an awaitable message",
    description = "Decode the handle that an await=reply publish gave and scan its stream after the message for an answer.",
    params(("handle" = String, Path, description = "The handle of the awaited message"), ("wait" = Option<u64>, Query, minimum = 0, maximum = 60, description = "Seconds to wait for the answer. Default 0.")),
    responses(
        (status = 200, description = "Answered", body = Object, example = json!({"answered": true, "message": {}})),
        (status = 204, description = "No answer yet. The Link header gives the next call."),
        (status = 400, description = "The request is not valid", body = ErrorBody),
        (status = 403, description = "A cross-origin or non-local request", body = ErrorBody),
        (status = 404, description = "The handle is not valid, or the awaited message does not exist", body = ErrorBody),
        (status = 503, description = "The node is starting or stopping, or a read failed", body = ErrorBody),
    )
)]
pub async fn answer(
    State(node): State<Node>,
    Extension(mut stopping): Extension<watch::Receiver<bool>>,
    cluster: Option<Extension<Arc<Cluster>>>,
    headers: HeaderMap,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<Wait>, QueryRejection>,
) -> Result<Response, Fail> {
    let handle = ready(&node)?;
    let route = Route::of(cluster, &headers)?;
    let Path(text) = path.map_err(|e| Fail::bad(e.body_text(), "check the handle"))?;
    let Some((stream, id)) = answers::decode(&text) else {
        return Err(hidden_answer());
    };
    let Query(wait) = query.map_err(|e| Fail::bad(e.body_text(), "check the query parameters"))?;
    let wait = capped(wait.wait.unwrap_or(0), WAIT_MAX_S, "wait")?;
    let probe = merged_hidden(handle, route.as_ref(), &stream, Bound::Included(id)).await?;
    let wanted = id.to_string();
    if !probe.iter().any(|(found, _)| *found == wanted) {
        return Err(hidden_answer());
    }
    let link = format!("</a/{text}?wait={wait}>; rel=\"next\"");
    let total = Duration::from_secs(wait);
    let deadline = tokio::time::Instant::now() + total;
    let mut applied = handle.applied();
    loop {
        let seen = applied.borrow_and_update().0;
        if let Some(message) = answered(handle, route.as_ref(), &stream, id, &text).await? {
            return Ok((
                StatusCode::OK,
                Json(json!({"answered": true, "message": message})),
            )
                .into_response());
        }
        loop {
            tokio::select! {
                changed = applied.changed() => if changed.is_err() {
                    return Ok((StatusCode::NO_CONTENT, [(header::LINK, link)]).into_response());
                },
                _ = tokio::time::sleep_until(deadline) => {
                    return Ok((StatusCode::NO_CONTENT, [(header::LINK, link)]).into_response());
                }
                _ = stopping.wait_for(|stop| *stop) => {
                    return Ok((StatusCode::NO_CONTENT, [(header::LINK, link)]).into_response());
                }
            }
            let now = applied.borrow_and_update();
            if now.0 != seen + 1 || now.1.iter().any(|s| s == &stream) {
                break;
            }
        }
    }
}

pub(crate) fn hidden_answer() -> Fail {
    Fail::new(
        StatusCode::NOT_FOUND,
        "no answer exists for this handle",
        "read the guide: GET / with Accept: text/plain",
    )
}

async fn merged_hidden(
    handle: &Handle,
    route: Option<&Route>,
    stream: &str,
    from: Bound<MessageId>,
) -> Result<Vec<reads::Item>, Fail> {
    reads::merged(handle, route, stream, from, SCAN_LIMIT)
        .await
        .map_err(|fail| {
            if fail.status() == StatusCode::NOT_FOUND {
                hidden_answer()
            } else {
                fail
            }
        })
}

async fn answered(
    handle: &Handle,
    route: Option<&Route>,
    stream: &str,
    after: MessageId,
    reply_to: &str,
) -> Result<Option<Box<RawValue>>, Fail> {
    let items = merged_hidden(handle, route, stream, Bound::Excluded(after)).await?;
    let mut bytes = 0usize;
    for (_, raw) in &items {
        let view = serde_json::from_str::<Value>(raw.get()).map_err(|e| {
            Fail::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                e.to_string(),
                "retry the request",
            )
        })?;
        if view["headers"].get("vd-reply-to").and_then(Value::as_str) == Some(reply_to) {
            return Ok(Some(raw.clone()));
        }
        bytes = bytes.saturating_add(raw.get().len());
        if bytes > SCAN_BYTES {
            break;
        }
    }
    Ok(None)
}
