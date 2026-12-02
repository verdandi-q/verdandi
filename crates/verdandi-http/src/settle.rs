use axum::Json;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::rejection::PathRejection;
use axum::extract::{Extension, Path, State};
use axum::http::{HeaderMap, Method};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::json;
use serde_json::value::RawValue;
use utoipa::ToSchema;
use verdandi_core::ids::MessageId;
use verdandi_core::lease::{Bury, Nack, Receipt, Settle, SettleError};
use verdandi_store::engine::{Error, SettleBy};

use crate::error::{ErrorBody, Fail, full};
use crate::publish::{list, read};
use crate::push;
use crate::route::Route;
use crate::take::{LEASE_MAX_S, capped, seconds};
use crate::{Cluster, Node, ready};

const LOGGED_IDS: usize = 10;
const NOTIFY_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Deserialize, ToSchema)]
#[schema(as = SettleRequest)]
#[serde(deny_unknown_fields)]
struct Request<'a> {
    #[serde(default, deserialize_with = "list")]
    ack: Vec<String>,
    #[serde(default, deserialize_with = "list")]
    nack: Vec<NackRequest>,
    #[serde(default, deserialize_with = "list")]
    dead: Vec<DeadRequest>,
    #[schema(minimum = 1, maximum = 43200)]
    extend: Option<u64>,
    #[serde(default, borrow, deserialize_with = "present")]
    #[schema(value_type = Option<Object>)]
    reply: Option<Option<&'a RawValue>>,
}

fn present<'de, D>(deserializer: D) -> Result<Option<Option<&'de RawValue>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    <&RawValue>::deserialize(deserializer).map(|raw| Some(Some(raw)))
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
struct NackRequest {
    id: String,
    #[schema(minimum = 0, maximum = 43200)]
    delay: Option<u64>,
    error: Option<String>,
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
struct DeadRequest {
    id: String,
    error: Option<String>,
}

#[utoipa::path(
    post,
    path = "/r/{receipt}",
    summary = "Settle by id: ack, nack, dead, extend. An id not named stays leased.",
    description = "With reply, the settled message must be one awaitable message, and the reply JSON is published on its stream as the answer.",
    params(("receipt" = String, Path, description = "The receipt of the take reply")),
    request_body = Request,
    responses(
        (status = 200, description = "Settled", body = Object, example = json!({})),
        (status = 400, description = "The request is not valid", body = ErrorBody),
        (status = 403, description = "A cross-origin or non-local request", body = ErrorBody),
        (status = 408, description = "The body did not arrive in 60 s", body = ErrorBody),
        (status = 409, description = "The receipt is unknown or stale, or an id is not in it", body = ErrorBody),
        (status = 429, description = "The disk is full of unacked work", body = ErrorBody),
        (status = 503, description = "The node is starting or stopping", body = ErrorBody),
    )
)]
pub async fn settle(
    State(node): State<Node>,
    cluster: Option<Extension<Arc<Cluster>>>,
    headers: HeaderMap,
    path: Result<Path<String>, PathRejection>,
    body: Body,
) -> Result<Response, Fail> {
    let handle = ready(&node)?;
    let route = Route::of(cluster, &headers)?;
    let receipt = receipt(path)?;
    let body = read(body).await?;
    if let Some(route) = route.filter(|route| route.foreign(receipt)) {
        return route.settle(receipt, Method::POST, body).await;
    }
    let request: Request = serde_json::from_slice(&body).map_err(|e| {
        Fail::bad(
            e.to_string(),
            r#"send {"ack": [ids], "nack": [{"id", "delay", "error"}], "dead": [{"id", "error"}], "extend": seconds}"#,
        )
    })?;
    let extend = request.extend.map(|s| seconds(s, "extend")).transpose()?;
    let settle = Settle {
        ack: request
            .ack
            .iter()
            .map(|id| id_of(id))
            .collect::<Result<_, _>>()?,
        nack: request
            .nack
            .into_iter()
            .map(|n| {
                Ok(Nack {
                    id: id_of(&n.id)?,
                    delay_ms: n
                        .delay
                        .map(|s| capped(s, LEASE_MAX_S, "delay"))
                        .transpose()?
                        .map(|s| s * 1000),
                    error: n.error,
                })
            })
            .collect::<Result<_, Fail>>()?,
        dead: request
            .dead
            .into_iter()
            .map(|d| {
                Ok(Bury {
                    id: id_of(&d.id)?,
                    error: d.error,
                })
            })
            .collect::<Result<_, Fail>>()?,
        extend_ms: extend.map(|s| s * 1000),
    };
    let (kinds, count, first) = describe(&settle);
    let kinds = if request.reply.is_some() {
        format!("{kinds},reply")
    } else {
        kinds
    };
    let ids = first
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    match request.reply {
        Some(answer) => {
            let body = answer.map_or_else(|| b"null".to_vec(), |raw| raw.get().as_bytes().to_vec());
            let text = answer.map_or_else(|| "null".to_owned(), |raw| raw.get().to_owned());
            match handle
                .settle_reply(receipt, SettleBy::Ids(settle), body)
                .await
            {
                Ok(notify) => {
                    if let Some(url) = notify {
                        tokio::spawn(deliver_notify(url, text));
                    }
                    tracing::info!(%receipt, %kinds, count, %ids, "settle");
                    Ok(Json(json!({})).into_response())
                }
                Err(e @ Error::Refused(SettleError::Pressure)) => Err(full(handle, e).await),
                Err(e) => Err(e.into()),
            }
        }
        None => match handle.settle(receipt, SettleBy::Ids(settle)).await {
            Ok(()) => {
                tracing::info!(%receipt, %kinds, count, %ids, "settle");
                Ok(Json(json!({})).into_response())
            }
            Err(e @ Error::Refused(SettleError::Pressure)) => Err(full(handle, e).await),
            Err(e) => Err(e.into()),
        },
    }
}

#[utoipa::path(
    delete,
    path = "/r/{receipt}",
    summary = "Ack every message of the take",
    params(("receipt" = String, Path, description = "The receipt of the take reply")),
    responses(
        (status = 200, description = "Acked", body = Object, example = json!({})),
        (status = 400, description = "The request is not valid", body = ErrorBody),
        (status = 403, description = "A cross-origin or non-local request", body = ErrorBody),
        (status = 409, description = "The receipt is unknown or stale", body = ErrorBody),
        (status = 503, description = "The node is starting or stopping", body = ErrorBody),
    )
)]
pub async fn ack_all(
    State(node): State<Node>,
    cluster: Option<Extension<Arc<Cluster>>>,
    headers: HeaderMap,
    path: Result<Path<String>, PathRejection>,
) -> Result<Response, Fail> {
    let handle = ready(&node)?;
    let route = Route::of(cluster, &headers)?;
    let receipt = receipt(path)?;
    if let Some(route) = route.filter(|route| route.foreign(receipt)) {
        return route
            .settle(receipt, Method::DELETE, Default::default())
            .await;
    }
    handle.settle(receipt, SettleBy::All).await?;
    tracing::info!(%receipt, kinds = %"ack_all", ids = %"", "settle");
    Ok(Json(json!({})).into_response())
}

fn describe(settle: &Settle) -> (String, usize, Vec<MessageId>) {
    let kinds = [
        ("ack", !settle.ack.is_empty()),
        ("nack", !settle.nack.is_empty()),
        ("dead", !settle.dead.is_empty()),
        ("extend", settle.extend_ms.is_some()),
    ]
    .into_iter()
    .filter_map(|(kind, used)| used.then_some(kind))
    .collect::<Vec<_>>()
    .join(",");
    let count = settle.ack.len() + settle.nack.len() + settle.dead.len();
    let first = settle
        .ack
        .iter()
        .chain(settle.nack.iter().map(|n| &n.id))
        .chain(settle.dead.iter().map(|d| &d.id))
        .take(LOGGED_IDS)
        .copied()
        .collect();
    (kinds, count, first)
}

fn receipt(path: Result<Path<String>, PathRejection>) -> Result<Receipt, Fail> {
    let Path(text) = path.map_err(|e| Fail::bad(e.body_text(), "check the receipt"))?;
    text.parse().map_err(|_| {
        Fail::bad(
            format!("{text} is not a receipt"),
            "use the receipt that the take reply gives",
        )
    })
}

fn id_of(text: &str) -> Result<MessageId, Fail> {
    text.parse().map_err(|_| {
        Fail::bad(
            format!("{text} is not a message id"),
            "use the ids that the take reply gives",
        )
    })
}

async fn deliver_notify(url: String, body: String) {
    if let Some(reason) = push::refused_url(&url, None).await {
        tracing::warn!(%url, reason, "the notify target is refused");
        return;
    }
    let client = match reqwest::Client::builder()
        .timeout(NOTIFY_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
    {
        Ok(client) => client,
        Err(error) => {
            tracing::warn!(%url, %error, "the notify client did not start");
            return;
        }
    };
    match client
        .post(&url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await
    {
        Ok(response) if response.status().is_success() => {}
        Ok(response) => {
            tracing::warn!(%url, status = response.status().as_u16(), "the notify target refused the reply")
        }
        Err(error) => tracing::warn!(%url, %error, "the notify post failed"),
    }
}
