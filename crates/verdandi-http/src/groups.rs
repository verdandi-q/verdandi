use std::ops::Bound;

use async_graphql::SimpleObject;
use axum::Json;
use axum::body::Body;
use axum::extract::rejection::PathRejection;
use axum::extract::{Path, State};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::json;
use utoipa::ToSchema;
use verdandi_core::filter::Filter;
use verdandi_core::group::{Config, GroupStats, Push};
use verdandi_core::ids::MessageId;
use verdandi_core::names;

use crate::auth::hidden_group;
use crate::error::{ErrorBody, Fail, NAMES};
use crate::publish::{read, time_ms};
use crate::{Node, ready};
use verdandi_store::engine::{CONFIG_STRING_MAX, DRAIN_S, Handle};

const PUT_BODY: &str = r#"send {"from": time, "-7d", "now" or a message id} to replay, or {"redrive": "dead"} to deliver dead letters again"#;

const PATCH_BODY: &str = r#"change the stored filter, push target or push secret: {"where": "value.total > 100"}, {"push": "https://example.com/hook", "token": "s3cret", "secret": "s3cret"}, or {"where": null} to clear. An absent key keeps the stored value"#;

const FILTER_GRAMMAR: &str = r#"the filter grammar: comparisons such as value.total > 100, joined by and, or, not and parentheses; ~ means contains"#;

const PUSH_NEXT: &str = r#"give push as an absolute http or https address with a host, for example https://example.com/hook"#;

const PUSH_REFUSED_NEXT: &str = r#"the address is not allowed: give push as an ordinary host, not the metadata service, a link-local or an unspecified address, for example https://example.com/hook"#;

const TOKEN_NEXT: &str =
    r#"give push and token together: {"push": "https://example.com/hook", "token": "s3cret"}"#;

const SECRET_NEXT: &str = r#"give a secret with a push target, as 1 to 256 bytes: {"push": "https://example.com/hook", "secret": "s3cret"}"#;

const CONFIG_TOO_LONG_NEXT: &str = "push and token are at most 65535 bytes";

#[derive(Deserialize, ToSchema)]
#[schema(as = GroupPatch)]
#[serde(deny_unknown_fields)]
struct PatchBody {
    #[serde(default, deserialize_with = "deserialize_some", rename = "where")]
    filter: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_some")]
    push: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_some")]
    token: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_some")]
    secret: Option<Option<String>>,
}

fn deserialize_some<'de, T, D>(deserializer: D) -> Result<Option<T>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    T::deserialize(deserializer).map(Some)
}

fn config_json(config: &Config) -> serde_json::Value {
    json!({
        "where": config.filter,
        "push": config.push.as_ref().map(|push| push.url.clone()),
        "token": config.push.as_ref().is_some_and(|push| push.token.is_some()),
        "secret": config.push.as_ref().is_some_and(|push| push.secret.is_some()),
    })
}

pub(crate) fn push_host(url: &str) -> Option<(String, u16)> {
    let parsed = url::Url::parse(url).ok()?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }
    let host = match parsed.host()? {
        url::Host::Domain(domain) => domain.to_owned(),
        url::Host::Ipv4(ip) => ip.to_string(),
        url::Host::Ipv6(ip) => ip.to_string(),
    };
    Some((host, parsed.port_or_known_default()?))
}

#[derive(Deserialize, ToSchema)]
#[schema(as = GroupRequest)]
#[serde(deny_unknown_fields)]
struct Request {
    from: Option<String>,
    redrive: Option<String>,
}

const TARGET_S: f64 = 60.0;

pub(crate) fn drain_rate(stats: &GroupStats) -> f64 {
    stats.settled_60s as f64 / DRAIN_S as f64
}

fn desired_consumers(stats: &GroupStats) -> u64 {
    (stats.pending as f64 / (drain_rate(stats) * TARGET_S).max(1.0)).ceil() as u64
}

fn name(path: Result<Path<String>, PathRejection>) -> Result<String, Fail> {
    let Path(group) = path.map_err(|e| Fail::bad(e.body_text(), "check the group name"))?;
    if !names::valid_group(&group) {
        return Err(Fail::bad("the group name is not valid", NAMES));
    }
    Ok(group)
}

#[derive(Serialize, SimpleObject)]
pub(crate) struct Progress {
    pending: u64,
    in_flight: u64,
    dead: u64,
    oldest_age_s: f64,
    drain_rate: f64,
    desired_consumers: u64,
    provisional: bool,
    #[serde(rename = "where")]
    #[graphql(name = "where")]
    filter: Option<String>,
    push: Option<String>,
    token: bool,
    #[graphql(skip)]
    secret: bool,
}

pub(crate) async fn progress(handle: &Handle, group: String) -> Result<Progress, Fail> {
    let stats = handle
        .group_stats(group.clone())
        .await?
        .ok_or_else(hidden_group)?;
    let config = handle.config(group).await?.unwrap_or(Config {
        filter: None,
        push: None,
    });
    let oldest_age_s = stats
        .oldest_ms
        .map_or(0.0, |ms| handle.now_ms().saturating_sub(ms) as f64 / 1000.0);
    Ok(Progress {
        pending: stats.pending,
        in_flight: stats.in_flight,
        dead: stats.dead,
        oldest_age_s,
        drain_rate: drain_rate(&stats),
        desired_consumers: desired_consumers(&stats),
        provisional: stats.provisional,
        filter: config.filter,
        push: config.push.as_ref().map(|push| push.url.clone()),
        token: config
            .push
            .as_ref()
            .is_some_and(|push| push.token.is_some()),
        secret: config
            .push
            .as_ref()
            .is_some_and(|push| push.secret.is_some()),
    })
}

#[utoipa::path(
    get,
    path = "/g/{group}",
    summary = "Show the count of work of a group",
    params(("group" = String, Path, description = "The group name")),
    responses(
        (status = 200, description = "The counts", body = Object, example = json!({"pending": 0, "in_flight": 0, "dead": 0, "oldest_age_s": 0.0, "drain_rate": 0.0, "desired_consumers": 0, "provisional": false, "where": null, "push": null, "token": false, "secret": false})),
        (status = 400, description = "The request is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost", body = ErrorBody),
        (status = 404, description = "The group does not exist", body = ErrorBody),
        (status = 503, description = "The node is starting or stopping", body = ErrorBody),
    )
)]
pub async fn stats(
    State(node): State<Node>,
    path: Result<Path<String>, PathRejection>,
) -> Result<Response, Fail> {
    let handle = ready(&node)?;
    let group = name(path)?;
    Ok(Json(progress(handle, group).await?).into_response())
}

#[utoipa::path(
    put,
    path = "/g/{group}",
    summary = "Replay from a time, or redrive the dead letters",
    params(("group" = String, Path, description = "The group name")),
    request_body = Request,
    responses(
        (status = 200, description = "Done", body = Object, example = json!({})),
        (status = 400, description = "The request is not valid", body = ErrorBody),
        (status = 403, description = "A cross-origin or non-local request", body = ErrorBody),
        (status = 408, description = "The body did not arrive in 60 s", body = ErrorBody),
        (status = 404, description = "A redrive of a group that does not exist", body = ErrorBody),
        (status = 409, description = "A replay of the group is not yet durable", body = ErrorBody),
        (status = 503, description = "The node is starting or stopping", body = ErrorBody),
    )
)]
pub async fn put(
    State(node): State<Node>,
    path: Result<Path<String>, PathRejection>,
    body: Body,
) -> Result<Response, Fail> {
    let handle = ready(&node)?;
    let group = name(path)?;
    let body = read(body).await?;
    let request: Request =
        serde_json::from_slice(&body).map_err(|e| Fail::bad(e.to_string(), PUT_BODY))?;
    match (request.from, request.redrive) {
        (Some(from), None) if from == "now" => handle.replay_now(group).await?,
        (Some(from), None) => {
            let bound = bound(&from, handle.now_ms()).ok_or_else(|| {
                Fail::bad(
                    "from is not valid",
                    "give from as an RFC 3339 time, -7d, now or a message id",
                )
            })?;
            handle.replay(group, bound).await?;
        }
        (None, Some(target)) if target == "dead" => handle.redrive(group).await?,
        (None, Some(_)) => {
            return Err(Fail::bad(
                "redrive accepts only \"dead\"",
                r#"send {"redrive": "dead"}"#,
            ));
        }
        _ => return Err(Fail::bad("send exactly one of from and redrive", PUT_BODY)),
    }
    Ok(Json(json!({})).into_response())
}

#[utoipa::path(
    patch,
    path = "/g/{group}",
    summary = "Store a filter or a push target for the group",
    params(("group" = String, Path, description = "The group name")),
    request_body = PatchBody,
    responses(
        (status = 200, description = "The stored config", body = Object, example = json!({"where": "value.total > 100", "push": "https://example.com/hook", "token": true, "secret": true})),
        (status = 400, description = "The request is not valid", body = ErrorBody),
        (status = 403, description = "A cross-origin or non-local request", body = ErrorBody),
        (status = 404, description = "The group does not exist", body = ErrorBody),
        (status = 503, description = "The node is starting or stopping", body = ErrorBody),
    )
)]
pub async fn patch(
    State(node): State<Node>,
    path: Result<Path<String>, PathRejection>,
    body: Body,
) -> Result<Response, Fail> {
    let handle = ready(&node)?;
    let group = name(path)?;
    let body = read(body).await?;
    let request: PatchBody =
        serde_json::from_slice(&body).map_err(|e| Fail::bad(e.to_string(), PATCH_BODY))?;
    handle
        .group_stats(group.clone())
        .await?
        .ok_or_else(hidden_group)?;
    let stored = handle.config(group.clone()).await?.unwrap_or(Config {
        filter: None,
        push: None,
    });
    if let Some(Some(text)) = &request.filter {
        Filter::parse(text).map_err(|e| Fail::bad(e.message(), FILTER_GRAMMAR))?;
    }
    let too_long = request
        .push
        .as_ref()
        .and_then(Option::as_ref)
        .is_some_and(|url| url.len() > CONFIG_STRING_MAX)
        || request
            .token
            .as_ref()
            .and_then(Option::as_ref)
            .is_some_and(|token| token.len() > CONFIG_STRING_MAX);
    if too_long {
        return Err(Fail::bad("push or token is too long", CONFIG_TOO_LONG_NEXT));
    }
    if let Some(Some(url)) = &request.push {
        let (host, port) = push_host(url).ok_or_else(|| {
            Fail::bad(
                "push is not an absolute http or https address with a host",
                PUSH_NEXT,
            )
        })?;
        let resolved = tokio::net::lookup_host((host.as_str(), port))
            .await
            .map(|mut addrs| addrs.any(|addr| verdandi_core::push::refused(addr.ip(), &[])))
            .unwrap_or(false);
        if resolved {
            return Err(Fail::bad(
                "push points at an address that is not allowed",
                PUSH_REFUSED_NEXT,
            ));
        }
    }
    let filter = match &request.filter {
        Some(Some(text)) => Some(text.clone()),
        Some(None) => None,
        None => stored.filter.clone(),
    };
    let mut push = match &request.push {
        Some(Some(url)) => {
            let kept = stored.push.as_ref().filter(|push| &push.url == url);
            Some(Push {
                url: url.clone(),
                token: kept.and_then(|push| push.token.clone()),
                secret: kept.and_then(|push| push.secret.clone()),
            })
        }
        Some(None) => None,
        None => stored.push.clone(),
    };
    if let Some(token) = &request.token {
        match (token, push.as_mut()) {
            (Some(token), Some(target)) => target.token = Some(token.clone()),
            (None, Some(target)) => target.token = None,
            (Some(_), None) => return Err(Fail::bad("token needs a push target", TOKEN_NEXT)),
            (None, None) => {}
        }
    }
    if let Some(secret) = &request.secret {
        match (secret, push.as_mut()) {
            (Some(text), Some(target)) => {
                if !(1..=256).contains(&text.len()) {
                    return Err(Fail::bad("secret must be 1 to 256 bytes", SECRET_NEXT));
                }
                target.secret = Some(text.clone());
            }
            (None, Some(target)) => target.secret = None,
            (Some(_), None) => return Err(Fail::bad("secret needs a push target", SECRET_NEXT)),
            (None, None) => {}
        }
    }
    let stored = handle.configure(group, filter, push).await?;
    Ok(Json(config_json(&stored)).into_response())
}

#[utoipa::path(
    delete,
    path = "/g/{group}",
    summary = "Forget the group",
    params(("group" = String, Path, description = "The group name")),
    responses(
        (status = 200, description = "Forgotten", body = Object, example = json!({"deleted": "billing"})),
        (status = 400, description = "The request is not valid", body = ErrorBody),
        (status = 403, description = "A cross-origin or non-local request", body = ErrorBody),
        (status = 404, description = "The group does not exist", body = ErrorBody),
        (status = 503, description = "The node is starting or stopping", body = ErrorBody),
    )
)]
pub async fn forget(
    State(node): State<Node>,
    path: Result<Path<String>, PathRejection>,
) -> Result<Response, Fail> {
    let handle = ready(&node)?;
    let group = name(path)?;
    handle.forget(group.clone()).await?;
    Ok(Json(json!({ "deleted": group })).into_response())
}

pub(crate) fn bound(text: &str, now: u64) -> Option<Bound<MessageId>> {
    if let Ok(id) = text.parse::<MessageId>() {
        return Some(Bound::Excluded(id));
    }
    let ms = if let Some(age) = text.strip_prefix('-') {
        let age = u64::try_from(humantime::parse_duration(age).ok()?.as_millis()).ok()?;
        now.saturating_sub(age)
    } else {
        time_ms(text)?
    };
    MessageId::new(ms, 0, 0).map(Bound::Included)
}
