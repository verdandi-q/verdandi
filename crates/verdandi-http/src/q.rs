use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::ops::Bound;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Extension, Query, State};
use axum::http::{HeaderMap, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::value::{RawValue, to_raw_value};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use utoipa::ToSchema;
use verdandi_core::auth::{Permission, Principal};
use verdandi_core::filter::Filter;
use verdandi_core::ids::{MessageId, SegmentId};
use verdandi_core::names;
use verdandi_store::engine::{Handle, JsonDoc, message_document};
use verdandi_store::index::{self, Location};
use verdandi_store::records::Message;

use crate::aggregate::{self, Work};
use crate::auth::hidden_stream;
use crate::error::{ErrorBody, Fail, NAMES};
use crate::groups::bound;
use crate::route::Route;
use crate::take::{View, limit, view_message};
use crate::{Cluster, Node, ready};

static SCANS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(2)));
const SCAN_DEADLINE: Duration = Duration::from_secs(5);
const REASK: Duration = Duration::from_secs(6);
const BATCH: usize = 64;

const FILTER_GRAMMAR: &str = r#"the filter grammar: comparisons such as value.total > 100, joined by and, or, not and parentheses; ~ means contains"#;

const RANGE_NEXT: &str = "give since and until as an RFC 3339 time, -7d, now or a message id";

const BUSY_NEXT: &str = "retry later, or narrow the range with since, until and asOf";

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Options {
    stream: String,
    #[serde(rename = "where")]
    filter: Option<String>,
    since: Option<String>,
    until: Option<String>,
    as_of: Option<String>,
    limit: Option<usize>,
    format: Option<String>,
    agg: Option<String>,
    #[serde(rename = "group_by")]
    group_by: Option<String>,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Answer {
    #[schema(value_type = Vec<View>)]
    pub(crate) messages: Vec<Box<RawValue>>,
    pub(crate) as_of: Option<String>,
    pub(crate) cost: u64,
    pub(crate) partial: Vec<Partial>,
    #[serde(skip)]
    #[schema(ignore)]
    pub(crate) hop: Option<Response>,
}

#[derive(Serialize, Clone, ToSchema)]
pub(crate) struct Partial {
    pub(crate) reason: &'static str,
    pub(crate) count: usize,
}

#[derive(Serialize, Deserialize)]
struct HopReply {
    segments: Vec<HopSegment>,
    held: Vec<String>,
    #[serde(rename = "asOf")]
    as_of: Option<String>,
    cost: BTreeMap<String, u64>,
    uncovered: usize,
    damaged: usize,
    limit: bool,
}

#[derive(Serialize, Deserialize)]
struct HopSegment {
    segment: String,
    rows: Vec<Box<RawValue>>,
}

#[derive(Deserialize)]
struct RowHead {
    id: String,
    stream: String,
}

#[utoipa::path(
    get,
    path = "/q",
    summary = "Search streams by name or pattern, with a filter and a time range",
    description = "Send a stream name or a pattern with *. A token needs the Read permission on each stream that the answer holds. Add agg for an aggregate answer from the local Parquet files, with an optional group_by. An aggregate answer is JSON, so it rejects format and limit, and it reports held and uncovered segments in partial.",
    params(
        ("stream" = String, Query, description = "A stream name, or a pattern such as orders* or *.dead.billing."),
        ("where" = Option<String>, Query, description = "A filter, such as value.total > 100."),
        ("since" = Option<String>, Query, description = "An RFC 3339 time, -7d, now or a message id. Default: 24 hours before until."),
        ("until" = Option<String>, Query, description = "An RFC 3339 time, -7d, now or a message id. Default: now."),
        ("asOf" = Option<String>, Query, description = "A full message id. Rows after it are left out."),
        ("limit" = Option<usize>, Query, minimum = 1, maximum = 10000, description = "Most messages. Default 100. A limit entry in partial says that more matched."),
        ("format" = Option<String>, Query, description = "json (default), ndjson or csv."),
        ("agg" = Option<String>, Query, description = "A comma-separated list such as count,sum(value.amount),min(value.x),max(value.x),avg(value.x). Gives an aggregate answer and rejects format and limit."),
        ("group_by" = Option<String>, Query, description = "One value or header field, such as value.kind. Needs agg. Gives one bucket per group."),
    ),
    responses(
        (status = 200, description = "The messages, the newest id as asOf, the byte cost and the partial list", body = Answer),
        (status = 400, description = "The request is not valid", body = ErrorBody),
        (status = 401, description = "The token is missing or it is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost, or the token does not allow this request", body = ErrorBody),
        (status = 503, description = "The node is starting or stopping, or the search is busy", body = ErrorBody),
    )
)]
pub async fn search(
    State(node): State<Node>,
    principal: Option<Extension<Principal>>,
    cluster: Option<Extension<Arc<Cluster>>>,
    headers: HeaderMap,
    uri: Uri,
    query: Result<Query<Options>, QueryRejection>,
) -> Result<Response, Fail> {
    let handle = ready(&node)?;
    let route = Route::of(cluster, &headers)?;
    let hop = route.as_ref().is_some_and(|route| route.hop);
    let Query(Options {
        stream,
        filter,
        since,
        until,
        as_of,
        limit: cap,
        format,
        agg,
        group_by,
    }) = query.map_err(|e| Fail::bad(e.body_text(), "check the query parameters"))?;
    if agg.is_some() && (format.is_some() || cap.is_some()) {
        return Err(Fail::bad(
            "an aggregate answer is JSON and has no row limit; drop format and limit",
            "send agg and an optional group_by only, with no format or limit",
        ));
    }
    let format = match format.as_deref() {
        None | Some("json") => Format::Json,
        Some("ndjson") => Format::Ndjson,
        Some("csv") => Format::Csv,
        Some(other) => {
            return Err(Fail::bad(
                format!("format {other} is not a reply format"),
                "search with format=json, format=ndjson or format=csv",
            ));
        }
    };
    let limit = limit(cap)?;
    let filter = filter.as_deref().map(parse_filter).transpose()?;
    let aggregates = match agg {
        Some(text) => {
            let aggs =
                verdandi_query::parse_aggs(&text).map_err(|e| Fail::bad(e.message(), e.next()))?;
            let group = group_by
                .as_deref()
                .map(verdandi_query::parse_group)
                .transpose()
                .map_err(|e| Fail::bad(e.message(), e.next()))?;
            if let Some(filter) = &filter {
                verdandi_query::agg::check_filter(&filter.expr())
                    .map_err(|e| Fail::bad(e.message(), e.next()))?;
            }
            Some((aggs, group))
        }
        None => {
            if group_by.is_some() {
                return Err(Fail::bad("group_by needs agg", "add agg, or drop group_by"));
            }
            None
        }
    };
    let (since_ms, until_ms) = window(since.as_deref(), until.as_deref(), handle.now_ms())?;
    let as_of = as_of.as_deref().map(parse_as_of).transpose()?;
    let granted = |name: &str| {
        principal
            .as_ref()
            .is_none_or(|p| p.0.allowed(Permission::Read, name))
    };
    let label = stream.clone();
    let streams = streams(handle, &stream, &granted).await?;
    if let Some((aggs, group)) = aggregates {
        let work = Work {
            handle: handle.clone(),
            streams,
            filter,
            since_ms,
            until_ms,
            as_of,
            aggs,
            group,
            label,
        };
        return match aggregate(handle.clone(), route, &granted, &uri, hop, work).await? {
            aggregate::Outcome::Envelope(response) => Ok(response),
            aggregate::Outcome::Reply(reply) => Ok(Json(reply).into_response()),
        };
    }
    let answer = rows(
        handle.clone(),
        route,
        &granted,
        &uri,
        hop,
        streams,
        filter,
        since_ms,
        until_ms,
        as_of,
        limit,
    )
    .await?;
    render(answer, format)
}

pub(crate) async fn aggregate(
    handle: Handle,
    route: Option<Route>,
    granted: &(dyn Fn(&str) -> bool + Sync),
    uri: &Uri,
    hop: bool,
    work: Work,
) -> Result<aggregate::Outcome, Fail> {
    let work = Work { handle, ..work };
    let mut local = run_local(work.clone()).await?;
    if hop {
        return Ok(aggregate::Outcome::Envelope(aggregate::envelope(&local)));
    }
    let mut peers = Vec::new();
    let mut failed_peers = 0usize;
    let route = route.as_ref().filter(|route| !route.hop);
    if let Some(route) = route {
        let path = hop_path(uri, work.since_ms, work.until_ms, None);
        for (id, body) in route.ask_all(&path).await {
            match aggregate::peer(body.as_deref()) {
                Some(peer) => peers.push((id, peer)),
                None => failed_peers += 1,
            }
        }
    }
    let horizon = aggregate::horizon(&local, &peers, granted);
    let bound = as_of_bound(work.as_of, horizon);
    let mut stale = 0usize;
    if let Some(bound) = bound {
        let local_above = aggregate::kept(&local.segments, granted)
            && local
                .as_of
                .as_deref()
                .and_then(|text| text.parse::<MessageId>().ok())
                .is_some_and(|id| id > bound);
        let peer_above = peers.iter().any(|(_, peer)| above(peer, bound));
        if local_above || peer_above {
            if local_above {
                let capped = Work {
                    as_of: Some(bound),
                    ..work.clone()
                };
                let (kept, lost) = refill(local, run_local(capped)).await;
                local = kept;
                stale = lost;
            }
            if let Some(route) = route {
                let capped_path = hop_path(uri, work.since_ms, work.until_ms, Some(bound));
                let asks = peers
                    .iter()
                    .filter(|(_, peer)| above(peer, bound))
                    .map(|(id, _)| (*id, route.ask_one(*id, &capped_path)))
                    .collect();
                let mut answered: BTreeMap<u64, Option<Bytes>> =
                    reasked(asks).await.into_iter().collect();
                let mut bounded = Vec::with_capacity(peers.len());
                for (id, peer) in peers {
                    if above(&peer, bound) {
                        match answered.remove(&id) {
                            Some(Some(body)) => match aggregate::peer(Some(&body)) {
                                Some(peer) => bounded.push((id, peer)),
                                None => failed_peers += 1,
                            },
                            _ => failed_peers += 1,
                        }
                    } else {
                        bounded.push((id, peer));
                    }
                }
                peers = bounded;
            }
        }
    }
    let peers: Vec<_> = peers.into_iter().map(|(_, peer)| peer).collect();
    let work = Work {
        as_of: bound,
        ..work
    };
    aggregate::answer(local, peers, failed_peers, stale, &work, granted)
        .map(aggregate::Outcome::Reply)
}

fn above(peer: &aggregate::PeerAgg, bound: MessageId) -> bool {
    peer.as_of
        .as_deref()
        .and_then(|text| text.parse::<MessageId>().ok())
        .is_some_and(|id| id > bound)
}

async fn refill<F>(first: aggregate::Local, run: F) -> (aggregate::Local, usize)
where
    F: Future<Output = Result<aggregate::Local, Fail>>,
{
    match run.await {
        Ok(local) => (local, 0),
        Err(_) => (first, 1),
    }
}

async fn reasked<F>(asks: Vec<(u64, F)>) -> Vec<(u64, Option<Bytes>)>
where
    F: Future<Output = Option<Bytes>>,
{
    let deadline = Instant::now() + REASK;
    join_all(asks.into_iter().map(|(id, ask)| async move {
        (
            id,
            tokio::time::timeout_at(deadline, ask).await.ok().flatten(),
        )
    }))
    .await
}

fn as_of_bound(request: Option<MessageId>, horizon: Option<MessageId>) -> Option<MessageId> {
    match (request, horizon) {
        (Some(request), Some(horizon)) => Some(request.min(horizon)),
        (Some(request), None) => Some(request),
        (None, horizon) => horizon,
    }
}

async fn run_local(work: Work) -> Result<aggregate::Local, Fail> {
    tokio::time::timeout(Duration::from_millis(4000), aggregate::local(work))
        .await
        .map_err(|_| {
            Fail::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "the aggregate ran past its deadline",
                BUSY_NEXT,
            )
        })?
}

// allow: the row query keeps the parsed request fields explicit for the one shared path
#[allow(clippy::too_many_arguments)]
pub(crate) async fn rows(
    handle: Handle,
    route: Option<Route>,
    granted: &(dyn Fn(&str) -> bool + Sync),
    uri: &Uri,
    hop: bool,
    streams: Vec<String>,
    filter: Option<Filter>,
    since_ms: u64,
    until_ms: u64,
    as_of: Option<MessageId>,
    limit: usize,
) -> Result<Answer, Fail> {
    let local = if streams.is_empty() {
        Local::default()
    } else {
        let led = handle.led().await?;
        let deadline = Instant::now() + SCAN_DEADLINE;
        let permit =
            match tokio::time::timeout_at(deadline, Arc::clone(&SCANS).acquire_owned()).await {
                Ok(Ok(permit)) => Arc::new(permit),
                _ => {
                    return Err(Fail::new(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "the node is at its search cap",
                        BUSY_NEXT,
                    ));
                }
            };
        let effective_until = as_of.map_or(until_ms, |id| id.ms().min(until_ms));
        let work = Scan {
            handle: handle.clone(),
            streams,
            filter,
            as_of,
            since_ms,
            until_ms: effective_until,
            limit,
            led,
            permit,
        };
        match tokio::time::timeout_at(deadline, scan(work)).await {
            Ok(outcome) => outcome?,
            Err(_) => {
                return Err(Fail::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "the search ran past its deadline",
                    BUSY_NEXT,
                ));
            }
        }
    };
    if hop {
        return Ok(Answer {
            messages: Vec::new(),
            as_of: None,
            cost: 0,
            partial: Vec::new(),
            hop: Some(Json(self::hop(&local)?).into_response()),
        });
    }
    let replies = match route.as_ref() {
        Some(route) if !route.hop => {
            let path = hop_path(uri, since_ms, until_ms, None);
            route
                .ask_all(&path)
                .await
                .into_iter()
                .map(|(id, body)| {
                    let reply =
                        body.and_then(|body| serde_json::from_slice::<HopReply>(&body).ok());
                    (id, reply)
                })
                .collect()
        }
        _ => Vec::new(),
    };
    merge(local, replies, granted, limit)
}

fn ms(text: &str, now: u64) -> Result<u64, Fail> {
    if text == "now" {
        return Ok(now);
    }
    bound(text, now)
        .map(|b| match b {
            Bound::Included(id) => id.ms(),
            Bound::Excluded(id) => id.ms(),
            Bound::Unbounded => now,
        })
        .ok_or_else(|| Fail::bad("the time is not valid", RANGE_NEXT))
}

pub(crate) fn parse_filter(text: &str) -> Result<Filter, Fail> {
    Filter::parse(text).map_err(|e| Fail::bad(e.message(), FILTER_GRAMMAR))
}

pub(crate) fn parse_as_of(text: &str) -> Result<MessageId, Fail> {
    text.parse::<MessageId>().map_err(|_| {
        Fail::bad(
            "asOf is not a message id",
            "give asOf as a full message id, such as the id of a read or a publish",
        )
    })
}

pub(crate) fn window(
    since: Option<&str>,
    until: Option<&str>,
    now: u64,
) -> Result<(u64, u64), Fail> {
    let until_ms = match until {
        None => now,
        Some(text) => ms(text, now)?,
    };
    let since_ms = match since {
        None => until_ms.saturating_sub(86_400_000),
        Some(text) => ms(text, now)?,
    };
    if since_ms > until_ms {
        return Err(Fail::bad("since is after until", RANGE_NEXT));
    }
    Ok((since_ms, until_ms))
}

pub(crate) async fn streams(
    handle: &Handle,
    stream: &str,
    granted: &(dyn Fn(&str) -> bool + Sync),
) -> Result<Vec<String>, Fail> {
    let pattern = stream.contains('*');
    if pattern && !names::valid_pattern(stream) {
        return Err(Fail::bad("the stream pattern is not valid", NAMES));
    }
    if !pattern && !names::valid_name(stream) {
        return Err(Fail::bad("the stream name is not valid", NAMES));
    }
    if pattern {
        let all = handle.streams().await?;
        Ok(all
            .into_iter()
            .filter(|name| names::search_matches(stream, name) && granted(name))
            .collect())
    } else if granted(stream) {
        Ok(vec![stream.to_owned()])
    } else {
        Err(hidden_stream(stream))
    }
}

fn hop_path(uri: &Uri, since_ms: u64, until_ms: u64, as_of: Option<MessageId>) -> String {
    let mut parts: Vec<String> = uri
        .query()
        .map(|query| {
            query
                .split('&')
                .filter(|part| {
                    let name = part.split('=').next().unwrap_or(part);
                    name != "since" && name != "until" && !(as_of.is_some() && name == "asOf")
                })
                .map(ToOwned::to_owned)
                .collect()
        })
        .unwrap_or_default();
    if let Some(id) = as_of {
        parts.push(format!("asOf={id}"));
    }
    for (name, ms) in [("since", since_ms), ("until", until_ms)] {
        if let Some(id) = MessageId::new(ms, 0, 0) {
            parts.push(format!("{name}={id}"));
        }
    }
    let path = uri.path();
    if parts.is_empty() {
        path.to_owned()
    } else {
        format!("{path}?{}", parts.join("&"))
    }
}

fn reply(
    messages: Vec<Box<RawValue>>,
    as_of: Option<String>,
    cost: u64,
    partial: &[Partial],
) -> Response {
    Json(Answer {
        messages,
        as_of,
        cost,
        partial: partial.to_vec(),
        hop: None,
    })
    .into_response()
}

#[derive(Clone, Copy)]
enum Format {
    Json,
    Ndjson,
    Csv,
}

const CSV_HEADER: &str = "id,stream,at,attempt,headers,encoding,value\r\n";

enum Accum {
    Json(Vec<Box<RawValue>>),
    Ndjson(String),
    Csv(String),
}

impl Accum {
    fn new(format: Format) -> Self {
        match format {
            Format::Json => Accum::Json(Vec::new()),
            Format::Ndjson => Accum::Ndjson(String::new()),
            Format::Csv => Accum::Csv(CSV_HEADER.to_owned()),
        }
    }

    fn push(&mut self, raw: Box<RawValue>) -> Result<(), Fail> {
        match self {
            Accum::Json(messages) => messages.push(raw),
            Accum::Ndjson(lines) => {
                lines.push_str(raw.get());
                lines.push('\n');
            }
            Accum::Csv(rows) => rows.push_str(&csv_row(&csv_from_raw(&raw)?)),
        }
        Ok(())
    }

    fn answer(self, as_of: Option<String>, cost: u64, partial: &[Partial]) -> Response {
        match self {
            Accum::Json(messages) => reply(messages, as_of, cost, partial),
            Accum::Ndjson(body) => streamed("application/x-ndjson", body, as_of, cost, partial),
            Accum::Csv(body) => streamed("text/csv; charset=utf-8", body, as_of, cost, partial),
        }
    }
}

#[derive(Deserialize)]
struct CsvRow {
    id: String,
    stream: String,
    at: String,
    #[serde(default)]
    attempt: u32,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default)]
    value: Option<serde_json::Value>,
    #[serde(default)]
    value_base64: Option<String>,
}

fn csv_from_raw(raw: &RawValue) -> Result<[String; 7], Fail> {
    let row: CsvRow = serde_json::from_str(raw.get()).map_err(serde_fail)?;
    let (encoding, value) = match row.value {
        Some(serde_json::Value::String(text)) => ("text", text),
        Some(value) => ("json", serde_json::to_string(&value).map_err(serde_fail)?),
        None => match row.value_base64 {
            Some(encoded) => ("base64", encoded),
            None => ("text", String::new()),
        },
    };
    Ok([
        row.id,
        row.stream,
        row.at,
        row.attempt.to_string(),
        serde_json::to_string(&row.headers).map_err(serde_fail)?,
        encoding.to_owned(),
        value,
    ])
}

fn serde_fail(e: serde_json::Error) -> Fail {
    Fail::new(
        StatusCode::INTERNAL_SERVER_ERROR,
        e.to_string(),
        "retry the request",
    )
}

fn streamed(
    content_type: &'static str,
    body: String,
    as_of: Option<String>,
    cost: u64,
    partial: &[Partial],
) -> Response {
    let mut counts = String::new();
    for name in ["peer", "duplicate", "held", "uncovered", "damaged", "limit"] {
        if !counts.is_empty() {
            counts.push(',');
        }
        let count = partial
            .iter()
            .find(|reason| reason.reason == name)
            .map_or(0, |reason| reason.count);
        counts.push_str(&format!("{name}={count}"));
    }
    (
        StatusCode::OK,
        [
            ("verdandi-asof", as_of.unwrap_or_default()),
            ("verdandi-cost", cost.to_string()),
            ("verdandi-partial", counts),
        ],
        [(header::CONTENT_TYPE, content_type)],
        body,
    )
        .into_response()
}

fn csv_row(fields: &[String]) -> String {
    let mut row = String::new();
    for (index, field) in fields.iter().enumerate() {
        if index > 0 {
            row.push(',');
        }
        if field.contains([',', '"', '\r', '\n']) {
            row.push('"');
            row.push_str(&field.replace('"', "\"\""));
            row.push('"');
        } else {
            row.push_str(field);
        }
    }
    row.push_str("\r\n");
    row
}

struct Scan {
    handle: Handle,
    streams: Vec<String>,
    filter: Option<Filter>,
    as_of: Option<MessageId>,
    since_ms: u64,
    until_ms: u64,
    limit: usize,
    led: Option<BTreeSet<SegmentId>>,
    permit: Arc<OwnedSemaphorePermit>,
}

#[derive(Default)]
struct Local {
    rows: Vec<(SegmentId, String, Message)>,
    answered: BTreeSet<SegmentId>,
    held: BTreeSet<SegmentId>,
    uncovered: BTreeSet<SegmentId>,
    as_of: Option<MessageId>,
    cost: BTreeMap<String, u64>,
    damaged: usize,
    limited: bool,
}

async fn scan(work: Scan) -> Result<Local, Fail> {
    let mut local = Local::default();
    let mut kept = BTreeMap::<String, (SegmentId, String, Message)>::new();
    let mut cursor = None;
    let mut tombstones = BTreeMap::<String, MessageId>::new();
    loop {
        let batch = work
            .handle
            .candidates(
                work.streams.clone(),
                work.since_ms,
                work.until_ms,
                work.filter.clone(),
                cursor,
                BATCH,
            )
            .await?;
        local.uncovered.extend(batch.uncovered.iter().copied());
        for (stream, up_to) in batch.tombstones {
            tombstones
                .entry(stream)
                .and_modify(|e| *e = (*e).max(up_to))
                .or_insert(up_to);
        }
        for run in &batch.runs {
            local.held.insert(run.start.segment);
        }
        let runs = batch
            .runs
            .into_iter()
            .filter(|run| {
                work.led
                    .as_ref()
                    .is_none_or(|led| led.contains(&run.start.segment))
            })
            .collect();
        let read = Batch {
            runs,
            tombstones: tombstones.clone(),
            filter: work.filter.clone(),
            as_of: work.as_of,
            since_ms: work.since_ms,
            until_ms: work.until_ms,
            limit: work.limit,
        };
        let permit = Arc::clone(&work.permit);
        let outcome = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            read_batch(read)
        })
        .await;
        let read = match outcome {
            Ok(outcome) => outcome,
            Err(_) => {
                return Err(Fail::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "the search task did not finish",
                    "retry the request",
                ));
            }
        };
        for (stream, bytes) in read.cost {
            *local.cost.entry(stream).or_default() += bytes;
        }
        local.damaged += read.damaged;
        local.limited |= read.limited;
        local.as_of = local.as_of.max(read.newest);
        local.answered.extend(read.answered);
        for (segment, stream, message) in read.rows {
            kept.insert(message.id.to_string(), (segment, stream, message));
        }
        while kept.len() > work.limit {
            kept.pop_last();
            local.limited = true;
        }
        match batch.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    local.rows = kept.into_values().collect();
    Ok(local)
}

fn hop(local: &Local) -> Result<HopReply, Fail> {
    let mut grouped = BTreeMap::<SegmentId, Vec<Box<RawValue>>>::new();
    for (segment, stream, message) in &local.rows {
        let view = view_message(message.id, stream, 0, message);
        grouped
            .entry(*segment)
            .or_default()
            .push(to_raw_value(&view).map_err(serde_fail)?);
    }
    let segments = local
        .answered
        .iter()
        .map(|segment| {
            Ok(HopSegment {
                segment: segment.to_string(),
                rows: grouped.remove(segment).unwrap_or_default(),
            })
        })
        .collect::<Result<Vec<_>, Fail>>()?;
    Ok(HopReply {
        segments,
        held: local.held.iter().map(ToString::to_string).collect(),
        as_of: local.as_of.map(|id| id.to_string()),
        cost: local.cost.clone(),
        uncovered: local.uncovered.len(),
        damaged: local.damaged,
        limit: local.limited,
    })
}

fn merge(
    local: Local,
    replies: Vec<(u64, Option<HopReply>)>,
    granted: &dyn Fn(&str) -> bool,
    limit: usize,
) -> Result<Answer, Fail> {
    let Local {
        rows: local_rows,
        answered,
        held: local_held,
        uncovered: local_uncovered,
        as_of: local_as_of,
        cost: local_cost,
        damaged: local_damaged,
        limited: local_limited,
    } = local;
    let mut rows = BTreeMap::<String, Box<RawValue>>::new();
    for (_, stream, message) in &local_rows {
        let view = view_message(message.id, stream, 0, message);
        let raw = to_raw_value(&view).map_err(serde_fail)?;
        rows.insert(message.id.to_string(), raw);
    }
    let mut seen = answered;
    let mut held = local_held;
    let mut as_of = local_as_of;
    let mut cost = BTreeMap::<String, u64>::new();
    for (stream, bytes) in local_cost {
        if granted(&stream) {
            *cost.entry(stream).or_default() += bytes;
        }
    }
    let mut uncovered = local_uncovered.len();
    let mut damaged = local_damaged;
    let mut limited = local_limited;
    let mut peers = 0usize;
    let mut duplicates = 0usize;
    for (_, reply) in replies {
        let Some(reply) = reply else {
            peers += 1;
            continue;
        };
        for text in reply.held {
            if let Ok(segment) = text.parse::<SegmentId>() {
                held.insert(segment);
            }
        }
        uncovered = uncovered.saturating_add(reply.uncovered);
        damaged = damaged.saturating_add(reply.damaged);
        limited |= reply.limit;
        if let Some(id) = reply.as_of.and_then(|text| text.parse::<MessageId>().ok()) {
            as_of = Some(as_of.map_or(id, |current| current.min(id)));
        }
        for (stream, bytes) in reply.cost {
            if granted(&stream) {
                *cost.entry(stream).or_default() += bytes;
            }
        }
        for part in reply.segments {
            let Ok(segment) = part.segment.parse::<SegmentId>() else {
                peers += 1;
                continue;
            };
            if !seen.insert(segment) {
                duplicates += 1;
                continue;
            }
            for raw in part.rows {
                let Ok(head) = serde_json::from_str::<RowHead>(raw.get()) else {
                    continue;
                };
                if !granted(&head.stream) {
                    continue;
                }
                rows.insert(head.id, raw);
            }
        }
    }
    if let Some(horizon) = as_of {
        rows.retain(|text, _| text.parse::<MessageId>().is_ok_and(|id| id <= horizon));
    }
    let mut rows: Vec<Box<RawValue>> = rows.into_values().collect();
    if rows.len() > limit {
        rows.truncate(limit);
        limited = true;
    }
    let mut partial = Vec::new();
    for (reason, count) in [
        ("peer", peers),
        ("duplicate", duplicates),
        ("held", held.difference(&seen).count()),
        ("uncovered", uncovered),
        ("damaged", damaged),
        ("limit", usize::from(limited)),
    ] {
        if count > 0 {
            partial.push(Partial { reason, count });
        }
    }
    Ok(Answer {
        messages: rows,
        as_of: as_of.map(|id| id.to_string()),
        cost: cost.values().sum(),
        partial,
        hop: None,
    })
}

fn render(answer: Answer, format: Format) -> Result<Response, Fail> {
    let Answer {
        messages,
        as_of,
        cost,
        partial,
        hop,
    } = answer;
    if let Some(response) = hop {
        return Ok(response);
    }
    let mut accum = Accum::new(format);
    for raw in messages {
        accum.push(raw)?;
    }
    Ok(accum.answer(as_of, cost, &partial))
}

struct Batch {
    runs: Vec<Location>,
    tombstones: BTreeMap<String, MessageId>,
    filter: Option<Filter>,
    as_of: Option<MessageId>,
    since_ms: u64,
    until_ms: u64,
    limit: usize,
}

struct Read {
    answered: BTreeSet<SegmentId>,
    cost: BTreeMap<String, u64>,
    damaged: usize,
    limited: bool,
    newest: Option<MessageId>,
    rows: Vec<(SegmentId, String, Message)>,
}

fn read_batch(batch: Batch) -> Read {
    let mut answered = BTreeSet::new();
    let mut cost = BTreeMap::new();
    let mut damaged = 0usize;
    let mut limited = false;
    let mut newest = None;
    let mut kept = BTreeMap::<String, (SegmentId, String, Message)>::new();
    for location in batch.runs {
        *cost.entry(location.run.stream.clone()).or_default() += u64::from(location.run.len);
        answered.insert(location.start.segment);
        let messages = match index::read(&location) {
            Ok(messages) => messages,
            Err(_) => {
                damaged += 1;
                continue;
            }
        };
        let stream = location.run.stream.as_str();
        let tombstone = batch.tombstones.get(stream);
        for message in messages {
            if tombstone.is_some_and(|up_to| message.id <= *up_to) {
                continue;
            }
            if batch.as_of.is_some_and(|horizon| message.id > horizon) {
                continue;
            }
            if message.id.ms() < batch.since_ms || message.id.ms() > batch.until_ms {
                continue;
            }
            newest = newest.max(Some(message.id));
            let doc = message_document(message.id, stream, 0, &message.headers, &message.value);
            let keep = batch
                .filter
                .as_ref()
                .is_none_or(|f| f.matches(&JsonDoc(doc)));
            if keep {
                kept.insert(
                    message.id.to_string(),
                    (location.start.segment, stream.to_owned(), message),
                );
                if kept.len() > batch.limit {
                    kept.pop_last();
                    limited = true;
                }
            }
        }
    }
    Read {
        answered,
        cost,
        damaged,
        limited,
        newest,
        rows: kept.into_values().collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use verdandi_core::Timing;

    fn id(incarnation: u64, counter: u16) -> MessageId {
        MessageId::new(1, incarnation, counter).unwrap()
    }

    fn segment(incarnation: u64, seq: u32) -> SegmentId {
        SegmentId { incarnation, seq }
    }

    fn message(id: MessageId, value: &[u8]) -> Message {
        Message {
            position: 0,
            id,
            timing: Timing::default(),
            origin: None,
            headers: Vec::new(),
            value: value.to_vec(),
        }
    }

    fn reply() -> HopReply {
        HopReply {
            segments: Vec::new(),
            held: Vec::new(),
            as_of: None,
            cost: BTreeMap::new(),
            uncovered: 0,
            damaged: 0,
            limit: false,
        }
    }

    fn head(id: MessageId, stream: &str) -> Box<RawValue> {
        to_raw_value(&json!({ "id": id.to_string(), "stream": stream })).unwrap()
    }

    fn ids(merged: &Answer) -> Vec<String> {
        merged
            .messages
            .iter()
            .map(|raw| serde_json::from_str::<RowHead>(raw.get()).unwrap().id)
            .collect()
    }

    fn reason(merged: &Answer, wanted: &str) -> Option<usize> {
        merged
            .partial
            .iter()
            .find(|part| part.reason == wanted)
            .map(|part| part.count)
    }

    #[test]
    fn the_reply_bound_is_the_request_and_responder_minimum() {
        let low = id(1, 1);
        let high = id(1, 2);
        assert_eq!(as_of_bound(Some(high), Some(low)), Some(low));
        assert_eq!(as_of_bound(Some(low), Some(high)), Some(low));
        assert_eq!(as_of_bound(Some(high), None), Some(high));
        assert_eq!(as_of_bound(None, Some(low)), Some(low));
        assert_eq!(as_of_bound(None, None), None);
    }

    #[test]
    fn a_duplicate_segment_keeps_the_first_rows() {
        let owned = segment(1, 1);
        let first = id(1, 1);
        let second = id(1, 2);
        let mut a = reply();
        a.segments.push(HopSegment {
            segment: owned.to_string(),
            rows: vec![head(first, "orders")],
        });
        let mut b = reply();
        b.segments.push(HopSegment {
            segment: owned.to_string(),
            rows: vec![head(second, "orders")],
        });
        let merged = merge(
            Local::default(),
            vec![(1, Some(a)), (2, Some(b))],
            &|_| true,
            10,
        )
        .unwrap();
        assert_eq!(ids(&merged), [first.to_string()]);
        assert_eq!(reason(&merged, "duplicate"), Some(1));
    }

    #[test]
    fn a_held_segment_no_responder_answered_reports_held() {
        let mut local = Local::default();
        local.held.insert(segment(1, 1));
        let merged = merge(local, Vec::new(), &|_| true, 10).unwrap();
        assert_eq!(reason(&merged, "held"), Some(1));
    }

    #[test]
    fn uncovered_and_damaged_reach_partial() {
        let local = Local {
            uncovered: BTreeSet::from([segment(1, 1)]),
            damaged: 2,
            ..Default::default()
        };
        let merged = merge(local, Vec::new(), &|_| true, 10).unwrap();
        assert_eq!(reason(&merged, "uncovered"), Some(1));
        assert_eq!(reason(&merged, "damaged"), Some(2));
    }

    #[test]
    fn as_of_is_the_minimum_non_null() {
        let local = Local {
            as_of: Some(id(1, 3)),
            ..Local::default()
        };
        let mut a = reply();
        a.as_of = Some(id(1, 2).to_string());
        let mut b = reply();
        b.as_of = Some(id(1, 1).to_string());
        let mut c = reply();
        c.as_of = None;
        let merged = merge(
            local,
            vec![(1, Some(a)), (2, Some(b)), (3, Some(c)), (4, None)],
            &|_| true,
            10,
        )
        .unwrap();
        assert_eq!(merged.as_of, Some(id(1, 1).to_string()));
    }

    #[test]
    fn rows_above_the_minimum_as_of_are_dropped() {
        let owned = segment(1, 1);
        let newer = id(1, 3);
        let horizon = id(1, 2);
        let mut local = Local::default();
        local
            .rows
            .push((owned, "orders".to_owned(), message(newer, b"3")));
        local.as_of = Some(newer);
        local.answered.insert(owned);
        let mut peer = reply();
        peer.as_of = Some(horizon.to_string());
        peer.segments.push(HopSegment {
            segment: segment(1, 2).to_string(),
            rows: vec![head(horizon, "s")],
        });
        let merged = merge(local, vec![(1, Some(peer))], &|_| true, 10).unwrap();
        assert_eq!(ids(&merged), [horizon.to_string()]);
        assert_eq!(merged.as_of, Some(horizon.to_string()));
    }

    #[test]
    fn a_peer_row_on_an_ungranted_stream_is_dropped_and_its_bytes_leave_cost() {
        let kept = id(1, 1);
        let hidden = id(1, 2);
        let mut reply = reply();
        reply.segments.push(HopSegment {
            segment: segment(1, 1).to_string(),
            rows: vec![head(kept, "orders"), head(hidden, "secret")],
        });
        reply.cost.insert("orders".to_owned(), 10);
        reply.cost.insert("secret".to_owned(), 90);
        let granted = |name: &str| name == "orders";
        let merged = merge(Local::default(), vec![(1, Some(reply))], &granted, 10).unwrap();
        assert_eq!(ids(&merged), [kept.to_string()]);
        assert_eq!(merged.cost, 10);
    }

    #[test]
    fn limit_truncates_by_id_and_reports_limit() {
        let owned = segment(1, 1);
        let first = id(1, 1);
        let second = id(1, 2);
        let mut local = Local::default();
        local
            .rows
            .push((owned, "orders".to_owned(), message(second, b"2")));
        local
            .rows
            .push((owned, "orders".to_owned(), message(first, b"1")));
        local.answered.insert(owned);
        let merged = merge(local, Vec::new(), &|_| true, 1).unwrap();
        assert_eq!(ids(&merged), [first.to_string()]);
        assert_eq!(reason(&merged, "limit"), Some(1));
    }

    #[test]
    fn two_ids_that_differ_only_by_incarnation_are_both_kept() {
        let owned = segment(1, 1);
        let first = id(1, 1);
        let second = id(2, 1);
        let mut local = Local::default();
        local
            .rows
            .push((owned, "orders".to_owned(), message(first, b"1")));
        local
            .rows
            .push((owned, "orders".to_owned(), message(second, b"2")));
        local.answered.insert(owned);
        let merged = merge(local, Vec::new(), &|_| true, 10).unwrap();
        assert_eq!(ids(&merged), [first.to_string(), second.to_string()]);
        assert_eq!(reason(&merged, "limit"), None);
    }

    fn first_round() -> aggregate::Local {
        aggregate::Local {
            segments: vec![aggregate::SegmentAgg {
                segment: "a".to_owned(),
                stream: "s".to_owned(),
                buckets: vec![aggregate::WireBucket {
                    group: serde_json::Value::Null,
                    values: BTreeMap::from([("count".to_owned(), json!(3))]),
                }],
                sketches: BTreeMap::new(),
                avgs: BTreeMap::new(),
                as_of: Some(id(1, 2).to_string()),
            }],
            cost: 7,
            as_of: Some(id(1, 2).to_string()),
            held: BTreeSet::new(),
            uncovered: 0,
        }
    }

    async fn ask(answer: Option<&'static [u8]>, delay: Duration) -> Option<Bytes> {
        tokio::time::sleep(delay).await;
        answer.map(Bytes::from_static)
    }

    #[tokio::test(start_paused = true)]
    async fn reasked_keeps_the_fast_answer_and_spends_only_one_deadline() {
        let start = Instant::now();
        let asks = vec![
            (1, ask(Some(b"first"), Duration::from_millis(1))),
            (2, ask(None, Duration::from_secs(60))),
            (3, ask(None, Duration::from_secs(60))),
        ];
        let answers = reasked(asks).await;
        assert_eq!(
            answers,
            vec![
                (1, Some(Bytes::from_static(b"first"))),
                (2, None),
                (3, None)
            ]
        );
        assert_eq!(start.elapsed(), REASK);
    }

    #[tokio::test]
    async fn a_failed_capped_local_run_keeps_the_first_round_buckets() {
        let first = first_round();
        let lost = Fail::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "the aggregate ran past its deadline",
            BUSY_NEXT,
        );
        let (local, stale) = refill(
            first,
            std::future::ready(Err::<aggregate::Local, Fail>(lost)),
        )
        .await;
        assert_eq!(stale, 1);
        assert_eq!(local.cost, 7);
        assert_eq!(local.as_of, Some(id(1, 2).to_string()));
        assert_eq!(local.segments.len(), 1);
        assert_eq!(local.segments[0].buckets[0].values["count"], json!(3));
    }

    #[tokio::test]
    async fn a_capped_local_run_that_answers_replaces_the_first_round() {
        let second = aggregate::Local {
            segments: Vec::new(),
            cost: 11,
            as_of: None,
            held: BTreeSet::new(),
            uncovered: 0,
        };
        let (local, stale) = refill(first_round(), std::future::ready(Ok(second))).await;
        assert_eq!(stale, 0);
        assert_eq!(local.cost, 11);
        assert!(local.segments.is_empty());
    }

    #[tokio::test]
    async fn the_scan_permit_is_held_until_the_blocking_read_ends() {
        let sem = Arc::new(Semaphore::new(1));
        let permit = Arc::new(sem.clone().acquire_owned().await.unwrap());
        let held = Arc::clone(&permit);
        let task = tokio::task::spawn_blocking(move || {
            let _permit = held;
            std::thread::sleep(Duration::from_millis(50));
        });
        drop(permit);
        assert!(sem.try_acquire().is_err());
        task.await.unwrap();
        assert!(sem.try_acquire().is_ok());
    }
}
