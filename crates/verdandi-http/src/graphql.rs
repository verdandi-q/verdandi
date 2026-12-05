use std::str::FromStr;
use std::sync::{Arc, LazyLock};

use async_graphql::http::{GraphQLPlaygroundConfig, playground_source};
use async_graphql::{
    Context, EmptyMutation, EmptySubscription, Error, ErrorExtensions, Object, Schema, SimpleObject,
};
use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::{Extension, State};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::Html;
use serde::Deserialize;
use verdandi_core::auth::{Permission, Principal};
use verdandi_core::names;
use verdandi_store::engine::Handle;

use crate::error::{ErrorBody, Fail, NAMES};
use crate::groups::{self, Progress};
use crate::q;
use crate::route::Route;
use crate::{Cluster, Node, aggregate, ready};

pub struct Ctx {
    handle: Handle,
    cluster: Option<Arc<Cluster>>,
    headers: HeaderMap,
    principal: Option<Principal>,
}

pub struct Query;

#[derive(Deserialize, SimpleObject)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub id: String,
    pub stream: String,
    pub at: String,
    pub headers: serde_json::Value,
    #[serde(default)]
    pub value: Option<serde_json::Value>,
    #[serde(default, rename = "value_base64")]
    pub value_base64: Option<String>,
}

#[derive(SimpleObject)]
pub struct Partial {
    pub reason: String,
    pub count: usize,
}

#[derive(SimpleObject)]
pub struct SearchPage {
    pub messages: Vec<Message>,
    pub as_of: Option<String>,
    pub cost: async_graphql::Json<u64>,
    pub partial: Vec<Partial>,
}

#[derive(SimpleObject)]
pub struct AggregatePage {
    pub stream: String,
    pub as_of: Option<String>,
    pub cost: async_graphql::Json<u64>,
    pub partial: Vec<Partial>,
    pub buckets: Vec<AggregateBucket>,
}

#[derive(SimpleObject)]
pub struct AggregateBucket {
    pub group: Option<async_graphql::Json<serde_json::Value>>,
    pub values: async_graphql::Json<std::collections::BTreeMap<String, serde_json::Value>>,
}

static SCHEMA: LazyLock<Schema<Query, EmptyMutation, EmptySubscription>> = LazyLock::new(|| {
    Schema::build(Query, EmptyMutation, EmptySubscription)
        .limit_depth(8)
        .limit_complexity(10_100)
        .finish()
});

fn gql_error(fail: Fail) -> Error {
    let message = fail.message().to_owned();
    let next = fail.next().to_owned();
    let status = i64::from(fail.status().as_u16());
    Error::new(message).extend_with(move |_, extensions| {
        extensions.set("next", next);
        extensions.set("status", status);
    })
}

fn internal(error: impl ToString) -> Fail {
    Fail::new(
        StatusCode::INTERNAL_SERVER_ERROR,
        error.to_string(),
        "retry the request",
    )
}

fn search_uri(
    stream: &str,
    filter: Option<&str>,
    since: Option<&str>,
    until: Option<&str>,
    as_of: Option<&str>,
    limit: usize,
) -> Uri {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query.append_pair("stream", stream);
    if let Some(text) = filter {
        query.append_pair("where", text);
    }
    if let Some(text) = since {
        query.append_pair("since", text);
    }
    if let Some(text) = until {
        query.append_pair("until", text);
    }
    if let Some(text) = as_of {
        query.append_pair("asOf", text);
    }
    query.append_pair("limit", &limit.to_string());
    Uri::from_str(&format!("/q?{}", query.finish())).expect("the synthetic search URI")
}

fn aggregate_uri(
    stream: &str,
    filter: Option<&str>,
    since: Option<&str>,
    until: Option<&str>,
    as_of: Option<&str>,
    agg: &str,
    group_by: Option<&str>,
) -> Uri {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query.append_pair("stream", stream);
    if let Some(text) = filter {
        query.append_pair("where", text);
    }
    if let Some(text) = since {
        query.append_pair("since", text);
    }
    if let Some(text) = until {
        query.append_pair("until", text);
    }
    if let Some(text) = as_of {
        query.append_pair("asOf", text);
    }
    query.append_pair("agg", agg);
    if let Some(text) = group_by {
        query.append_pair("group_by", text);
    }
    Uri::from_str(&format!("/q?{}", query.finish())).expect("the synthetic aggregate URI")
}

async fn run_search(
    ctx: &Ctx,
    stream: String,
    filter: Option<String>,
    since: Option<String>,
    until: Option<String>,
    as_of: Option<String>,
    limit: Option<usize>,
) -> Result<SearchPage, Fail> {
    let handle = ctx.handle.clone();
    let route = Route::of(ctx.cluster.clone().map(Extension), &ctx.headers)?;
    let hop = route.as_ref().is_some_and(|route| route.hop);
    let parsed_filter = filter.as_deref().map(q::parse_filter).transpose()?;
    let (since_ms, until_ms) = q::window(since.as_deref(), until.as_deref(), handle.now_ms())?;
    let horizon = as_of.as_deref().map(q::parse_as_of).transpose()?;
    let limit = crate::take::limit(limit)?;
    let granted = |name: &str| {
        ctx.principal
            .as_ref()
            .is_none_or(|principal| principal.allowed(Permission::Read, name))
    };
    let streams = q::streams(&handle, &stream, &granted).await?;
    let uri = search_uri(
        &stream,
        filter.as_deref(),
        since.as_deref(),
        until.as_deref(),
        as_of.as_deref(),
        limit,
    );
    let answer = q::rows(
        handle,
        route,
        &granted,
        &uri,
        hop,
        streams,
        parsed_filter,
        since_ms,
        until_ms,
        horizon,
        limit,
    )
    .await?;
    if answer.hop.is_some() {
        return Err(Fail::bad(
            "the hop header is not valid",
            "send the request without the hop header",
        ));
    }
    let mut messages = Vec::with_capacity(answer.messages.len());
    for raw in answer.messages {
        let message: Message =
            serde_json::from_str(raw.get()).map_err(|error| internal(format!("{error}")))?;
        messages.push(message);
    }
    Ok(SearchPage {
        messages,
        as_of: answer.as_of,
        cost: async_graphql::Json(answer.cost),
        partial: answer
            .partial
            .into_iter()
            .map(|partial| Partial {
                reason: partial.reason.to_owned(),
                count: partial.count,
            })
            .collect(),
    })
}

// allow: the aggregate resolver keeps the parsed request fields explicit for the one shared path
#[allow(clippy::too_many_arguments)]
async fn run_aggregate(
    ctx: &Ctx,
    stream: String,
    filter: Option<String>,
    since: Option<String>,
    until: Option<String>,
    as_of: Option<String>,
    agg: String,
    group_by: Option<String>,
) -> Result<AggregatePage, Fail> {
    let handle = ctx.handle.clone();
    let route = Route::of(ctx.cluster.clone().map(Extension), &ctx.headers)?;
    if route.as_ref().is_some_and(|route| route.hop) {
        return Err(Fail::bad(
            "the hop header is not valid",
            "send the request without the hop header",
        ));
    }
    let parsed_filter = filter.as_deref().map(q::parse_filter).transpose()?;
    let (since_ms, until_ms) = q::window(since.as_deref(), until.as_deref(), handle.now_ms())?;
    let horizon = as_of.as_deref().map(q::parse_as_of).transpose()?;
    let aggs = verdandi_query::parse_aggs(&agg).map_err(|e| Fail::bad(e.message(), e.next()))?;
    let group = group_by
        .as_deref()
        .map(verdandi_query::parse_group)
        .transpose()
        .map_err(|e| Fail::bad(e.message(), e.next()))?;
    if let Some(filter) = &parsed_filter {
        verdandi_query::agg::check_filter(&filter.expr())
            .map_err(|e| Fail::bad(e.message(), e.next()))?;
    }
    let granted = |name: &str| {
        ctx.principal
            .as_ref()
            .is_none_or(|principal| principal.allowed(Permission::Read, name))
    };
    let streams = q::streams(&handle, &stream, &granted).await?;
    let uri = aggregate_uri(
        &stream,
        filter.as_deref(),
        since.as_deref(),
        until.as_deref(),
        as_of.as_deref(),
        &agg,
        group_by.as_deref(),
    );
    let work = aggregate::Work {
        handle,
        streams,
        filter: parsed_filter,
        since_ms,
        until_ms,
        as_of: horizon,
        aggs,
        group,
        label: stream,
    };
    let reply = match q::aggregate(work.handle.clone(), route, &granted, &uri, false, work).await? {
        aggregate::Outcome::Reply(reply) => reply,
        aggregate::Outcome::Envelope(_) => {
            return Err(internal("the aggregate returned a hop envelope"));
        }
    };
    Ok(AggregatePage {
        stream: reply.stream,
        as_of: reply.as_of,
        cost: async_graphql::Json(reply.cost),
        partial: reply
            .partial
            .into_iter()
            .map(|partial| Partial {
                reason: partial.reason.to_owned(),
                count: partial.count,
            })
            .collect(),
        buckets: reply
            .buckets
            .into_iter()
            .map(|bucket| {
                let group = bucket.group;
                AggregateBucket {
                    group: (!group.is_null()).then_some(async_graphql::Json(group)),
                    values: async_graphql::Json(bucket.values),
                }
            })
            .collect(),
    })
}

#[Object]
impl Query {
    // allow: the search field mirrors the six documented /q query parameters
    #[allow(clippy::too_many_arguments)]
    #[graphql(complexity = "limit.unwrap_or(100).min(10000) + child_complexity")]
    async fn search(
        &self,
        ctx: &Context<'_>,
        stream: String,
        #[graphql(name = "where")] filter: Option<String>,
        since: Option<String>,
        until: Option<String>,
        as_of: Option<String>,
        #[graphql(default_with = "Some(100usize)")] limit: Option<usize>,
    ) -> Result<SearchPage, Error> {
        let data = ctx.data::<Ctx>()?;
        run_search(data, stream, filter, since, until, as_of, limit)
            .await
            .map_err(gql_error)
    }

    // allow: the aggregate field mirrors the six documented /q aggregate parameters
    #[allow(clippy::too_many_arguments)]
    async fn aggregate(
        &self,
        ctx: &Context<'_>,
        stream: String,
        #[graphql(name = "where")] filter: Option<String>,
        since: Option<String>,
        until: Option<String>,
        as_of: Option<String>,
        agg: String,
        group_by: Option<String>,
    ) -> Result<AggregatePage, Error> {
        let data = ctx.data::<Ctx>()?;
        run_aggregate(data, stream, filter, since, until, as_of, agg, group_by)
            .await
            .map_err(gql_error)
    }

    async fn progress(&self, ctx: &Context<'_>, group: String) -> Result<Option<Progress>, Error> {
        let data = ctx.data::<Ctx>()?;
        if !names::valid_group(&group) {
            return Err(gql_error(Fail::bad("the group name is not valid", NAMES)));
        }
        if !data
            .principal
            .as_ref()
            .is_none_or(|principal| principal.allowed(Permission::Read, &group))
        {
            return Err(gql_error(crate::auth::hidden_stream(&group)));
        }
        match groups::progress(&data.handle, group).await {
            Ok(progress) => Ok(Some(progress)),
            Err(fail) if fail.status() == StatusCode::NOT_FOUND => Ok(None),
            Err(fail) => Err(gql_error(fail)),
        }
    }
}

#[utoipa::path(
    get,
    path = "/graphql",
    summary = "The read-only GraphQL explorer",
    description = "The explorer is read-only. A real query needs a bearer token in the HTTP header.",
    responses(
        (status = 200, description = "The explorer as HTML", content_type = "text/html", body = String),
        (status = 403, description = "The Host is not an IP address or localhost", body = ErrorBody),
    )
)]
pub async fn explorer() -> Html<String> {
    Html(playground_source(GraphQLPlaygroundConfig::new("/graphql")))
}

#[utoipa::path(
    post,
    path = "/graphql",
    summary = "Run one read-only GraphQL query",
    description = "Send {\"query\": \"{ search(stream: \\\"s\\\") { messages { id } } }\"}. A bad query is HTTP 200 with an errors array. A token needs the Read permission on each stream that the answer holds; a missing grant is a GraphQL error in a 200 reply, not a 403.",
    request_body = Object,
    responses(
        (status = 200, description = "The GraphQL response, with data or errors", body = Object),
        (status = 400, description = "The request body is not a GraphQL request", body = ErrorBody),
        (status = 401, description = "The token is missing or it is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost", body = ErrorBody),
        (status = 413, description = "The request body is over 64 KiB", body = ErrorBody),
        (status = 503, description = "The node is starting or stopping", body = ErrorBody),
    )
)]
pub async fn execute(
    State(node): State<Node>,
    principal: Option<Extension<Principal>>,
    cluster: Option<Extension<Arc<Cluster>>>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<async_graphql::Response>, Fail> {
    let body = body.map_err(|rejection| {
        Fail::new(
            rejection.status(),
            rejection.body_text(),
            "send one GraphQL query as JSON under 64 KiB",
        )
    })?;
    let request: async_graphql::Request = serde_json::from_slice(&body).map_err(|error| {
        Fail::bad(
            error.to_string(),
            "send one GraphQL query as JSON under 64 KiB",
        )
    })?;
    let handle = ready(&node)?.clone();
    let ctx = Ctx {
        handle,
        cluster: cluster
            .as_ref()
            .map(|Extension(cluster)| Arc::clone(cluster)),
        headers,
        principal: principal.map(|Extension(principal)| principal),
    };
    Ok(Json(SCHEMA.execute(request.data(ctx)).await))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_schema_shows_cost_as_json_on_both_pages() {
        let sdl = SCHEMA.sdl();
        assert_eq!(sdl.matches("cost: JSON!").count(), 2, "{sdl}");
    }

    #[test]
    fn the_schema_shows_the_search_default_limit() {
        let sdl = SCHEMA.sdl();
        assert!(sdl.contains("limit: Int = 100"), "{sdl}");
    }

    struct TestQuery;

    #[Object]
    impl TestQuery {
        async fn search_page(&self) -> SearchPage {
            SearchPage {
                messages: Vec::new(),
                as_of: None,
                cost: async_graphql::Json(3_000_000_000),
                partial: Vec::new(),
            }
        }

        async fn aggregate_page(&self) -> AggregatePage {
            AggregatePage {
                stream: "s".to_owned(),
                as_of: None,
                cost: async_graphql::Json(3_000_000_000),
                partial: Vec::new(),
                buckets: Vec::new(),
            }
        }
    }

    #[tokio::test]
    async fn a_cost_above_the_int_range_survives_as_a_json_number() {
        let schema = Schema::build(TestQuery, EmptyMutation, EmptySubscription).finish();
        let response = schema
            .execute("{ searchPage { cost } aggregatePage { cost } }")
            .await;
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        let body = serde_json::to_value(&response).expect("a response");
        assert_eq!(body["data"]["searchPage"]["cost"], json!(3_000_000_000u64));
        assert_eq!(
            body["data"]["aggregatePage"]["cost"],
            json!(3_000_000_000u64)
        );
    }
}
