use std::sync::Arc;

use axum::Json;
use axum::extract::{Extension, State};
use utoipa::OpenApi;

use crate::answers;
use crate::auth;
use crate::error::{ErrorBody, Fail};
use crate::schema;
use crate::{Cluster, Node, graphql, groups, publish, q, ready, root, settle, streams, take};

#[derive(OpenApi)]
#[openapi(paths(
    root::root,
    openapi,
    crate::livez,
    crate::readyz,
    publish::publish,
    publish::bulk,
    take::take,
    streams::delete,
    settle::settle,
    settle::ack_all,
    answers::answer,
    groups::stats,
    groups::put,
    groups::patch,
    groups::forget,
    q::search,
    graphql::explorer,
    graphql::execute,
    schema::schema,
))]
struct Api;

#[derive(OpenApi)]
#[openapi(paths(
    auth::whoami,
    auth::view,
    auth::list,
    auth::mint,
    auth::revoke,
    auth::get_user,
    auth::put_user,
    auth::patch_user,
    auth::delete_user,
    auth::get_role,
    auth::put_role,
    auth::patch_role,
    auth::delete_role,
))]
struct Auth;

#[utoipa::path(
    get,
    path = "/openapi.json",
    summary = "The whole API as OpenAPI",
    responses(
        (status = 200, description = "The OpenAPI document", body = Object),
        (status = 403, description = "The Host is not an IP address or localhost", body = ErrorBody),
        (status = 503, description = "The node is recovering its data", body = ErrorBody),
    )
)]
pub async fn openapi(
    State(node): State<Node>,
    cluster: Option<Extension<Arc<Cluster>>>,
) -> Result<Json<utoipa::openapi::OpenApi>, Fail> {
    ready(&node)?;
    let mut api = Api::openapi();
    if cluster.is_some_and(|cluster| cluster.auth.is_some()) {
        api.merge(Auth::openapi());
    }
    Ok(Json(api))
}
