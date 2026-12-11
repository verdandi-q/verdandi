use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::body::{Body, Bytes};
use axum::extract::rejection::PathRejection;
use axum::extract::{Extension, Path, Query, Request};
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Value, json};
use utoipa::ToSchema;
use verdandi_core::answers;
use verdandi_core::auth::{self, Grant, Pattern, Permission, Principal, Role, TokenRecord, User};
use verdandi_core::lease::SettleError;

use crate::answers::hidden_answer;
use crate::error::{ErrorBody, Fail};
use crate::hello::Cluster;
use crate::root::wants_guide;

pub struct AuthView {
    pub users: Vec<User>,
    pub roles: Vec<Role>,
    pub tokens: Vec<TokenRecord>,
}

pub enum AuthChange {
    PutUser(User),
    PutRole(Role),
    Mint(TokenRecord),
    Revoke(String),
    DeleteUser(String),
    DeleteRole(String),
}

pub type AuthFn = Box<dyn Fn() -> AuthView + Send + Sync>;

pub type Proposed = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

pub type ProposeFn = Box<dyn Fn(AuthChange) -> Proposed + Send + Sync>;

pub type RandomFn = Box<dyn Fn(&mut [u8]) + Send + Sync>;

const BULK_MAX: usize = 16 << 20;
const BODY_TIMEOUT: Duration = Duration::from_secs(60);
const ID_ATTEMPTS: usize = 8;

const PERMISSIONS: &str =
    "give permission as one of Publish, Read, Consume, Manage, Destroy, Users, Tokens, Nodes";
const PATTERNS: &str =
    "a pattern is a stream name, or a prefix with one trailing * (for example orders*)";
const USER_BODY: &str = r#"send {"roles": ["a role"]}"#;
const ROLE_BODY: &str = r#"send {"grants": [{"permission": "Publish", "pattern": "orders*"}]}"#;

pub(crate) async fn gate(mut request: Request, cluster: Option<&Cluster>) -> Result<Request, Fail> {
    let Some(cluster) = cluster else {
        return Ok(request);
    };
    if cluster.auth.is_none() {
        return Ok(request);
    }
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let group = Query::<Vec<(String, String)>>::try_from_uri(request.uri())
        .ok()
        .and_then(|query| {
            query
                .iter()
                .find(|(name, _)| name == "group")
                .map(|(_, value)| value.clone())
        });
    if path == "/bulk" && method == Method::POST {
        let (parts, body) = request.into_parts();
        let bytes = buffered(body).await?;
        let streams = serde_json::from_slice::<Vec<BulkItem>>(&bytes)
            .ok()
            .map(|items| -> Vec<String> { items.into_iter().map(|item| item.stream).collect() });
        request = Request::from_parts(parts, Body::from(bytes));
        let Some(streams) = streams else {
            return Ok(request);
        };
        return authorize(request, cluster, Need::Streams(streams)).await;
    }
    if path == "/" && matches!(method, Method::GET | Method::HEAD) {
        if wants_guide(request.headers()) {
            return Ok(request);
        }
        return authorize(request, cluster, Need::AnyOf(Permission::Nodes)).await;
    }
    let Some(need) = need(&method, &path, group.as_deref()) else {
        return Ok(request);
    };
    authorize(request, cluster, need).await
}

#[derive(Deserialize)]
struct BulkItem {
    stream: String,
}

async fn buffered(body: Body) -> Result<Bytes, Fail> {
    let read = tokio::time::timeout(BODY_TIMEOUT, axum::body::to_bytes(body, BULK_MAX)).await;
    match read {
        Ok(Ok(bytes)) => Ok(bytes),
        Ok(Err(_)) => Err(Fail::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "the request body is over 16 MiB",
            "split the batch into smaller requests",
        )),
        Err(_) => Err(Fail::new(
            StatusCode::REQUEST_TIMEOUT,
            "the request body did not arrive in 60 s",
            "send the whole body without a pause",
        )),
    }
}

enum Need {
    Token,
    Admin,
    On(Permission, String),
    Group(Permission, String),
    Answer(Option<String>),
    Take { stream: String },
    AnyOf(Permission),
    Receipt,
    Streams(Vec<String>),
}

fn need(method: &Method, path: &str, group: Option<&str>) -> Option<Need> {
    let get = matches!(*method, Method::GET | Method::HEAD);
    if path == "/whoami" {
        return get.then_some(Need::Token);
    }
    if path == "/q" {
        return get.then_some(Need::Token);
    }
    if path == "/graphql" {
        return (*method == Method::POST).then_some(Need::Token);
    }
    if path == "/tokens" {
        return matches!(*method, Method::GET | Method::POST)
            .then_some(Need::AnyOf(Permission::Tokens));
    }
    if path == "/s/_auth" {
        return get.then_some(Need::AnyOf(Permission::Users));
    }
    if path == "/metrics" {
        return get.then_some(Need::AnyOf(Permission::Nodes));
    }
    if path.starts_with("/n/")
        && path.ends_with("/chaos")
        && matches!(*method, Method::GET | Method::POST)
    {
        return Some(Need::Admin);
    }
    if path.starts_with("/n/") {
        return (get || *method == Method::POST).then_some(Need::AnyOf(Permission::Nodes));
    }
    if path.starts_with("/tokens/") {
        return (*method == Method::DELETE).then_some(Need::AnyOf(Permission::Tokens));
    }
    if let Some(user) = path.strip_prefix("/u/") {
        return users_need(method, user);
    }
    if let Some(role) = path.strip_prefix("/roles/") {
        return users_need(method, role);
    }
    if path == "/s/_vd.status" {
        return get.then_some(Need::AnyOf(Permission::Nodes));
    }
    if let Some(stream) = path
        .strip_prefix("/s/")
        .and_then(|rest| rest.strip_suffix("/schema"))
    {
        return get.then_some(Need::On(Permission::Read, stream.to_owned()));
    }
    if let Some(stream) = path.strip_prefix("/s/") {
        return match *method {
            Method::POST => Some(Need::On(Permission::Publish, stream.to_owned())),
            Method::GET | Method::HEAD => match group {
                Some(_) => Some(Need::Take {
                    stream: stream.to_owned(),
                }),
                None => Some(Need::On(Permission::Read, stream.to_owned())),
            },
            Method::PUT | Method::PATCH => Some(Need::On(Permission::Manage, stream.to_owned())),
            Method::DELETE => Some(Need::On(Permission::Destroy, stream.to_owned())),
            _ => None,
        };
    }
    if let Some(name) = path.strip_prefix("/g/") {
        return match *method {
            Method::GET | Method::HEAD => Some(Need::Group(Permission::Read, name.to_owned())),
            Method::PUT | Method::PATCH => Some(Need::Group(Permission::Manage, name.to_owned())),
            Method::DELETE => Some(Need::Group(Permission::Destroy, name.to_owned())),
            _ => None,
        };
    }
    if path.starts_with("/r/") {
        return matches!(*method, Method::POST | Method::DELETE).then_some(Need::Receipt);
    }
    if let Some(handle) = path.strip_prefix("/a/") {
        return get.then_some(Need::Answer(
            answers::decode(handle).map(|(stream, _)| stream),
        ));
    }
    None
}

fn users_need(method: &Method, name: &str) -> Option<Need> {
    if name.is_empty() {
        return None;
    }
    match *method {
        Method::GET | Method::HEAD => Some(Need::On(Permission::Users, name.to_owned())),
        Method::PUT | Method::PATCH | Method::DELETE => Some(Need::Admin),
        _ => None,
    }
}

async fn authorize(mut request: Request, cluster: &Cluster, need: Need) -> Result<Request, Fail> {
    let token = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::to_owned);
    let view = snapshot(cluster);
    let mut records = view.tokens.clone();
    let admins = cluster.admins();
    records.extend(admins.iter().cloned());
    let id = token
        .as_deref()
        .and_then(auth::parse)
        .map(|(id, _)| id.to_owned());
    let Some(principal) = token.as_deref().and_then(|token| {
        admins
            .iter()
            .find_map(|record| {
                Principal::resolve(
                    &view.users,
                    &view.roles,
                    std::slice::from_ref(record),
                    token,
                )
            })
            .or_else(|| Principal::resolve(&view.users, &view.roles, &records, token))
    }) else {
        cluster.audit_denied(id.as_deref());
        return Err(unauthorised());
    };
    if let Err(fail) = check(&principal, &need) {
        let status = fail.status();
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            cluster.audit_denied(id.as_deref());
        }
        return Err(fail);
    }
    request.extensions_mut().insert(principal);
    Ok(request)
}

fn check(principal: &Principal, need: &Need) -> Result<(), Fail> {
    match need {
        Need::Token => Ok(()),
        Need::Admin => {
            if matches!(principal, Principal::Admin) {
                Ok(())
            } else {
                Err(denied())
            }
        }
        Need::On(permission, name) => {
            if principal.allowed(*permission, name) {
                Ok(())
            } else {
                Err(hidden_or_denied(*permission, name))
            }
        }
        Need::Group(permission, name) => {
            if principal.allowed(*permission, name) {
                Ok(())
            } else {
                Err(hidden_group())
            }
        }
        Need::Answer(stream) => {
            if stream
                .as_deref()
                .is_some_and(|name| principal.allowed(Permission::Read, name))
            {
                Ok(())
            } else {
                Err(hidden_answer())
            }
        }
        Need::Take { stream } => {
            if principal.allowed(Permission::Consume, stream) {
                Ok(())
            } else {
                Err(hidden_group())
            }
        }
        Need::AnyOf(permission) => {
            if holds_any(principal, *permission) {
                Ok(())
            } else {
                Err(denied())
            }
        }
        Need::Receipt => {
            if holds_any(principal, Permission::Consume) {
                Ok(())
            } else {
                Err(hidden_receipt())
            }
        }
        Need::Streams(streams) => {
            for stream in streams {
                if !principal.allowed(Permission::Publish, stream) {
                    return Err(denied());
                }
            }
            Ok(())
        }
    }
}

fn hidden_or_denied(permission: Permission, name: &str) -> Fail {
    match permission {
        Permission::Read => hidden_stream(name),
        Permission::Consume => hidden_group(),
        _ => denied(),
    }
}

fn holds_any(principal: &Principal, permission: Permission) -> bool {
    match principal {
        Principal::Admin => true,
        Principal::User {
            role_grants,
            token_grants,
            ..
        } => {
            let any = |grants: &[Grant]| grants.iter().any(|g| g.permission == permission);
            any(role_grants) && (token_grants.is_empty() || any(token_grants))
        }
    }
}

fn unauthorised() -> Fail {
    Fail::new(
        StatusCode::UNAUTHORIZED,
        "the token is missing or it is not valid",
        "send Authorization: Bearer <token>",
    )
}

fn denied() -> Fail {
    Fail::new(
        StatusCode::FORBIDDEN,
        "the token does not allow this request",
        "ask the administrator for a token with the permission",
    )
}

fn unconfirmed() -> Fail {
    verdandi_store::engine::Error::Unconfirmed.into()
}

pub(crate) fn hidden_stream(stream: &str) -> Fail {
    Fail::new(
        StatusCode::NOT_FOUND,
        format!("no stream {stream} exists"),
        "read the guide: GET / with Accept: text/plain",
    )
}

pub(crate) fn hidden_group() -> Fail {
    verdandi_store::engine::Error::NoGroup.into()
}

fn hidden_receipt() -> Fail {
    verdandi_store::engine::Error::Refused(SettleError::UnknownReceipt).into()
}

fn no_user(name: &str) -> Fail {
    Fail::new(
        StatusCode::NOT_FOUND,
        format!("no user {name} exists"),
        "create the user first: PUT /u/{user}",
    )
}

fn no_role(name: &str) -> Fail {
    Fail::new(
        StatusCode::NOT_FOUND,
        format!("no role {name} exists"),
        "create the role first: PUT /roles/{role}",
    )
}

fn no_token(id: &str) -> Fail {
    Fail::new(
        StatusCode::NOT_FOUND,
        format!("no token {id} exists"),
        "use an id from GET /tokens",
    )
}

fn snapshot(cluster: &Cluster) -> AuthView {
    (cluster
        .auth
        .as_ref()
        .expect("the auth routes run only with auth"))()
}

async fn propose(cluster: &Cluster, change: AuthChange) -> Result<(), Fail> {
    let propose = cluster.propose.as_ref().ok_or_else(unconfirmed)?;
    propose(change).await.map_err(|_| unconfirmed())
}

fn grants_json(grants: &[Grant]) -> Vec<Value> {
    grants
        .iter()
        .map(|grant| {
            let pattern = match &grant.pattern {
                Pattern::Exact(name) => name.clone(),
                Pattern::Stem(stem) => format!("{stem}*"),
            };
            json!({"permission": grant.permission, "pattern": pattern})
        })
        .collect()
}

fn token_view(record: &TokenRecord) -> Value {
    json!({"id": record.id, "user": record.user, "grants": grants_json(&record.grants)})
}

fn permission(text: &str) -> Option<Permission> {
    Some(match text {
        "Publish" => Permission::Publish,
        "Read" => Permission::Read,
        "Consume" => Permission::Consume,
        "Manage" => Permission::Manage,
        "Destroy" => Permission::Destroy,
        "Users" => Permission::Users,
        "Tokens" => Permission::Tokens,
        "Nodes" => Permission::Nodes,
        _ => return None,
    })
}

fn grant_in(input: &GrantIn) -> Result<Grant, Fail> {
    let permission = permission(&input.permission).ok_or_else(|| {
        Fail::bad(
            format!("the permission {} is not valid", input.permission),
            PERMISSIONS,
        )
    })?;
    let pattern = Pattern::parse(&input.pattern)
        .filter(|_| !input.pattern.starts_with('_'))
        .ok_or_else(|| Fail::bad("the pattern is not valid", PATTERNS))?;
    Ok(Grant {
        permission,
        pattern,
    })
}

fn role_union(view: &AuthView, roles: &[String]) -> Vec<Grant> {
    roles
        .iter()
        .filter_map(|name| view.roles.iter().find(|role| &role.name == name))
        .flat_map(|role| role.grants.iter().cloned())
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
struct MintRequest {
    user: String,
    #[serde(default)]
    grants: Vec<GrantIn>,
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
struct GrantIn {
    permission: String,
    pattern: String,
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
struct RolesRequest {
    #[serde(default)]
    roles: Vec<String>,
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
struct GrantsRequest {
    #[serde(default)]
    grants: Vec<GrantIn>,
}

#[utoipa::path(
    get,
    path = "/whoami",
    summary = "The caller, its roles and its effective grants",
    description = "Send Authorization: Bearer <token>.",
    responses(
        (status = 200, description = "The caller", body = Object, example = json!({"user": "alice", "roles": ["writer"], "grants": [{"permission": "Publish", "pattern": "orders*"}]})),
        (status = 401, description = "The token is missing or it is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost", body = ErrorBody),
    )
)]
pub async fn whoami(
    Extension(cluster): Extension<Arc<Cluster>>,
    principal: Extension<Principal>,
) -> Result<Json<Value>, Fail> {
    let view = snapshot(&cluster);
    let (user, roles, grants) = match &principal.0 {
        Principal::Admin => ("admin".to_owned(), Vec::new(), Vec::new()),
        Principal::User {
            user,
            role_grants,
            token_grants,
        } => {
            let roles = view
                .users
                .iter()
                .find(|known| known.name == *user)
                .map_or_else(Vec::new, |known| known.roles.clone());
            let grants = if token_grants.is_empty() {
                role_grants
            } else {
                token_grants
            };
            (user.clone(), roles, grants.clone())
        }
    };
    Ok(Json(
        json!({"user": user, "roles": roles, "grants": grants_json(&grants)}),
    ))
}

#[utoipa::path(
    get,
    path = "/s/_auth",
    summary = "The users, roles and tokens of the cluster, without hashes",
    description = "Needs the Users permission. Send Authorization: Bearer <token>.",
    responses(
        (status = 200, description = "The view", body = Object),
        (status = 401, description = "The token is missing or it is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost, or the token does not allow this request", body = ErrorBody),
    )
)]
pub async fn view(
    Extension(cluster): Extension<Arc<Cluster>>,
    _principal: Extension<Principal>,
) -> Result<Json<Value>, Fail> {
    let view = snapshot(&cluster);
    let users = view
        .users
        .iter()
        .map(|user| json!({"name": user.name, "roles": user.roles}))
        .collect::<Vec<_>>();
    let roles = view
        .roles
        .iter()
        .map(|role| json!({"name": role.name, "grants": grants_json(&role.grants)}))
        .collect::<Vec<_>>();
    let tokens = view.tokens.iter().map(token_view).collect::<Vec<_>>();
    Ok(Json(
        json!({"users": users, "roles": roles, "tokens": tokens}),
    ))
}

#[utoipa::path(
    get,
    path = "/tokens",
    summary = "The token ids, their users and their grants, without hashes",
    description = "Needs the Tokens permission. Send Authorization: Bearer <token>.",
    responses(
        (status = 200, description = "The tokens", body = Object),
        (status = 401, description = "The token is missing or it is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost, or the token does not allow this request", body = ErrorBody),
    )
)]
pub async fn list(
    Extension(cluster): Extension<Arc<Cluster>>,
    _principal: Extension<Principal>,
) -> Result<Json<Value>, Fail> {
    let view = snapshot(&cluster);
    let tokens = view.tokens.iter().map(token_view).collect::<Vec<_>>();
    Ok(Json(json!({"tokens": tokens})))
}

#[utoipa::path(
    post,
    path = "/tokens",
    summary = "Mint a token for a user. The token string is shown once.",
    description = "Needs the Tokens permission. Send Authorization: Bearer <token>.",
    request_body = MintRequest,
    responses(
        (status = 201, description = "Minted", body = Object, example = json!({"id": "0193a2f1c4e8", "token": "vdq_pat_0193a2f1c4e8_aaaaaaaaaaaaaaaaaaaaaa"})),
        (status = 400, description = "The request is not valid", body = ErrorBody),
        (status = 401, description = "The token is missing or it is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost, or the token does not allow this request", body = ErrorBody),
        (status = 409, description = "The token id is already in use", body = ErrorBody),
        (status = 503, description = "The change did not get every confirmation in time", body = ErrorBody),
    )
)]
pub async fn mint(
    Extension(cluster): Extension<Arc<Cluster>>,
    _principal: Extension<Principal>,
    body: Body,
) -> Result<Response, Fail> {
    let body = crate::publish::read(body).await?;
    let request: MintRequest = serde_json::from_slice(&body).map_err(|e| {
        Fail::bad(
            e.to_string(),
            r#"send {"user": "a user", "grants": [{"permission": "Publish", "pattern": "orders*"}]}"#,
        )
    })?;
    let view = snapshot(&cluster);
    let user = view
        .users
        .iter()
        .find(|known| known.name == request.user)
        .ok_or_else(|| {
            Fail::bad(
                format!("no user {} exists", request.user),
                "create the user first: PUT /u/{user}",
            )
        })?;
    let mut grants = Vec::new();
    for input in &request.grants {
        grants.push(grant_in(input)?);
    }
    let union = role_union(&view, &user.roles);
    for grant in &grants {
        if !union.contains(grant) {
            return Err(Fail::bad(
                "a token grant is wider than the roles of its user",
                "give only grants that the roles of the user already hold",
            ));
        }
    }
    let random = cluster.random.as_ref().ok_or_else(unconfirmed)?;
    let mut secret = [0u8; 24];
    let mut id = String::new();
    for _ in 0..ID_ATTEMPTS {
        (random)(&mut secret);
        id = hex(&secret[..8]);
        if !view.tokens.iter().any(|known| known.id == id) {
            break;
        }
    }
    if view.tokens.iter().any(|known| known.id == id) {
        return Err(Fail::new(
            StatusCode::CONFLICT,
            "the random token id is already in use",
            "mint again: POST /tokens",
        ));
    }
    (random)(&mut secret);
    let record = TokenRecord {
        id: id.clone(),
        secret_hash: auth::hash_secret(&secret),
        user: user.name.clone(),
        grants,
    };
    propose(&cluster, AuthChange::Mint(record)).await?;
    cluster.audit("mint", Some(&id), None);
    Ok((
        StatusCode::CREATED,
        Json(json!({"id": id, "token": auth::format(&id, &secret)})),
    )
        .into_response())
}

#[utoipa::path(
    delete,
    path = "/tokens/{id}",
    summary = "Revoke a token",
    description = "Needs the Tokens permission. Send Authorization: Bearer <token>.",
    params(("id" = String, Path, description = "The token id")),
    responses(
        (status = 204, description = "Revoked"),
        (status = 401, description = "The token is missing or it is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost, or the token does not allow this request", body = ErrorBody),
        (status = 404, description = "The token does not exist", body = ErrorBody),
        (status = 503, description = "The change did not get every confirmation in time", body = ErrorBody),
    )
)]
pub async fn revoke(
    Extension(cluster): Extension<Arc<Cluster>>,
    _principal: Extension<Principal>,
    path: Result<Path<String>, PathRejection>,
) -> Result<StatusCode, Fail> {
    let Path(id) = path.map_err(|e| Fail::bad(e.body_text(), "check the token id"))?;
    let view = snapshot(&cluster);
    if !view.tokens.iter().any(|known| known.id == id) {
        return Err(no_token(&id));
    }
    propose(&cluster, AuthChange::Revoke(id.clone())).await?;
    cluster.audit("revoke", Some(&id), None);
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/u/{user}",
    summary = "A user, its roles and the grants of its role union",
    description = "Needs the Users permission for this user. Send Authorization: Bearer <token>.",
    params(("user" = String, Path, description = "The user name")),
    responses(
        (status = 200, description = "The user", body = Object),
        (status = 401, description = "The token is missing or it is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost, or the token does not allow this request", body = ErrorBody),
        (status = 404, description = "The user does not exist", body = ErrorBody),
    )
)]
pub async fn get_user(
    Extension(cluster): Extension<Arc<Cluster>>,
    _principal: Extension<Principal>,
    path: Result<Path<String>, PathRejection>,
) -> Result<Json<Value>, Fail> {
    let Path(name) = path.map_err(|e| Fail::bad(e.body_text(), "check the user name"))?;
    let view = snapshot(&cluster);
    let user = view
        .users
        .iter()
        .find(|known| known.name == name)
        .ok_or_else(|| no_user(&name))?;
    let union = role_union(&view, &user.roles);
    Ok(Json(
        json!({"name": user.name, "roles": user.roles, "grants": grants_json(&union)}),
    ))
}

#[utoipa::path(
    put,
    path = "/u/{user}",
    summary = "Create or replace a user wholesale",
    description = "Needs the administrator token. Send Authorization: Bearer <token>.",
    params(("user" = String, Path, description = "The user name")),
    request_body = RolesRequest,
    responses(
        (status = 200, description = "The user is stored", body = Object),
        (status = 400, description = "The request is not valid", body = ErrorBody),
        (status = 401, description = "The token is missing or it is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost, or the token does not allow this request", body = ErrorBody),
        (status = 503, description = "The change did not get every confirmation in time", body = ErrorBody),
    )
)]
pub async fn put_user(
    Extension(cluster): Extension<Arc<Cluster>>,
    _principal: Extension<Principal>,
    path: Result<Path<String>, PathRejection>,
    body: Body,
) -> Result<Json<Value>, Fail> {
    let Path(name) = path.map_err(|e| Fail::bad(e.body_text(), "check the user name"))?;
    change_user(&cluster, name, body).await
}

#[utoipa::path(
    patch,
    path = "/u/{user}",
    summary = "Replace a user wholesale",
    description = "Needs the administrator token. Send Authorization: Bearer <token>.",
    params(("user" = String, Path, description = "The user name")),
    request_body = RolesRequest,
    responses(
        (status = 200, description = "The user is stored", body = Object),
        (status = 400, description = "The request is not valid", body = ErrorBody),
        (status = 401, description = "The token is missing or it is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost, or the token does not allow this request", body = ErrorBody),
        (status = 503, description = "The change did not get every confirmation in time", body = ErrorBody),
    )
)]
pub async fn patch_user(
    Extension(cluster): Extension<Arc<Cluster>>,
    _principal: Extension<Principal>,
    path: Result<Path<String>, PathRejection>,
    body: Body,
) -> Result<Json<Value>, Fail> {
    let Path(name) = path.map_err(|e| Fail::bad(e.body_text(), "check the user name"))?;
    change_user(&cluster, name, body).await
}

#[utoipa::path(
    delete,
    path = "/u/{user}",
    summary = "Remove a user",
    description = "Needs the administrator token. Send Authorization: Bearer <token>.",
    params(("user" = String, Path, description = "The user name")),
    responses(
        (status = 200, description = "Removed", body = Object),
        (status = 401, description = "The token is missing or it is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost, or the token does not allow this request", body = ErrorBody),
        (status = 404, description = "The user does not exist", body = ErrorBody),
        (status = 503, description = "The change did not get every confirmation in time", body = ErrorBody),
    )
)]
pub async fn delete_user(
    Extension(cluster): Extension<Arc<Cluster>>,
    _principal: Extension<Principal>,
    path: Result<Path<String>, PathRejection>,
) -> Result<Json<Value>, Fail> {
    let Path(name) = path.map_err(|e| Fail::bad(e.body_text(), "check the user name"))?;
    let view = snapshot(&cluster);
    if !view.users.iter().any(|known| known.name == name) {
        return Err(no_user(&name));
    }
    propose(&cluster, AuthChange::DeleteUser(name.clone())).await?;
    cluster.audit("delete_user", None, Some(&name));
    Ok(Json(json!({"deleted": name})))
}

#[utoipa::path(
    get,
    path = "/roles/{role}",
    summary = "A role and its grants",
    description = "Needs the Users permission for this role. Send Authorization: Bearer <token>.",
    params(("role" = String, Path, description = "The role name")),
    responses(
        (status = 200, description = "The role", body = Object),
        (status = 401, description = "The token is missing or it is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost, or the token does not allow this request", body = ErrorBody),
        (status = 404, description = "The role does not exist", body = ErrorBody),
    )
)]
pub async fn get_role(
    Extension(cluster): Extension<Arc<Cluster>>,
    _principal: Extension<Principal>,
    path: Result<Path<String>, PathRejection>,
) -> Result<Json<Value>, Fail> {
    let Path(name) = path.map_err(|e| Fail::bad(e.body_text(), "check the role name"))?;
    let view = snapshot(&cluster);
    let role = view
        .roles
        .iter()
        .find(|known| known.name == name)
        .ok_or_else(|| no_role(&name))?;
    Ok(Json(
        json!({"name": role.name, "grants": grants_json(&role.grants)}),
    ))
}

#[utoipa::path(
    put,
    path = "/roles/{role}",
    summary = "Create or replace a role wholesale",
    description = "Needs the administrator token. Send Authorization: Bearer <token>.",
    params(("role" = String, Path, description = "The role name")),
    request_body = GrantsRequest,
    responses(
        (status = 200, description = "The role is stored", body = Object),
        (status = 400, description = "The request is not valid", body = ErrorBody),
        (status = 401, description = "The token is missing or it is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost, or the token does not allow this request", body = ErrorBody),
        (status = 503, description = "The change did not get every confirmation in time", body = ErrorBody),
    )
)]
pub async fn put_role(
    Extension(cluster): Extension<Arc<Cluster>>,
    _principal: Extension<Principal>,
    path: Result<Path<String>, PathRejection>,
    body: Body,
) -> Result<Json<Value>, Fail> {
    let Path(name) = path.map_err(|e| Fail::bad(e.body_text(), "check the role name"))?;
    change_role(&cluster, name, body).await
}

#[utoipa::path(
    patch,
    path = "/roles/{role}",
    summary = "Replace a role wholesale",
    description = "Needs the administrator token. Send Authorization: Bearer <token>.",
    params(("role" = String, Path, description = "The role name")),
    request_body = GrantsRequest,
    responses(
        (status = 200, description = "The role is stored", body = Object),
        (status = 400, description = "The request is not valid", body = ErrorBody),
        (status = 401, description = "The token is missing or it is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost, or the token does not allow this request", body = ErrorBody),
        (status = 503, description = "The change did not get every confirmation in time", body = ErrorBody),
    )
)]
pub async fn patch_role(
    Extension(cluster): Extension<Arc<Cluster>>,
    _principal: Extension<Principal>,
    path: Result<Path<String>, PathRejection>,
    body: Body,
) -> Result<Json<Value>, Fail> {
    let Path(name) = path.map_err(|e| Fail::bad(e.body_text(), "check the role name"))?;
    change_role(&cluster, name, body).await
}

#[utoipa::path(
    delete,
    path = "/roles/{role}",
    summary = "Remove a role",
    description = "Needs the administrator token. Send Authorization: Bearer <token>.",
    params(("role" = String, Path, description = "The role name")),
    responses(
        (status = 200, description = "Removed", body = Object),
        (status = 401, description = "The token is missing or it is not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost, or the token does not allow this request", body = ErrorBody),
        (status = 404, description = "The role does not exist", body = ErrorBody),
        (status = 503, description = "The change did not get every confirmation in time", body = ErrorBody),
    )
)]
pub async fn delete_role(
    Extension(cluster): Extension<Arc<Cluster>>,
    _principal: Extension<Principal>,
    path: Result<Path<String>, PathRejection>,
) -> Result<Json<Value>, Fail> {
    let Path(name) = path.map_err(|e| Fail::bad(e.body_text(), "check the role name"))?;
    let view = snapshot(&cluster);
    if !view.roles.iter().any(|known| known.name == name) {
        return Err(no_role(&name));
    }
    propose(&cluster, AuthChange::DeleteRole(name.clone())).await?;
    cluster.audit("delete_role", None, Some(&name));
    Ok(Json(json!({"deleted": name})))
}

async fn change_user(cluster: &Cluster, name: String, body: Body) -> Result<Json<Value>, Fail> {
    let body = crate::publish::read(body).await?;
    let request: RolesRequest =
        serde_json::from_slice(&body).map_err(|e| Fail::bad(e.to_string(), USER_BODY))?;
    let reply = json!({"name": name.clone(), "roles": request.roles.clone()});
    propose(
        cluster,
        AuthChange::PutUser(User {
            name: name.clone(),
            roles: request.roles,
        }),
    )
    .await?;
    cluster.audit("put_user", None, Some(&name));
    Ok(Json(reply))
}

async fn change_role(cluster: &Cluster, name: String, body: Body) -> Result<Json<Value>, Fail> {
    let body = crate::publish::read(body).await?;
    let request: GrantsRequest =
        serde_json::from_slice(&body).map_err(|e| Fail::bad(e.to_string(), ROLE_BODY))?;
    let mut grants = Vec::new();
    for input in &request.grants {
        grants.push(grant_in(input)?);
    }
    let reply = json!({"name": name.clone(), "grants": grants_json(&grants)});
    propose(
        cluster,
        AuthChange::PutRole(Role {
            name: name.clone(),
            grants,
        }),
    )
    .await?;
    cluster.audit("put_role", None, Some(&name));
    Ok(Json(reply))
}
