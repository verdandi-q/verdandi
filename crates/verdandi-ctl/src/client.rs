use std::io::Read;
use std::time::Duration;

use reqwest::header::HeaderValue;
use reqwest::{Method, StatusCode};
use serde_json::{Map, Value, json};

use crate::args::{Command, Globals, Source};

const MAX_BODY: u64 = 16 * 1024 * 1024;

pub struct Reply {
    pub status: StatusCode,
    pub bytes: Vec<u8>,
}

pub enum Failure {
    Usage(String),
    Connect(String),
}

pub struct Client {
    http: reqwest::Client,
    base: String,
    token: Option<String>,
    timeout: Duration,
}

impl Client {
    pub fn new(globals: &Globals) -> Result<Client, Failure> {
        let parsed = reqwest::Url::parse(&globals.url)
            .map_err(|e| Failure::Usage(format!("--url is not a URL: {e}")))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(Failure::Usage(format!(
                "--url must use http or https, not {}",
                parsed.scheme()
            )));
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err(Failure::Usage(
                "--url must not have a query or a fragment".to_owned(),
            ));
        }
        if let Some(token) = &globals.token {
            token
                .parse::<HeaderValue>()
                .map_err(|e| Failure::Usage(format!("--token is not a header value: {e}")))?;
        }
        let timeout = Duration::from_secs(globals.timeout);
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| Failure::Usage(format!("the HTTP client did not start: {e}")))?;
        let base = parsed.to_string();
        let base = base.trim_end_matches('/').to_owned();
        Ok(Client {
            http,
            base,
            token: globals.token.clone(),
            timeout,
        })
    }

    pub async fn execute(&self, command: &Command) -> Result<Reply, Failure> {
        match command {
            Command::Status => self.send(Method::GET, "", &[], None, Vec::new()).await,
            Command::Publish {
                stream,
                source,
                idempotency_key,
                delay,
            } => {
                let body = source_bytes(source)?;
                let mut headers = Vec::new();
                if let Some(key) = idempotency_key {
                    headers.push(("Idempotency-Key".to_owned(), key.clone()));
                }
                if matches!(source, Source::Value(text) if serde_json::from_str::<Value>(text).is_ok())
                {
                    headers.push(("Content-Type".to_owned(), "application/json".to_owned()));
                }
                let query = delay
                    .iter()
                    .map(|delay| ("delay".to_owned(), delay.clone()))
                    .collect::<Vec<_>>();
                self.send(
                    Method::POST,
                    &format!("/s/{stream}"),
                    &query,
                    Some(body),
                    headers,
                )
                .await
            }
            Command::Take {
                stream,
                group,
                limit,
                lease,
                wait,
                max_bytes,
            } => {
                let mut query = vec![("group".to_owned(), group.clone())];
                for (name, value) in [
                    ("limit", limit),
                    ("lease", lease),
                    ("wait", wait),
                    ("max_bytes", max_bytes),
                ] {
                    if let Some(value) = value {
                        query.push((name.to_owned(), value.to_string()));
                    }
                }
                self.send_with_timeout(
                    Method::GET,
                    &format!("/s/{stream}"),
                    &query,
                    None,
                    Vec::new(),
                    self.request_timeout(*wait),
                )
                .await
            }
            Command::Ack { receipt, ids } => {
                if ids.is_empty() {
                    self.send(
                        Method::DELETE,
                        &format!("/r/{receipt}"),
                        &[],
                        None,
                        Vec::new(),
                    )
                    .await
                } else {
                    let body = encode(&json!({ "ack": ids }))?;
                    self.send(
                        Method::POST,
                        &format!("/r/{receipt}"),
                        &[],
                        Some(body),
                        json_headers(),
                    )
                    .await
                }
            }
            Command::Settle {
                receipt,
                ack,
                nack,
                dead,
                delay,
                extend,
                reply,
            } => {
                let body = settle_body(ack, nack, dead, *delay, *extend, reply)?;
                self.send(
                    Method::POST,
                    &format!("/r/{receipt}"),
                    &[],
                    Some(body),
                    json_headers(),
                )
                .await
            }
            Command::Read {
                stream,
                from,
                limit,
            } => {
                let mut query = Vec::new();
                if let Some(from) = from {
                    query.push(("from".to_owned(), from.clone()));
                }
                if let Some(limit) = limit {
                    query.push(("limit".to_owned(), limit.to_string()));
                }
                self.send(
                    Method::GET,
                    &format!("/s/{stream}"),
                    &query,
                    None,
                    Vec::new(),
                )
                .await
            }
            Command::Bulk { file } => {
                let body = limited_file_bytes(file)?;
                self.send(Method::POST, "/bulk", &[], Some(body), json_headers())
                    .await
            }
            Command::Delete { stream, confirm } => {
                let query = vec![("confirm".to_owned(), confirm.clone())];
                self.send(
                    Method::DELETE,
                    &format!("/s/{stream}"),
                    &query,
                    None,
                    Vec::new(),
                )
                .await
            }
            Command::GroupShow { group } => {
                self.send(Method::GET, &format!("/g/{group}"), &[], None, Vec::new())
                    .await
            }
            Command::GroupRewind { group, from } => {
                let body = encode(&json!({ "from": from }))?;
                self.send(
                    Method::PUT,
                    &format!("/g/{group}"),
                    &[],
                    Some(body),
                    json_headers(),
                )
                .await
            }
            Command::GroupRedrive { group } => {
                let body = encode(&json!({ "redrive": "dead" }))?;
                self.send(
                    Method::PUT,
                    &format!("/g/{group}"),
                    &[],
                    Some(body),
                    json_headers(),
                )
                .await
            }
            Command::GroupPatch { group, file } => {
                let body = file_bytes(file)?;
                self.send(
                    Method::PATCH,
                    &format!("/g/{group}"),
                    &[],
                    Some(body),
                    json_headers(),
                )
                .await
            }
            Command::GroupDelete { group } => {
                self.send(
                    Method::DELETE,
                    &format!("/g/{group}"),
                    &[],
                    None,
                    Vec::new(),
                )
                .await
            }
            Command::Query {
                stream,
                filter,
                since,
                until,
                as_of,
                limit,
                format,
            } => {
                let mut query = vec![("stream".to_owned(), stream.clone())];
                let pairs = [
                    ("where", filter.clone()),
                    ("since", since.clone()),
                    ("until", until.clone()),
                    ("asOf", as_of.clone()),
                    ("limit", limit.map(|limit| limit.to_string())),
                    ("format", format.clone()),
                ];
                for (name, value) in pairs {
                    if let Some(value) = value {
                        query.push((name.to_owned(), value));
                    }
                }
                self.send(Method::GET, "/q", &query, None, Vec::new()).await
            }
            Command::Schema { stream } => {
                self.send(
                    Method::GET,
                    &format!("/s/{stream}/schema"),
                    &[],
                    None,
                    Vec::new(),
                )
                .await
            }
            Command::Graphql { source } => {
                let text = match source {
                    Source::Value(text) => text.clone(),
                    Source::File(path) => String::from_utf8(file_bytes(path)?)
                        .map_err(|e| Failure::Usage(format!("{}: {e}", path.display())))?,
                    Source::Stdin => {
                        return Err(Failure::Usage("graphql takes a query or --file".to_owned()));
                    }
                };
                let body = encode(&json!({ "query": text }))?;
                self.send(Method::POST, "/graphql", &[], Some(body), json_headers())
                    .await
            }
            Command::TokenList => {
                self.send(Method::GET, "/tokens", &[], None, Vec::new())
                    .await
            }
            Command::TokenMint { file } => {
                let body = file_bytes(file)?;
                self.send(Method::POST, "/tokens", &[], Some(body), json_headers())
                    .await
            }
            Command::TokenRevoke { id } => {
                self.send(
                    Method::DELETE,
                    &format!("/tokens/{id}"),
                    &[],
                    None,
                    Vec::new(),
                )
                .await
            }
            Command::UserShow { user } => {
                self.send(Method::GET, &format!("/u/{user}"), &[], None, Vec::new())
                    .await
            }
            Command::UserSet { user, file } => {
                let body = file_bytes(file)?;
                self.send(
                    Method::PUT,
                    &format!("/u/{user}"),
                    &[],
                    Some(body),
                    json_headers(),
                )
                .await
            }
            Command::UserPatch { user, file } => {
                let body = file_bytes(file)?;
                self.send(
                    Method::PATCH,
                    &format!("/u/{user}"),
                    &[],
                    Some(body),
                    json_headers(),
                )
                .await
            }
            Command::UserDelete { user } => {
                self.send(Method::DELETE, &format!("/u/{user}"), &[], None, Vec::new())
                    .await
            }
            Command::RoleShow { role } => {
                self.send(
                    Method::GET,
                    &format!("/roles/{role}"),
                    &[],
                    None,
                    Vec::new(),
                )
                .await
            }
            Command::RoleSet { role, file } => {
                let body = file_bytes(file)?;
                self.send(
                    Method::PUT,
                    &format!("/roles/{role}"),
                    &[],
                    Some(body),
                    json_headers(),
                )
                .await
            }
            Command::RolePatch { role, file } => {
                let body = file_bytes(file)?;
                self.send(
                    Method::PATCH,
                    &format!("/roles/{role}"),
                    &[],
                    Some(body),
                    json_headers(),
                )
                .await
            }
            Command::RoleDelete { role } => {
                self.send(
                    Method::DELETE,
                    &format!("/roles/{role}"),
                    &[],
                    None,
                    Vec::new(),
                )
                .await
            }
            Command::Whoami => {
                self.send(Method::GET, "/whoami", &[], None, Vec::new())
                    .await
            }
            Command::NodeShow { node } => {
                self.send(Method::GET, &format!("/n/{node}"), &[], None, Vec::new())
                    .await
            }
            Command::NodeDrain { node } => {
                self.send(
                    Method::POST,
                    &format!("/n/{node}/drain"),
                    &[],
                    None,
                    Vec::new(),
                )
                .await
            }
            Command::NodeAcceptLoss { node, confirm } => {
                let query = vec![("confirm".to_owned(), confirm.clone())];
                self.send(
                    Method::POST,
                    &format!("/n/{node}/accept-loss"),
                    &query,
                    None,
                    Vec::new(),
                )
                .await
            }
            Command::NodeChaos { node, spec } => match spec {
                Some(spec) => {
                    self.send(
                        Method::POST,
                        &format!("/n/{node}/chaos"),
                        &[],
                        Some(spec.clone().into_bytes()),
                        vec![("content-type".to_owned(), "text/plain".to_owned())],
                    )
                    .await
                }
                None => {
                    self.send(
                        Method::GET,
                        &format!("/n/{node}/chaos"),
                        &[],
                        None,
                        Vec::new(),
                    )
                    .await
                }
            },
            Command::AdminToken { .. } => {
                Err(Failure::Usage("admin-token makes no request".to_owned()))
            }
        }
    }

    async fn send(
        &self,
        method: Method,
        path: &str,
        query: &[(String, String)],
        body: Option<Vec<u8>>,
        headers: Vec<(String, String)>,
    ) -> Result<Reply, Failure> {
        self.send_with_timeout(method, path, query, body, headers, None)
            .await
    }

    async fn send_with_timeout(
        &self,
        method: Method,
        path: &str,
        query: &[(String, String)],
        body: Option<Vec<u8>>,
        headers: Vec<(String, String)>,
        timeout: Option<Duration>,
    ) -> Result<Reply, Failure> {
        let mut url = reqwest::Url::parse(&self.url(path))
            .map_err(|e| Failure::Usage(format!("{path} is not a URL: {e}")))?;
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        let mut request = self.http.request(method, url);
        if let Some(timeout) = timeout {
            request = request.timeout(timeout);
        }
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        for (name, value) in headers {
            request = request.header(name, value);
        }
        if let Some(body) = body {
            request = request.body(body);
        }
        let response = request
            .send()
            .await
            .map_err(|e| Failure::Connect(e.to_string()))?;
        let status = response.status();
        let bytes = response
            .bytes()
            .await
            .map_err(|e| Failure::Connect(e.to_string()))?
            .to_vec();
        Ok(Reply { status, bytes })
    }

    fn request_timeout(&self, wait: Option<u64>) -> Option<Duration> {
        wait.map(|wait| {
            self.timeout
                .max(Duration::from_secs(wait.saturating_add(5)))
        })
    }

    fn url(&self, path: &str) -> String {
        if path.is_empty() {
            self.base.clone()
        } else {
            format!("{}{}", self.base, path)
        }
    }
}

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_owned(), "application/json".to_owned())]
}

fn encode(value: &Value) -> Result<Vec<u8>, Failure> {
    serde_json::to_vec(value)
        .map_err(|e| Failure::Usage(format!("the request body is not valid JSON: {e}")))
}

fn settle_body(
    ack: &[String],
    nack: &[String],
    dead: &[String],
    delay: Option<u64>,
    extend: Option<u64>,
    reply: &Option<Value>,
) -> Result<Vec<u8>, Failure> {
    let mut body = Map::new();
    if !ack.is_empty() {
        body.insert("ack".to_owned(), json!(ack));
    }
    if !nack.is_empty() {
        let items = nack
            .iter()
            .map(|id| {
                let mut item = Map::new();
                item.insert("id".to_owned(), json!(id));
                if let Some(delay) = delay {
                    item.insert("delay".to_owned(), json!(delay));
                }
                Value::Object(item)
            })
            .collect::<Vec<_>>();
        body.insert("nack".to_owned(), Value::Array(items));
    }
    if !dead.is_empty() {
        let items = dead
            .iter()
            .map(|id| json!({ "id": id }))
            .collect::<Vec<_>>();
        body.insert("dead".to_owned(), Value::Array(items));
    }
    if let Some(extend) = extend {
        if extend == 0 {
            return Err(Failure::Usage("--extend must be at least 1".to_owned()));
        }
        body.insert("extend".to_owned(), json!(extend));
    }
    if let Some(reply) = reply {
        body.insert("reply".to_owned(), reply.clone());
    }
    encode(&Value::Object(body))
}

fn source_bytes(source: &Source) -> Result<Vec<u8>, Failure> {
    match source {
        Source::Value(text) => Ok(text.as_bytes().to_vec()),
        Source::File(path) => limited_file_bytes(path),
        Source::Stdin => read_limited(std::io::stdin(), "stdin"),
    }
}

fn file_bytes(path: &std::path::Path) -> Result<Vec<u8>, Failure> {
    std::fs::read(path).map_err(|e| Failure::Usage(format!("{}: {e}", path.display())))
}

fn limited_file_bytes(path: &std::path::Path) -> Result<Vec<u8>, Failure> {
    let file = std::fs::File::open(path)
        .map_err(|e| Failure::Usage(format!("{}: {e}", path.display())))?;
    read_limited(file, &path.display().to_string())
}

fn read_limited(reader: impl Read, what: &str) -> Result<Vec<u8>, Failure> {
    let mut bytes = Vec::new();
    let mut limited = reader.take(MAX_BODY + 1);
    limited
        .read_to_end(&mut bytes)
        .map_err(|e| Failure::Usage(format!("{what}: {e}")))?;
    if bytes.len() as u64 > MAX_BODY {
        return Err(Failure::Usage(format!("{what} is over 16 MiB")));
    }
    Ok(bytes)
}
