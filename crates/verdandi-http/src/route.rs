use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::Extension;
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use futures_util::future::join_all;
use serde::Deserialize;
use serde_json::value::RawValue;
use verdandi_core::lease::Receipt;
use verdandi_net::{Hello, seal};

use crate::error::Fail;
use crate::hello::Cluster;

pub const HOP: &str = "x-vd-hop";
pub const HOP_PATH: &str = "x-vd-hop-path";
pub const PARTIAL: &str = "x-vd-partial";
const CALL: Duration = Duration::from_secs(5);
const CALL_QUERY: Duration = Duration::from_secs(6);
const HOP_SKEW_MS: u64 = 5_000;
const HOP_PREFIX: &str = "hop:";

pub type Item = (String, Box<RawValue>);

pub struct Peers {
    pub me: u64,
    pub addrs: BTreeMap<u64, String>,
    pub leaders: BTreeSet<u64>,
}

pub(crate) struct Route {
    cluster: Arc<Cluster>,
    peers: Peers,
    pub(crate) hop: bool,
    authorization: Option<String>,
}

#[derive(Deserialize)]
struct Reply {
    messages: Vec<Box<RawValue>>,
}

#[derive(Deserialize)]
struct Ident {
    id: String,
}

fn client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(CALL)
            .build()
            .unwrap_or_default()
    })
}

fn query_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(CALL_QUERY)
            .build()
            .unwrap_or_default()
    })
}

fn json(body: Bytes) -> Response {
    ([(header::CONTENT_TYPE, "application/json")], body).into_response()
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(0))
}

fn fingerprint(method: &str, path: &str) -> u64 {
    let mut hash = DefaultHasher::new();
    method.hash(&mut hash);
    path.hash(&mut hash);
    hash.finish()
}

fn parse_hop(addr: &str) -> Option<(u64, u64)> {
    let rest = addr.strip_prefix(HOP_PREFIX)?;
    let (to, path) = rest.split_once(':')?;
    Some((to.parse().ok()?, u64::from_str_radix(path, 16).ok()?))
}

impl Route {
    pub(crate) fn of(
        cluster: Option<Extension<Arc<Cluster>>>,
        headers: &HeaderMap,
    ) -> Result<Option<Route>, Fail> {
        let Some(Extension(cluster)) = cluster else {
            return Ok(None);
        };
        let Some(peers) = cluster.peers.as_ref().map(|peers| peers()) else {
            return Ok(None);
        };
        let hop = match headers.get(HOP) {
            None => false,
            Some(value) => {
                let sealed = value
                    .to_str()
                    .ok()
                    .and_then(|text| STANDARD.decode(text).ok())
                    .unwrap_or_default();
                let hello = cluster.accept(&sealed)?.0;
                let Some((target, path)) = parse_hop(&hello.addr) else {
                    return Err(Fail::new(
                        StatusCode::FORBIDDEN,
                        "the hop header is not valid",
                        "send the request without the hop header",
                    ));
                };
                let sent = headers
                    .get(HOP_PATH)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| u64::from_str_radix(v, 16).ok());
                if target != peers.me
                    || sent != Some(path)
                    || hello.sent_ms.abs_diff(now_ms()) > HOP_SKEW_MS
                {
                    return Err(Fail::new(
                        StatusCode::FORBIDDEN,
                        "the hop header is not valid",
                        "send the request without the hop header",
                    ));
                }
                true
            }
        };
        let authorization = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        Ok(Some(Route {
            cluster,
            peers,
            hop,
            authorization,
        }))
    }

    pub(crate) fn foreign(&self, receipt: Receipt) -> bool {
        !self.hop && receipt.issuer() != self.peers.me
    }

    fn token(&self, to: u64, path: u64) -> Option<String> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
        let hello = Hello {
            node: self.peers.me,
            addr: format!("{HOP_PREFIX}{to}:{path:016x}"),
            incarnation: 0,
            sent_ms: u64::try_from(now.as_millis()).ok()?,
            cluster: None,
        };
        seal(&self.cluster.key.current, &hello)
            .ok()
            .map(|sealed| STANDARD.encode(sealed))
    }

    pub(crate) fn me(&self) -> u64 {
        self.peers.me
    }

    pub(crate) async fn call(
        &self,
        id: u64,
        method: Method,
        path: &str,
        body: Bytes,
    ) -> Option<(StatusCode, Bytes)> {
        let mut addr: SocketAddr = self.peers.addrs.get(&id)?.parse().ok()?;
        addr.set_port(self.cluster.http_port(id));
        let path_id = fingerprint(method.as_str(), path);
        let mut request = client()
            .request(method, format!("http://{addr}{path}"))
            .header(HOP, self.token(id, path_id)?)
            .header(HOP_PATH, format!("{path_id:016x}"))
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(authorization) = self.authorization.as_deref() {
            request = request.header(header::AUTHORIZATION, authorization);
        }
        let sent = request.body(body).send().await.ok()?;
        let status = sent.status();
        Some((status, sent.bytes().await.ok()?))
    }

    pub(crate) async fn ask_all(&self, path: &str) -> Vec<(u64, Option<Bytes>)> {
        let asked = self
            .peers
            .addrs
            .keys()
            .copied()
            .filter(|id| *id != self.peers.me);
        join_all(asked.map(|id| async move { (id, self.ask(id, path).await) })).await
    }

    pub(crate) async fn ask_one(&self, id: u64, path: &str) -> Option<Bytes> {
        self.ask(id, path).await
    }

    async fn ask(&self, id: u64, path: &str) -> Option<Bytes> {
        let mut addr: SocketAddr = self.peers.addrs.get(&id)?.parse().ok()?;
        addr.set_port(self.cluster.http_port(id));
        let path_id = fingerprint(Method::GET.as_str(), path);
        let mut request = query_client()
            .request(Method::GET, format!("http://{addr}{path}"))
            .header(HOP, self.token(id, path_id)?)
            .header(HOP_PATH, format!("{path_id:016x}"));
        if let Some(authorization) = self.authorization.as_deref() {
            request = request.header(header::AUTHORIZATION, authorization);
        }
        let sent = request.send().await.ok()?;
        if sent.status() != StatusCode::OK {
            return None;
        }
        sent.bytes().await.ok()
    }

    pub(crate) async fn take(&self, path: &str) -> Option<Response> {
        for id in self.peers.leaders.iter().filter(|id| **id != self.peers.me) {
            if let Some((StatusCode::OK, body)) =
                self.call(*id, Method::GET, path, Bytes::new()).await
            {
                return Some(json(body));
            }
        }
        None
    }

    pub(crate) async fn settle(
        &self,
        receipt: Receipt,
        method: Method,
        body: Bytes,
    ) -> Result<Response, Fail> {
        let path = format!("/r/{receipt}");
        match self.call(receipt.issuer(), method, &path, body).await {
            Some((status, body)) => Ok((status, json(body)).into_response()),
            None => Err(Fail::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "the node that issued the receipt does not answer",
                "retry later; the messages come again when the lease ends",
            )),
        }
    }

    pub(crate) async fn merge(
        &self,
        local: Vec<Item>,
        path: &str,
        limit: usize,
    ) -> (Vec<Item>, usize) {
        let asked = self.peers.addrs.keys().filter(|id| **id != self.peers.me);
        let answers =
            join_all(asked.map(|id| self.call(*id, Method::GET, path, Bytes::new()))).await;
        let mut all: BTreeMap<String, Box<RawValue>> = local.into_iter().collect();
        let mut missing = 0;
        for answer in answers {
            let Some((StatusCode::OK, body)) = answer else {
                missing += 1;
                continue;
            };
            let Ok(reply) = serde_json::from_slice::<Reply>(&body) else {
                missing += 1;
                continue;
            };
            for raw in reply.messages {
                if let Ok(Ident { id }) = serde_json::from_str(raw.get()) {
                    all.insert(id, raw);
                }
            }
        }
        (all.into_iter().take(limit).collect(), missing)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &[u8; 32] = b"0123456789abcdef0123456789abcdef";
    const ME: u64 = 7;

    fn cluster() -> Arc<Cluster> {
        Arc::new(
            Cluster::new(
                KEY.to_vec(),
                Box::new(|_| Vec::new()),
                Box::new(String::new),
            )
            .with_peers(Box::new(|| Peers {
                me: ME,
                addrs: BTreeMap::new(),
                leaders: BTreeSet::new(),
            })),
        )
    }

    fn sealed_hop(target: u64, path: u64, sent_ms: u64) -> Vec<u8> {
        let hello = Hello {
            node: ME,
            addr: format!("{HOP_PREFIX}{target}:{path:016x}"),
            incarnation: 0,
            sent_ms,
            cluster: None,
        };
        seal(KEY, &hello).unwrap()
    }

    fn hop_headers(hop: &[u8], path: u64) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(HOP, STANDARD.encode(hop).parse().unwrap());
        headers.insert(HOP_PATH, format!("{path:016x}").parse().unwrap());
        headers
    }

    fn refused(result: Result<Option<Route>, Fail>) -> StatusCode {
        result.err().unwrap().into_response().status()
    }

    #[test]
    fn a_well_sealed_hop_is_accepted() {
        let path = fingerprint("GET", "/s/orders");
        let headers = hop_headers(&sealed_hop(ME, path, now_ms()), path);
        let route = Route::of(Some(Extension(cluster())), &headers)
            .unwrap()
            .unwrap();
        assert!(route.hop);
    }

    #[test]
    fn a_hop_sealed_for_another_node_is_refused() {
        let path = fingerprint("GET", "/s/orders");
        let headers = hop_headers(&sealed_hop(ME + 1, path, now_ms()), path);
        assert_eq!(
            refused(Route::of(Some(Extension(cluster())), &headers)),
            StatusCode::FORBIDDEN
        );
    }

    #[test]
    fn a_hop_whose_path_header_does_not_match_is_refused() {
        let path = fingerprint("GET", "/s/orders");
        let headers = hop_headers(
            &sealed_hop(ME, path, now_ms()),
            fingerprint("GET", "/s/other"),
        );
        assert_eq!(
            refused(Route::of(Some(Extension(cluster())), &headers)),
            StatusCode::FORBIDDEN
        );
    }

    #[test]
    fn a_hop_six_seconds_old_is_refused_inside_the_hello_window() {
        let path = fingerprint("GET", "/s/orders");
        let sealed = sealed_hop(ME, path, now_ms() - 6_000);
        assert!(cluster().accept(&sealed).is_ok());
        let headers = hop_headers(&sealed, path);
        assert_eq!(
            refused(Route::of(Some(Extension(cluster())), &headers)),
            StatusCode::FORBIDDEN
        );
    }

    #[test]
    fn the_authorization_header_is_captured() {
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, "Bearer x".parse().unwrap());
        let route = Route::of(Some(Extension(cluster())), &headers)
            .unwrap()
            .unwrap();
        assert_eq!(route.authorization.as_deref(), Some("Bearer x"));
    }

    #[test]
    fn a_hop_token_names_one_target_and_one_request() {
        let first = fingerprint("GET", "/s/orders");
        let token = format!("{HOP_PREFIX}7:{first:016x}");
        assert_eq!(parse_hop(&token), Some((7, first)));
        let other = fingerprint("GET", "/s/other");
        assert_ne!(first, other);
        assert_eq!(
            parse_hop(&format!("{HOP_PREFIX}8:{first:016x}")),
            Some((8, first))
        );
        assert_eq!(parse_hop("hop"), None);
        assert_eq!(parse_hop("hop:7"), None);
    }
}
