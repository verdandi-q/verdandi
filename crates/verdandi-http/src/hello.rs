use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::Extension;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::IntoResponse;
use serde_json::json;
use verdandi_core::auth::{
    TokenRecord, admin_token, digests_equal, hash_secret, hkdf_sha256, parse,
};
use verdandi_core::chaos::Chaos;
use verdandi_core::group::GroupStats;
use verdandi_core::keys::{Keys, fingerprint};
use verdandi_net::{Hello, open_any_versioned};

use crate::auth::{AuthFn, ProposeFn, RandomFn};
use crate::error::Fail;

pub const SKEW_MS: u64 = 30_000;
const SEEN_FOR: Duration = Duration::from_secs(60);
const SEEN_MAX: usize = 4096;
const DENIED_EVERY: Duration = Duration::from_secs(1);
const DEFAULT_HTTP_PORT: u16 = 8080;

pub const HOP_ADDR: &str = "hop";

const BEARER_INFO: &[u8] = b"verdandi bearer key";

type PressureFn = Box<dyn Fn() -> (Option<u64>, Option<u64>) + Send + Sync>;

type CopiesFn = Box<dyn Fn() -> (u8, u8, u8) + Send + Sync>;
type PeersFn = Box<dyn Fn() -> crate::route::Peers + Send + Sync>;
type DebtFn = Box<dyn Fn() -> u64 + Send + Sync>;
type ZonesFn = Box<dyn Fn() -> (usize, usize) + Send + Sync>;
type FailingFn = Box<dyn Fn() -> Vec<(String, usize)> + Send + Sync>;
type GroupsFn = Box<dyn Fn() -> Vec<(String, GroupStats)> + Send + Sync>;
type SealerFn = Box<dyn Fn(Hello, &[u8]) -> Vec<u8> + Send + Sync>;
type VersionFn = Box<dyn Fn(u64, u8) + Send + Sync>;

pub type AuditFn = Box<dyn Fn(String) + Send + Sync>;

pub struct Cluster {
    pub(crate) key: Keys,
    pub(crate) peers: Option<PeersFn>,
    pub(crate) http_ports: BTreeMap<u64, u16>,
    hello: SealerFn,
    status: Box<dyn Fn() -> String + Send + Sync>,
    seen: Mutex<HashMap<u64, Instant>>,
    pub(crate) version: Option<VersionFn>,
    pub(crate) health: Option<Health>,
    pub(crate) ask: Option<crate::nodes::Ask>,
    pub(crate) chaos: Option<Arc<Chaos>>,
    pub(crate) scale: Option<Box<dyn Fn() -> (usize, u8) + Send + Sync>>,
    pub(crate) copies: Option<CopiesFn>,
    pub(crate) pressure: Option<PressureFn>,
    pub(crate) debt: Option<DebtFn>,
    pub(crate) zones: Option<ZonesFn>,
    pub(crate) failing: Option<FailingFn>,
    pub(crate) groups: Option<GroupsFn>,
    pub(crate) backup: bool,
    pub(crate) auth: Option<AuthFn>,
    pub(crate) propose: Option<ProposeFn>,
    pub(crate) random: Option<RandomFn>,
    pub(crate) audit: Option<AuditFn>,
    denied: Mutex<HashMap<String, Instant>>,
    admins: OnceLock<Vec<TokenRecord>>,
}

pub struct Health {
    pub held: Box<dyn Fn() -> bool + Send + Sync>,
    pub stopping: Box<dyn Fn() -> bool + Send + Sync>,
}

impl Cluster {
    pub fn new(
        key: Vec<u8>,
        hello: Box<dyn Fn(Hello) -> Vec<u8> + Send + Sync>,
        status: Box<dyn Fn() -> String + Send + Sync>,
    ) -> Cluster {
        Cluster::new_with_sealer(Keys::single(key), Box::new(move |h, _key| hello(h)), status)
    }

    pub fn new_with_sealer(
        key: Keys,
        hello: SealerFn,
        status: Box<dyn Fn() -> String + Send + Sync>,
    ) -> Cluster {
        Cluster {
            key,
            peers: None,
            http_ports: BTreeMap::new(),
            hello,
            status,
            seen: Mutex::default(),
            version: None,
            health: None,
            ask: None,
            chaos: None,
            scale: None,
            copies: None,
            pressure: None,
            debt: None,
            zones: None,
            failing: None,
            groups: None,
            backup: false,
            auth: None,
            propose: None,
            random: None,
            audit: None,
            denied: Mutex::default(),
            admins: OnceLock::new(),
        }
    }

    pub fn with_health(mut self, health: Health) -> Cluster {
        self.health = Some(health);
        self
    }

    pub fn with_version(mut self, version: VersionFn) -> Cluster {
        self.version = Some(version);
        self
    }

    pub fn with_ask(mut self, ask: crate::nodes::Ask) -> Cluster {
        self.ask = Some(ask);
        self
    }

    pub fn with_chaos(mut self, chaos: Arc<Chaos>) -> Cluster {
        self.chaos = Some(chaos);
        self
    }

    pub fn with_scale(mut self, scale: Box<dyn Fn() -> (usize, u8) + Send + Sync>) -> Cluster {
        self.scale = Some(scale);
        self
    }

    pub fn with_copies(mut self, copies: CopiesFn) -> Cluster {
        self.copies = Some(copies);
        self
    }

    pub fn with_pressure(mut self, pressure: PressureFn) -> Cluster {
        self.pressure = Some(pressure);
        self
    }

    pub fn with_debt(mut self, debt: DebtFn) -> Cluster {
        self.debt = Some(debt);
        self
    }

    pub fn with_zones(mut self, zones: ZonesFn) -> Cluster {
        self.zones = Some(zones);
        self
    }

    pub fn with_failing(mut self, failing: FailingFn) -> Cluster {
        self.failing = Some(failing);
        self
    }

    pub fn with_groups(mut self, groups: GroupsFn) -> Cluster {
        self.groups = Some(groups);
        self
    }

    pub fn with_backup(mut self, backup: bool) -> Cluster {
        self.backup = backup;
        self
    }

    pub fn with_peers(mut self, peers: PeersFn) -> Cluster {
        self.peers = Some(peers);
        self
    }

    pub fn with_http_port(mut self, node: u64, port: u16) -> Cluster {
        self.http_ports.insert(node, port);
        self
    }

    pub(crate) fn http_port(&self, node: u64) -> u16 {
        self.http_ports
            .get(&node)
            .copied()
            .unwrap_or(DEFAULT_HTTP_PORT)
    }

    pub fn with_auth(mut self, auth: AuthFn) -> Cluster {
        self.auth = Some(auth);
        self
    }

    pub fn with_propose(mut self, propose: ProposeFn) -> Cluster {
        self.propose = Some(propose);
        self
    }

    pub fn with_random(mut self, random: RandomFn) -> Cluster {
        self.random = Some(random);
        self
    }

    pub fn with_audit(mut self, audit: AuditFn) -> Cluster {
        self.audit = Some(audit);
        self
    }

    pub(crate) fn audit(&self, event: &str, token: Option<&str>, detail: Option<&str>) {
        let Some(audit) = &self.audit else {
            return;
        };
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis());
        let at_ms = u64::try_from(now).unwrap_or(0);
        let Ok(line) = serde_json::to_string(&json!({
            "at_ms": at_ms,
            "event": event,
            "token": token,
            "detail": detail,
        })) else {
            return;
        };
        audit(line);
    }

    pub(crate) fn audit_denied(&self, token: Option<&str>) {
        let key = token.unwrap_or("none").to_owned();
        let mut denied = self.denied.lock().unwrap();
        denied.retain(|_, at| at.elapsed() < DENIED_EVERY);
        if denied.contains_key(&key) || denied.len() >= SEEN_MAX {
            return;
        }
        denied.insert(key, Instant::now());
        drop(denied);
        self.audit("denied", token, None);
    }

    pub(crate) fn admins(&self) -> &[TokenRecord] {
        self.admins.get_or_init(|| {
            self.key
                .all()
                .map(|key| {
                    let (_, secret) = parse(&admin_token(key)).expect("the admin token parses");
                    TokenRecord {
                        id: "admin".to_owned(),
                        secret_hash: hash_secret(&secret),
                        user: "admin".to_owned(),
                        grants: Vec::new(),
                    }
                })
                .collect()
        })
    }

    pub(crate) fn rotation(&self) -> Option<(String, String)> {
        let next = self.key.next.as_ref()?;
        Some((fingerprint(&self.key.current), fingerprint(next)))
    }

    pub(crate) fn accept(&self, sealed: &[u8]) -> Result<(Hello, u8, &[u8]), Fail> {
        let bad = || refuse(StatusCode::BAD_REQUEST, "the hello is not valid");
        let (hello, wire, key) = open_any_versioned(&self.key, sealed).map_err(|_| bad())?;
        let now = u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_millis()),
        )
        .unwrap_or(0);
        if hello.sent_ms.abs_diff(now) > SKEW_MS {
            return Err(refuse(StatusCode::BAD_REQUEST, "the hello clock is off"));
        }
        Ok((hello, wire, key))
    }

    fn fresh(&self, sealed: &[u8]) -> bool {
        let mut hasher = DefaultHasher::new();
        sealed.hash(&mut hasher);
        let id = hasher.finish();
        let mut seen = self.seen.lock().unwrap();
        seen.retain(|_, at| at.elapsed() < SEEN_FOR);
        if seen.len() >= SEEN_MAX || seen.contains_key(&id) {
            return false;
        }
        seen.insert(id, Instant::now());
        true
    }
}

fn refuse(status: StatusCode, why: &'static str) -> Fail {
    Fail::new(status, why, "send a fresh sealed hello")
}

pub(crate) fn bearer_key(cluster: &Cluster, headers: &HeaderMap) -> Result<(), Fail> {
    if cluster.auth.is_some() {
        return Ok(());
    }
    let sent = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(|v| key_digest(v.as_bytes()));
    let accepted = sent.is_some_and(|sent| {
        cluster
            .key
            .all()
            .any(|key| digests_equal(&sent, &key_digest(key)))
    });
    if accepted {
        return Ok(());
    }
    Err(Fail::new(
        StatusCode::UNAUTHORIZED,
        "the bearer is missing or it is not the cluster key",
        "send Authorization: Bearer <cluster key>",
    ))
}

fn key_digest(key: &[u8]) -> [u8; 32] {
    let mut secret = [0u8; 24];
    hkdf_sha256(key, BEARER_INFO, &mut secret);
    hash_secret(&secret)
}

pub async fn hello(
    Extension(cluster): Extension<Arc<Cluster>>,
    body: Bytes,
) -> Result<impl IntoResponse, Fail> {
    let (hello, wire, key) = cluster.accept(&body)?;
    if !cluster.fresh(&body) {
        return Err(refuse(
            StatusCode::CONFLICT,
            "the hello is a repeat, or too many hellos came",
        ));
    }
    if hello.addr == HOP_ADDR || hello.addr.starts_with("hop:") {
        return Err(refuse(StatusCode::BAD_REQUEST, "the hello is not valid"));
    }
    if let Some(version) = &cluster.version {
        version(hello.node, wire);
    }
    let reply = (cluster.hello)(hello, key);
    if reply.is_empty() {
        return Err(refuse(StatusCode::INTERNAL_SERVER_ERROR, "no reply"));
    }
    Ok(reply)
}

pub async fn status(
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
) -> Result<String, Fail> {
    bearer_key(&cluster, &headers)?;
    Ok((cluster.status)())
}

#[cfg(test)]
mod tests {
    use super::*;
    use verdandi_net::seal;

    fn token(node: u64, addr: &str) -> Vec<u8> {
        let sent_ms = u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap();
        let hello = Hello {
            node,
            addr: addr.to_owned(),
            incarnation: 0,
            sent_ms,
            cluster: None,
        };
        seal(b"0123456789abcdef0123456789abcdef", &hello).unwrap()
    }

    #[test]
    fn a_cluster_reports_each_nodes_http_port() {
        let cluster = Cluster::new(
            b"0123456789abcdef0123456789abcdef".to_vec(),
            Box::new(|_| Vec::new()),
            Box::new(String::new),
        );
        assert_eq!(cluster.http_port(1), 8080);
        assert_eq!(cluster.http_port(2), 8080);
        assert_eq!(cluster.http_port(99), 8080);
        let cluster = cluster.with_http_port(2, 9000);
        assert_eq!(cluster.http_port(2), 9000);
        assert_eq!(cluster.http_port(1), 8080);
    }

    #[test]
    fn many_hop_tokens_pass_and_a_hello_still_works_after_them() {
        let cluster = Cluster::new(
            b"0123456789abcdef0123456789abcdef".to_vec(),
            Box::new(|_| Vec::new()),
            Box::new(String::new),
        );
        for node in 0..(SEEN_MAX as u64 + 100) {
            assert!(cluster.accept(&token(node, HOP_ADDR)).is_ok(), "hop {node}");
        }
        assert!(cluster.fresh(&token(1, "10.0.0.1:7946")));
    }
}
