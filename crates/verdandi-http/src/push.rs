use std::collections::{BTreeMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::value::RawValue;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;
use verdandi_core::group::Push;
use verdandi_core::ids::MessageId;
use verdandi_core::lease::{Bury, Nack, Receipt, Settle};
use verdandi_store::engine::{Handle, SettleBy, Take, Taken};

use crate::groups::push_host;
use crate::take::gather;

pub trait Share: Send + Sync {
    fn publish(&self, url: &str, limit: u32);
    fn cluster(&self, url: &str) -> Option<u32>;
    fn failed(&self, _group: &str, _url: &str, _streak: usize) {}
    fn forget(&self, _group: &str, _url: &str) {}
}

impl Share for () {
    fn publish(&self, _url: &str, _limit: u32) {}
    fn cluster(&self, _url: &str) -> Option<u32> {
        None
    }
}

const DISCOVERY: Duration = Duration::from_secs(5);
const REFUSED_PAUSE: Duration = Duration::from_secs(5);
const TAKE_PAUSE: Duration = Duration::from_secs(1);
const IDLE: Duration = Duration::from_millis(500);
const POST_TIMEOUT: Duration = Duration::from_secs(30);
const LEASE_MS: u64 = 120_000;
const BATCH: usize = 100;
const BATCH_BYTES: usize = 1 << 20;
const REPLY_BYTES: usize = 1 << 20;
const ERROR_BYTES: usize = 200;
const WARN_EVERY: Duration = Duration::from_secs(60);
const GROW_AFTER: usize = 20;
const CONCURRENCY_MAX: usize = 32;

pub async fn run(handle: Handle, own: IpAddr, share: Arc<dyn Share>) {
    let mut workers: BTreeMap<String, (Push, JoinHandle<()>)> = BTreeMap::new();
    loop {
        match handle.push_targets().await {
            Ok(targets) => {
                let mut stale = Vec::new();
                for (group, (target, _)) in &workers {
                    let keep = targets
                        .iter()
                        .any(|(wanted, kept)| wanted == group && kept == target);
                    if !keep {
                        stale.push(group.clone());
                    }
                }
                for group in stale {
                    if let Some((target, task)) = workers.remove(&group) {
                        task.abort();
                        let _ = task.await;
                        share.forget(&group, &target.url);
                    }
                }
                for (group, target) in targets {
                    let same = workers.get(&group).is_some_and(|(kept, _)| *kept == target);
                    if same {
                        continue;
                    }
                    if let Some((kept, task)) = workers.remove(&group) {
                        task.abort();
                        let _ = task.await;
                        share.forget(&group, &kept.url);
                    }
                    let task = tokio::spawn(worker(
                        handle.clone(),
                        group.clone(),
                        target.clone(),
                        own,
                        share.clone(),
                    ));
                    workers.insert(group, (target, task));
                }
            }
            Err(error) => tracing::warn!(%error, "push discovery failed"),
        }
        tokio::time::sleep(DISCOVERY).await;
    }
}

async fn worker(handle: Handle, group: String, target: Push, own: IpAddr, share: Arc<dyn Share>) {
    let take = Take {
        group: group.clone(),
        selector: "*".to_owned(),
        limit: BATCH,
        lease_ms: LEASE_MS,
        wait: false,
    };
    let mut concurrency = 1usize;
    let mut streak = 0usize;
    let mut failures = 0usize;
    let mut in_flight: JoinSet<bool> = JoinSet::new();
    let mut warned: Option<Instant> = None;
    let mut published: Option<u32> = None;
    let mut seen_any = false;
    loop {
        let cap = share
            .cluster(&target.url)
            .map_or(usize::MAX, |value| value as usize);
        while in_flight.len() < concurrency.min(cap) {
            let client = match pin(&target.url, own).await {
                Ok(client) => client,
                Err(reason) => {
                    count_blocked(&mut failures, &*share, &group, &target);
                    if warned.is_none_or(|at| at.elapsed() >= WARN_EVERY) {
                        tracing::warn!(url = %target.url, %own, reason, "push delivery is blocked");
                        warned = Some(Instant::now());
                    }
                    tokio::time::sleep(REFUSED_PAUSE).await;
                    break;
                }
            };
            match handle.take(take.clone()).await {
                Ok(Taken::Leased {
                    receipt, messages, ..
                }) => {
                    let (read, release) = match gather(&handle, &messages, BATCH_BYTES).await {
                        Ok(read) => read,
                        Err(error) => {
                            tracing::warn!(%group, ?error, "push could not read its batch");
                            let ids = messages.iter().map(|d| d.handed.id).collect();
                            if let Err(error) = handle.release(receipt, ids).await {
                                tracing::warn!(%group, %error, "push release failed");
                            }
                            tokio::time::sleep(TAKE_PAUSE).await;
                            break;
                        }
                    };
                    if !release.is_empty()
                        && let Err(error) = handle.release(receipt, release).await
                    {
                        tracing::warn!(%group, %error, "push release failed");
                    }
                    if read.is_empty() {
                        continue;
                    }
                    let ids: Vec<MessageId> = read
                        .iter()
                        .map(|(delivery, _)| delivery.handed.id)
                        .collect();
                    let messages: Vec<Box<RawValue>> =
                        read.into_iter().map(|(_, raw)| raw).collect();
                    in_flight.spawn(deliver(
                        handle.clone(),
                        client,
                        group.clone(),
                        target.clone(),
                        receipt,
                        ids,
                        messages,
                    ));
                }
                Ok(Taken::Empty) => break,
                Ok(Taken::Waiting { .. }) => {
                    tracing::warn!(%group, "the push take waited, which it never asked for");
                    break;
                }
                Err(error) => {
                    tracing::warn!(%group, %error, "push take failed");
                    tokio::time::sleep(TAKE_PAUSE).await;
                    break;
                }
            }
        }
        let mut done = false;
        match in_flight.join_next().await {
            Some(Ok(delivered)) => {
                seen_any |= delivered;
                (concurrency, streak) = aimd(concurrency, streak, delivered);
                failures = if delivered { 0 } else { failures + 1 };
                done = true;
            }
            Some(Err(error)) => {
                tracing::warn!(%group, %error, "push delivery task failed");
                (concurrency, streak) = aimd(concurrency, streak, false);
                failures += 1;
                done = true;
            }
            None => tokio::time::sleep(IDLE).await,
        }
        if done {
            share.failed(&group, &target.url, failures);
            if let Some(want) = publish_decision(seen_any, concurrency, published) {
                share.publish(&target.url, want);
                published = Some(want);
            }
        }
    }
}

fn publish_decision(seen_any: bool, concurrency: usize, published: Option<u32>) -> Option<u32> {
    if !seen_any {
        return None;
    }
    let want = concurrency as u32;
    (published != Some(want)).then_some(want)
}

fn aimd(concurrency: usize, streak: usize, delivered: bool) -> (usize, usize) {
    if !delivered {
        return ((concurrency / 2).max(1), 0);
    }
    if streak + 1 == GROW_AFTER {
        return ((concurrency + 1).min(CONCURRENCY_MAX), 0);
    }
    (concurrency, streak + 1)
}

fn count_blocked(failures: &mut usize, share: &dyn Share, group: &str, target: &Push) {
    *failures += 1;
    share.failed(group, &target.url, *failures);
}

async fn pin(url: &str, own: IpAddr) -> Result<reqwest::Client, &'static str> {
    let Some((host, port)) = push_host(url) else {
        return Err("the push target has no http or https host");
    };
    let mut addrs: Vec<SocketAddr> = Vec::new();
    if let Ok(resolved) = tokio::net::lookup_host((host.as_str(), port)).await {
        addrs.extend(resolved);
    }
    let own = [own];
    if addrs
        .iter()
        .any(|addr| verdandi_core::push::refused(addr.ip(), &own))
    {
        return Err("the push target resolves to a refused address");
    }
    if addrs.is_empty() {
        return Err("the push target does not resolve");
    }
    reqwest::Client::builder()
        .timeout(POST_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .resolve_to_addrs(&host, &addrs)
        .build()
        .map_err(|_| "the push client did not start")
}

pub(crate) async fn refused_url(url: &str, own: Option<IpAddr>) -> Option<&'static str> {
    let (host, port) = push_host(url)?;
    let own: Vec<IpAddr> = own.into_iter().collect();
    let mut addrs = tokio::net::lookup_host((host.as_str(), port)).await.ok()?;
    addrs
        .any(|socket| verdandi_core::push::refused(socket.ip(), &own))
        .then_some("the push target resolves to a refused address")
}

pub(crate) fn host_port(url: &str) -> Option<(String, u16)> {
    push_host(url)
}

async fn deliver(
    handle: Handle,
    client: reqwest::Client,
    group: String,
    target: Push,
    receipt: Receipt,
    ids: Vec<MessageId>,
    messages: Vec<Box<RawValue>>,
) -> bool {
    match request_of(&client, &target, batch_body(&group, &messages))
        .send()
        .await
    {
        Ok(response) if response.status().is_success() => {
            match capped_body(response, REPLY_BYTES).await {
                Ok(reply) => {
                    let settle = settle_from_reply(&reply, &ids);
                    match handle.settle(receipt, SettleBy::Ids(settle)).await {
                        Ok(()) => true,
                        Err(error) => {
                            tracing::warn!(%group, %error, "push settle failed, the lease expiry covers the batch");
                            true
                        }
                    }
                }
                Err(error) => {
                    nack_all(
                        &handle,
                        &group,
                        receipt,
                        &ids,
                        format!("the push reply did not arrive: {error}"),
                    )
                    .await;
                    false
                }
            }
        }
        Ok(response) => {
            let status = response.status();
            let detail = match capped_body(response, ERROR_BYTES).await {
                Ok(bytes) => format!(": {}", clip(&String::from_utf8_lossy(&bytes), ERROR_BYTES)),
                Err(_) => String::new(),
            };
            nack_all(
                &handle,
                &group,
                receipt,
                &ids,
                format!("the push target gave {status}{detail}"),
            )
            .await;
            false
        }
        Err(error) => {
            nack_all(
                &handle,
                &group,
                receipt,
                &ids,
                format!("the push target did not reply: {error}"),
            )
            .await;
            false
        }
    }
}

fn request_of(client: &reqwest::Client, target: &Push, body: String) -> reqwest::RequestBuilder {
    let mut request = client
        .post(&target.url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .header(reqwest::header::USER_AGENT, "verdandi-push");
    if let Some(token) = &target.token {
        request = request.bearer_auth(token);
    }
    if let Some(secret) = &target.secret {
        let t = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let signature = verdandi_core::push::sign(secret.as_bytes(), t, body.as_bytes());
        request = request.header("X-Verdandi-Signature", signature);
    }
    request.body(body)
}

fn batch_body(group: &str, messages: &[Box<RawValue>]) -> String {
    let bytes = messages.iter().map(|m| m.get().len() + 1).sum::<usize>();
    let mut body = String::with_capacity(bytes + group.len() + 24);
    body.push_str("{\"group\":");
    match serde_json::to_string(group) {
        Ok(quoted) => body.push_str(&quoted),
        Err(_) => body.push_str("\"\""),
    }
    body.push_str(",\"messages\":[");
    for (at, message) in messages.iter().enumerate() {
        if at > 0 {
            body.push(',');
        }
        body.push_str(message.get());
    }
    body.push_str("]}");
    body
}

fn settle_from_reply(body: &[u8], ids: &[MessageId]) -> Settle {
    let ack_all = Settle {
        ack: ids.to_vec(),
        ..Settle::default()
    };
    let Ok(reply) = serde_json::from_slice::<Reply>(body) else {
        return ack_all;
    };
    if reply.nack.is_empty() && reply.dead.is_empty() {
        return ack_all;
    }
    let mut settled = HashSet::new();
    let mut dead = Vec::new();
    for text in &reply.dead {
        if let Ok(id) = text.parse::<MessageId>()
            && ids.contains(&id)
            && settled.insert(id)
        {
            dead.push(Bury { id, error: None });
        }
    }
    let mut nack = Vec::new();
    for text in &reply.nack {
        if let Ok(id) = text.parse::<MessageId>()
            && ids.contains(&id)
            && settled.insert(id)
        {
            nack.push(Nack {
                id,
                delay_ms: None,
                error: None,
            });
        }
    }
    let ack = ids
        .iter()
        .filter(|id| !settled.contains(*id))
        .copied()
        .collect();
    Settle {
        ack,
        nack,
        dead,
        extend_ms: None,
    }
}

#[derive(serde::Deserialize)]
struct Reply {
    #[serde(default)]
    nack: Vec<String>,
    #[serde(default)]
    dead: Vec<String>,
}

async fn nack_all(
    handle: &Handle,
    group: &str,
    receipt: Receipt,
    ids: &[MessageId],
    error: String,
) {
    let settle = Settle {
        nack: ids
            .iter()
            .map(|id| Nack {
                id: *id,
                delay_ms: None,
                error: Some(error.clone()),
            })
            .collect(),
        ..Settle::default()
    };
    if let Err(error) = handle.settle(receipt, SettleBy::Ids(settle)).await {
        tracing::warn!(%group, %error, "push nack failed, the lease expiry covers the batch");
    }
}

async fn capped_body(mut response: reqwest::Response, cap: usize) -> reqwest::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    while bytes.len() < cap
        && let Some(chunk) = response.chunk().await?
    {
        let keep = (cap - bytes.len()).min(chunk.len());
        bytes.extend_from_slice(&chunk[..keep]);
    }
    Ok(bytes)
}

fn clip(text: &str, cap: usize) -> &str {
    if text.len() <= cap {
        return text;
    }
    let mut end = cap;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    fn ids() -> Vec<MessageId> {
        [
            "000000000001-0000000000000001-0001",
            "000000000001-0000000000000001-0002",
            "000000000001-0000000000000001-0003",
        ]
        .iter()
        .map(|id| id.parse().expect("an id"))
        .collect()
    }

    #[test]
    fn an_empty_empty_object_or_unparseable_reply_acks_every_id() {
        let ids = ids();
        for body in [
            "".as_bytes(),
            b"{}",
            b"not json",
            b"[1,2]",
            br#"{"nack":5}"#,
            br#"{"nack":["000000000001-0000000000000001-0002"],"dead":true}"#,
        ] {
            let settle = settle_from_reply(body, &ids);
            assert_eq!(settle.ack, ids, "{}", String::from_utf8_lossy(body));
            assert!(settle.nack.is_empty() && settle.dead.is_empty());
        }
    }

    #[test]
    fn named_ids_settle_that_way_and_the_rest_is_acked() {
        let ids = ids();
        let settle = settle_from_reply(
            br#"{"nack":["000000000001-0000000000000001-0002"],"dead":["000000000001-0000000000000001-0003"]}"#,
            &ids,
        );
        assert_eq!(settle.ack, vec![ids[0]]);
        assert_eq!(
            settle.nack,
            vec![Nack {
                id: ids[1],
                delay_ms: None,
                error: None
            }]
        );
        assert_eq!(
            settle.dead,
            vec![Bury {
                id: ids[2],
                error: None
            }]
        );
        assert!(settle.extend_ms.is_none());
    }

    #[test]
    fn an_unknown_or_duplicate_or_foreign_id_is_ignored() {
        let ids = ids();
        let settle = settle_from_reply(
            br#"{"nack":["000000000001-0000000000000001-0002","000000000001-0000000000000001-0002","000000000009-0000000000000009-0009","nope"]}"#,
            &ids,
        );
        assert_eq!(settle.ack, vec![ids[0], ids[2]]);
        assert_eq!(
            settle.nack,
            vec![Nack {
                id: ids[1],
                delay_ms: None,
                error: None
            }]
        );
        assert!(settle.dead.is_empty());
        let settle = settle_from_reply(
            br#"{"dead":["000000000001-0000000000000001-0003","000000000001-0000000000000001-0003"]}"#,
            &ids,
        );
        assert_eq!(settle.ack, vec![ids[0], ids[1]]);
        assert_eq!(
            settle.dead,
            vec![Bury {
                id: ids[2],
                error: None
            }]
        );
    }

    #[test]
    fn twenty_successes_grow_one_and_a_failure_halves_with_floor_one() {
        let mut limit = 1;
        let mut streak = 0;
        for _ in 0..19 {
            (limit, streak) = aimd(limit, streak, true);
        }
        assert_eq!((limit, streak), (1, 19));
        (limit, streak) = aimd(limit, streak, true);
        assert_eq!((limit, streak), (2, 0));
        (limit, streak) = aimd(8, 3, false);
        assert_eq!((limit, streak), (4, 0));
        (limit, streak) = aimd(1, 3, false);
        assert_eq!((limit, streak), (1, 0));
        let mut limit = 31;
        let mut streak = 0;
        for _ in 0..20 {
            (limit, streak) = aimd(limit, streak, true);
        }
        assert_eq!((limit, streak), (32, 0));
        for _ in 0..20 {
            (limit, streak) = aimd(limit, streak, true);
        }
        assert_eq!((limit, streak), (32, 0));
    }

    #[test]
    fn the_batch_body_splices_the_raw_messages_verbatim() {
        let raws = vec![
            serde_json::from_str::<Box<RawValue>>("{\"a\":1, \"b\":[2,3]}").expect("a raw"),
            serde_json::from_str::<Box<RawValue>>("\"text\"").expect("a raw"),
        ];
        assert_eq!(
            batch_body("g.push", &raws),
            "{\"group\":\"g.push\",\"messages\":[{\"a\":1, \"b\":[2,3]},\"text\"]}"
        );
        assert_eq!(batch_body("g", &[]), "{\"group\":\"g\",\"messages\":[]}");
    }

    #[test]
    fn the_request_carries_the_headers_and_the_bearer_only_with_a_token() {
        let client = reqwest::Client::new();
        for (token, bearer) in [(None, None), (Some("t".to_owned()), Some("Bearer t"))] {
            let target = Push {
                url: "http://h/x".to_owned(),
                token,
                secret: None,
            };
            let request = request_of(&client, &target, "{}".to_owned())
                .build()
                .expect("a request");
            let header = |name| {
                request
                    .headers()
                    .get(name)
                    .map(|value| value.to_str().expect("a header value"))
            };
            assert_eq!(
                header(reqwest::header::CONTENT_TYPE),
                Some("application/json")
            );
            assert_eq!(header(reqwest::header::USER_AGENT), Some("verdandi-push"));
            assert_eq!(header(reqwest::header::AUTHORIZATION), bearer);
        }
    }

    fn signature_of(request: &reqwest::Request) -> Option<String> {
        request
            .headers()
            .get("X-Verdandi-Signature")
            .map(|value| value.to_str().expect("a header value").to_owned())
    }

    fn timestamp_of(header: &str) -> u64 {
        header
            .strip_prefix("t=")
            .and_then(|rest| rest.split_once(",v1="))
            .map(|(t, _)| t.parse::<u64>().expect("a timestamp"))
            .expect("t=<seconds>,v1=<hex>")
    }

    const SIGNED_BODY: &str = "{\"group\":\"g\",\"messages\":[]}";

    fn signed_target(secret: &str) -> Push {
        Push {
            url: "http://h/x".to_owned(),
            token: None,
            secret: Some(secret.to_owned()),
        }
    }

    #[test]
    fn a_target_with_a_secret_signs_the_exact_body_it_sends() {
        let client = reqwest::Client::new();
        let target = signed_target("s3cret");
        let request = request_of(&client, &target, SIGNED_BODY.to_owned())
            .build()
            .expect("a request");
        let header = signature_of(&request).expect("a signature header");
        let t = timestamp_of(&header);
        assert!(verdandi_core::push::verify(
            b"s3cret",
            &header,
            SIGNED_BODY.as_bytes(),
            t
        ));
        assert_eq!(
            request
                .body()
                .and_then(reqwest::Body::as_bytes)
                .expect("a built body"),
            SIGNED_BODY.as_bytes()
        );
    }

    #[test]
    fn a_signature_with_the_current_time_verifies() {
        let client = reqwest::Client::new();
        let target = signed_target("s3cret");
        let request = request_of(&client, &target, SIGNED_BODY.to_owned())
            .build()
            .expect("a request");
        let header = signature_of(&request).expect("a signature header");
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the clock after the epoch")
            .as_secs();
        assert!(verdandi_core::push::verify(
            b"s3cret",
            &header,
            SIGNED_BODY.as_bytes(),
            now
        ));
    }

    #[test]
    fn a_signature_fails_with_another_secret_or_a_changed_body() {
        let client = reqwest::Client::new();
        let target = signed_target("s3cret");
        let request = request_of(&client, &target, SIGNED_BODY.to_owned())
            .build()
            .expect("a request");
        let header = signature_of(&request).expect("a signature header");
        let t = timestamp_of(&header);
        assert!(!verdandi_core::push::verify(
            b"other",
            &header,
            SIGNED_BODY.as_bytes(),
            t
        ));
        assert!(!verdandi_core::push::verify(
            b"s3cret",
            &header,
            b"{\"group\":\"g\",\"messages\":[1]}",
            t
        ));
    }

    #[test]
    fn a_target_without_a_secret_carries_no_signature_header() {
        let client = reqwest::Client::new();
        let target = Push {
            url: "http://h/x".to_owned(),
            token: None,
            secret: None,
        };
        let request = request_of(&client, &target, SIGNED_BODY.to_owned())
            .build()
            .expect("a request");
        assert_eq!(signature_of(&request), None);
    }

    #[test]
    fn a_signed_request_keeps_the_bearer_and_content_type() {
        let client = reqwest::Client::new();
        let mut target = signed_target("s3cret");
        target.token = Some("t".to_owned());
        let request = request_of(&client, &target, SIGNED_BODY.to_owned())
            .build()
            .expect("a request");
        assert_eq!(
            request
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .map(|value| value.to_str().expect("a header value")),
            Some("application/json")
        );
        assert_eq!(
            request
                .headers()
                .get(reqwest::header::AUTHORIZATION)
                .map(|value| value.to_str().expect("a header value")),
            Some("Bearer t")
        );
        let header = signature_of(&request).expect("a signature header");
        assert!(verdandi_core::push::verify(
            b"s3cret",
            &header,
            SIGNED_BODY.as_bytes(),
            timestamp_of(&header)
        ));
    }

    #[tokio::test]
    async fn a_refused_push_target_is_not_pinned() {
        assert_eq!(
            pin(
                "http://127.0.0.1:1",
                "127.0.0.1".parse().expect("an address")
            )
            .await
            .err(),
            Some("the push target resolves to a refused address")
        );
    }

    #[tokio::test]
    async fn a_pinned_client_reaches_the_resolved_address() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a listener");
        let port = listener.local_addr().expect("a local address").port();
        let served = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = Arc::clone(&served);
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("a connection");
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                .await
                .expect("a written response");
        });
        let url = format!("http://localhost:{port}/x");
        let client = pin(&url, "127.0.0.2".parse().expect("an address"))
            .await
            .expect("a pinned client");
        let response = client
            .post(&url)
            .body("[]")
            .send()
            .await
            .expect("a response");
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        server.await.expect("a served request");
        assert_eq!(served.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn a_blocked_cycle_counts_as_a_failed_delivery_and_keeps_group_and_url() {
        #[derive(Default)]
        struct Recorded {
            failed: std::sync::Mutex<Vec<(String, String, usize)>>,
        }
        impl Share for Recorded {
            fn publish(&self, _url: &str, _limit: u32) {}
            fn cluster(&self, _url: &str) -> Option<u32> {
                None
            }
            fn failed(&self, group: &str, url: &str, streak: usize) {
                self.failed
                    .lock()
                    .unwrap()
                    .push((group.to_owned(), url.to_owned(), streak));
            }
        }
        let share = Recorded::default();
        let target = Push {
            url: "http://h/x".to_owned(),
            token: None,
            secret: None,
        };
        let mut failures = 0;
        for _ in 0..3 {
            count_blocked(&mut failures, &share, "g", &target);
        }
        assert_eq!(failures, 3);
        assert_eq!(
            *share.failed.lock().unwrap(),
            vec![
                ("g".to_owned(), "http://h/x".to_owned(), 1),
                ("g".to_owned(), "http://h/x".to_owned(), 2),
                ("g".to_owned(), "http://h/x".to_owned(), 3),
            ]
        );
    }

    #[test]
    fn the_worker_publishes_its_limit_only_after_a_success_and_only_when_it_changes() {
        assert_eq!(publish_decision(false, 1, None), None);
        assert_eq!(publish_decision(true, 1, None), Some(1));
        assert_eq!(publish_decision(true, 1, Some(1)), None);
        assert_eq!(publish_decision(true, 2, Some(1)), Some(2));
        assert_eq!(publish_decision(true, 1, Some(2)), Some(1));
        assert_eq!(publish_decision(false, 1, Some(2)), None);
    }

    #[test]
    fn the_unit_share_publishes_nothing_and_clusters_none() {
        let share = &() as &dyn Share;
        share.publish("x", 4);
        assert_eq!(share.cluster("x"), None);
    }
}
