use std::collections::BTreeMap;

use axum::Json;
use axum::extract::{Extension, State};
use axum::http::{HeaderMap, Uri, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use std::sync::Arc;
use utoipa::ToSchema;

use crate::error::{ErrorBody, Fail};
use crate::{Cluster, NEXT_STEP, Node, OPEN_MODE, host, pressure, ready, scale};
use verdandi_core::cluster::steer::scale_hint;

const GUIDE: &str = include_str!("guide.txt");
const DAY_S: u64 = 24 * 3600;
const ABANDONED_MS: u64 = DAY_S * 1000;
const REPAIR_DEBT_BYTES: u64 = 1 << 20;
const PUSH_FAILURES: usize = 3;

fn target_host(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return "a push target".to_owned();
    };
    let host = rest.split(['/', '?', '#']).next().unwrap_or(rest);
    format!("{scheme}://{host}")
}

#[derive(Serialize, ToSchema)]
pub(crate) struct Status {
    node: Disk,
    copies: Copies,
    streams: Vec<String>,
    groups: Vec<GroupInfo>,
    warnings: Vec<String>,
    #[schema(required = true)]
    scale_hint: Option<String>,
    links: BTreeMap<&'static str, &'static str>,
}

#[derive(Serialize, ToSchema)]
struct Disk {
    #[schema(required = true)]
    disk_total_bytes: Option<u64>,
    #[schema(required = true)]
    disk_free_bytes: Option<u64>,
    write_bytes_per_s: u64,
    #[schema(required = true)]
    time_until_full_s: Option<u64>,
}

#[derive(Serialize, ToSchema)]
struct Copies {
    ack_count: u32,
    target: u32,
    floor: u32,
    why: &'static str,
}

#[derive(Serialize, ToSchema)]
struct GroupInfo {
    name: String,
    provisional: bool,
}

const LINKS: [(&str, &str); 10] = [
    ("guide", "GET / with the header Accept: text/plain"),
    ("openapi", "GET /openapi.json"),
    ("publish", "POST /s/{stream}"),
    ("take", "GET /s/{stream}?group={group}"),
    ("ack", "DELETE /r/{receipt}"),
    ("settle", "POST /r/{receipt}"),
    ("read", "GET /s/{stream}"),
    ("group", "GET /g/{group}"),
    ("bulk", "POST /bulk"),
    ("ready", "GET /readyz"),
];

pub(crate) fn wants_guide(headers: &HeaderMap) -> bool {
    let accept = headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect::<Vec<_>>()
        .join(",")
        .to_ascii_lowercase();
    !accept.contains("application/json")
        && (accept.contains("text/plain") || accept.contains("text/html"))
}

#[utoipa::path(
    get,
    path = "/",
    summary = "Status as JSON. With Accept: text/plain, the guide.",
    responses(
        (status = 200, description = "The status, or the guide", content((Status = "application/json"), (String = "text/plain"))),
        (status = 403, description = "The Host is not an IP address or localhost", body = ErrorBody),
        (status = 503, description = "The node is recovering its data", body = ErrorBody),
    )
)]
pub async fn root(
    State(node): State<Node>,
    headers: HeaderMap,
    uri: Uri,
    cluster: Option<Extension<Arc<Cluster>>>,
) -> Result<Response, Fail> {
    if wants_guide(&headers) {
        let mode = if cluster.is_none() {
            "This node is in open mode: it has no login. Use it only on a trusted network.\nIn open mode, a web page in your browser can read the streams of this node."
        } else {
            "This node has a cluster key: a client call needs a bearer token. See AUTH below."
        };
        let text = GUIDE
            .replace("{host}", host(&headers, &uri).unwrap_or_default())
            .replace("{mode}", mode);
        return Ok((
            [
                (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
                (header::VARY, "Accept"),
            ],
            text,
        )
            .into_response());
    }
    let handle = ready(&node)?;
    let status = handle.status().await?;
    let now = handle.now_ms();
    let cluster = cluster.as_deref().map(|c| &**c);
    let groups = match cluster.and_then(|c| c.groups.as_ref()) {
        Some(groups) => groups(),
        None => handle.all_group_stats().await?,
    };
    let mut warnings = Vec::new();
    if cluster.is_none() {
        warnings.push(OPEN_MODE.to_owned());
    }
    warnings.extend(status.damage.iter().map(|d| {
        let held = status.damaged.get(&d.segment).filter(|s| !s.is_empty());
        let named = held.map_or_else(String::new, |s| {
            format!("; streams held in this segment: {}", s.join(", "))
        });
        format!(
            "damaged log range: segment {} bytes {}..{}{named}",
            d.segment, d.start, d.end
        )
    }));
    warnings.extend(status.unmapped.iter().map(|w| {
        format!(
            "damaged log range: file {} bytes {}..{}",
            w.file.file_name().unwrap_or_default().display(),
            w.range.start,
            w.range.end
        )
    }));
    warnings.extend(status.dropped.iter().map(|d| {
        format!(
            "dead copy dropped: message {} of stream {} for group {}",
            d.id, d.stream, d.group
        )
    }));
    let time_until_full_s = status
        .disk
        .and_then(|d| d.free.checked_div(status.write_bytes_per_s));
    if let Some(d) = status.disk
        && d.free * 5 < d.total
    {
        warnings.push(format!(
            "disk space low: {} bytes free, {} percent of the disk; {NEXT_STEP}",
            d.free,
            d.free * 100 / d.total
        ));
    }
    if let (Some(d), Some(s)) = (status.disk, time_until_full_s)
        && s < DAY_S
    {
        let when = match s {
            _ if d.free == 0 => String::new(),
            0..=60 => " in about 1 minute at the current write rate".to_owned(),
            61..3600 => format!(
                " in about {} minutes at the current write rate",
                s.div_ceil(60)
            ),
            _ => format!(
                " in about {:.1} hours at the current write rate",
                s as f64 / 3600.0
            ),
        };
        warnings.push(format!(
            "disk full{when}, {} bytes free; {NEXT_STEP}",
            d.free
        ));
    }
    for (name, stats) in &groups {
        if !stats.provisional
            && stats.pending > 0
            && stats
                .oldest_pending_ms
                .is_some_and(|at| now.saturating_sub(at) >= ABANDONED_MS)
        {
            warnings.push(format!(
                "abandoned group: {name} has {} pending messages; the oldest is at least a day old; {NEXT_STEP}",
                stats.pending
            ));
        }
    }
    let debt = cluster
        .and_then(|c| c.debt.as_ref())
        .map_or(0, |debt| debt());
    if debt >= REPAIR_DEBT_BYTES {
        warnings.push(format!(
            "repair debt: {debt} bytes are under-replicated; the cluster repairs them at its own rate"
        ));
    }
    for (url, streak) in cluster
        .and_then(|c| c.failing.as_ref())
        .map(|failing| failing())
        .unwrap_or_default()
    {
        if streak >= PUSH_FAILURES {
            warnings.push(format!(
                "push target failing: {} failed {streak} deliveries in a row",
                target_host(&url)
            ));
        }
    }
    let (unknown, live) = cluster
        .and_then(|c| c.zones.as_ref())
        .map_or((0, 1), |zones| zones());
    if live > 1 && unknown > 0 {
        warnings.push(format!(
            "zone unknown: {unknown} of {live} nodes report no zone, so the zone spread cannot be checked"
        ));
    }
    let backed_up = cluster.is_some_and(|c| c.backup);
    if cluster.is_some()
        && live <= 1
        && !backed_up
        && status
            .disk
            .is_some_and(|disk| disk.memory_backed || disk.ephemeral)
    {
        warnings.push(
            "single node, memory-backed or ephemeral disk and no backup: a restart loses all data; use a persistent disk or set VERDANDI_BACKUP_URL"
                .to_owned(),
        );
    }
    if cluster.is_some_and(|c| c.rotation().is_some()) {
        warnings.push(
            "key rotation is in progress: the backup namespace stays on the current key until the next key is promoted"
                .to_owned(),
        );
    }
    let (live, floor) = scale(cluster);
    let (heavy, full) = pressure(cluster);
    let until_full = [time_until_full_s, full].into_iter().flatten().min();
    let json = Json(Status {
        node: Disk {
            disk_total_bytes: status.disk.map(|d| d.total),
            disk_free_bytes: status.disk.map(|d| d.free),
            write_bytes_per_s: status.write_bytes_per_s,
            time_until_full_s,
        },
        copies: copies(cluster),
        streams: status.streams,
        groups: status
            .groups
            .into_iter()
            .map(|(name, provisional)| GroupInfo { name, provisional })
            .collect(),
        warnings,
        scale_hint: scale_hint(heavy, until_full, live, floor),
        links: BTreeMap::from(LINKS),
    });
    Ok(([(header::VARY, "Accept")], json).into_response())
}

fn copies(cluster: Option<&Cluster>) -> Copies {
    match cluster.and_then(|c| c.copies.as_ref()) {
        Some(f) => {
            let (count, target, floor) = f();
            Copies {
                ack_count: count.into(),
                target: target.into(),
                floor: floor.into(),
                why: "the durability controller",
            }
        }
        None => Copies {
            ack_count: 1,
            target: 1,
            floor: 1,
            why: "one node",
        },
    }
}
