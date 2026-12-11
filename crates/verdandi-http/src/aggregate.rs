use std::collections::{BTreeMap, BTreeSet};

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use verdandi_core::filter::Filter;
use verdandi_core::ids::MessageId;
use verdandi_query::agg::{Agg, Field, SketchWire};
use verdandi_store::engine::Handle;

use crate::error::Fail;
use crate::q::Partial;

#[derive(Clone)]
#[cfg_attr(not(feature = "duckdb"), allow(dead_code))]
pub(crate) struct Work {
    pub handle: Handle,
    pub streams: Vec<String>,
    pub filter: Option<Filter>,
    pub since_ms: u64,
    pub until_ms: u64,
    pub as_of: Option<MessageId>,
    pub aggs: Vec<Agg>,
    pub group: Option<Field>,
    pub label: String,
}

#[cfg_attr(not(feature = "duckdb"), allow(dead_code))]
pub(crate) struct Local {
    pub segments: Vec<SegmentAgg>,
    pub cost: u64,
    pub as_of: Option<String>,
    pub held: BTreeSet<String>,
    pub uncovered: usize,
}

#[cfg_attr(not(feature = "duckdb"), allow(dead_code))]
#[derive(Serialize, Deserialize)]
pub(crate) struct PeerAgg {
    pub segments: Vec<SegmentAgg>,
    pub cost: u64,
    #[serde(rename = "asOf")]
    pub as_of: Option<String>,
    pub held: Vec<String>,
    pub uncovered: usize,
}

#[cfg_attr(not(feature = "duckdb"), allow(dead_code))]
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct SegmentAgg {
    pub(crate) segment: String,
    pub(crate) stream: String,
    pub(crate) buckets: Vec<WireBucket>,
    pub(crate) sketches: BTreeMap<String, BTreeMap<String, SketchWire>>,
    pub(crate) avgs: BTreeMap<String, BTreeMap<String, AvgWire>>,
    #[serde(rename = "asOf")]
    pub(crate) as_of: Option<String>,
}

#[cfg_attr(not(feature = "duckdb"), allow(dead_code))]
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct WireBucket {
    pub(crate) group: Value,
    pub(crate) values: BTreeMap<String, Value>,
}

#[cfg_attr(not(feature = "duckdb"), allow(dead_code))]
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct AvgWire {
    pub(crate) sum: Value,
    pub(crate) count: u64,
}

#[cfg(not(feature = "duckdb"))]
pub(crate) fn peer(_body: Option<&[u8]>) -> Option<PeerAgg> {
    None
}

#[cfg(not(feature = "duckdb"))]
fn no_engine() -> Fail {
    Fail::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "this build has no query engine",
        "run a build with the duckdb feature",
    )
}

#[cfg(not(feature = "duckdb"))]
pub(crate) async fn local(work: Work) -> Result<Local, Fail> {
    let _ = work;
    Err(no_engine())
}

#[cfg(not(feature = "duckdb"))]
pub(crate) fn envelope(local: &Local) -> Response {
    let _ = local;
    no_engine().into_response()
}

#[cfg(not(feature = "duckdb"))]
pub(crate) fn answer(
    local: Local,
    peers: Vec<PeerAgg>,
    failed_peers: usize,
    stale: usize,
    work: &Work,
    granted: &dyn Fn(&str) -> bool,
) -> Result<Reply, Fail> {
    let _ = (local, peers, failed_peers, stale, work, granted);
    Err(no_engine())
}

#[cfg(feature = "duckdb")]
use std::path::{Path, PathBuf};
#[cfg(feature = "duckdb")]
use std::sync::{Arc, Mutex, OnceLock};
#[cfg(feature = "duckdb")]
use std::time::Duration;

#[cfg(feature = "duckdb")]
use axum::Json;
#[cfg(feature = "duckdb")]
use verdandi_core::ids::SegmentId;
#[cfg(feature = "duckdb")]
use verdandi_query::Engine;
#[cfg(feature = "duckdb")]
use verdandi_query::QueryError;
#[cfg(feature = "duckdb")]
use verdandi_query::agg::{
    Cell, ColumnKind, FieldMap, Out, Sketch, Slot, Sum, Window, layout, select, values,
};
#[cfg(feature = "duckdb")]
use verdandi_store::engine::ParquetInfo;

#[cfg(feature = "duckdb")]
static ENGINES: OnceLock<Mutex<BTreeMap<PathBuf, Arc<Engine>>>> = OnceLock::new();

#[cfg_attr(not(feature = "duckdb"), allow(dead_code))]
#[derive(Serialize)]
pub(crate) struct Reply {
    pub(crate) stream: String,
    pub(crate) aggregate: bool,
    #[serde(rename = "asOf")]
    pub(crate) as_of: Option<String>,
    pub(crate) cost: u64,
    pub(crate) partial: Vec<Partial>,
    pub(crate) buckets: Vec<Bucket>,
}

#[cfg_attr(not(feature = "duckdb"), allow(dead_code))]
#[derive(Serialize)]
pub(crate) struct Bucket {
    pub(crate) group: Value,
    pub(crate) values: BTreeMap<String, Value>,
}

pub(crate) enum Outcome {
    Envelope(Response),
    Reply(Reply),
}

#[cfg(feature = "duckdb")]
#[derive(Serialize, Deserialize)]
struct Envelope {
    aggregate: bool,
    segments: Vec<SegmentAgg>,
    #[serde(rename = "asOf")]
    as_of: Option<String>,
    cost: u64,
    held: Vec<String>,
    uncovered: usize,
}

#[cfg(feature = "duckdb")]
enum Acc {
    Count(u64),
    Sum(Sum),
    Extreme(Cell),
    Avg { sum: Sum, count: u64 },
}

#[cfg(feature = "duckdb")]
pub(crate) async fn local(work: Work) -> Result<Local, Fail> {
    let led = work.handle.led().await?;
    let id_bound = work.as_of.unwrap_or_else(|| {
        MessageId::new(work.until_ms, u64::MAX, u16::MAX)
            .expect("the id bound is inside the message id range")
    });
    let mut held = BTreeSet::<String>::new();
    let mut uncovered = BTreeSet::<SegmentId>::new();
    let mut led_by_stream = BTreeMap::<String, BTreeSet<SegmentId>>::new();
    for stream in &work.streams {
        let mut ledger = BTreeSet::new();
        let mut cursor = None;
        loop {
            let batch = work
                .handle
                .candidates(
                    vec![stream.clone()],
                    work.since_ms,
                    work.until_ms,
                    None,
                    cursor,
                    64,
                )
                .await?;
            uncovered.extend(batch.uncovered.iter().copied());
            for run in &batch.runs {
                if led
                    .as_ref()
                    .is_none_or(|set| set.contains(&run.start.segment))
                {
                    ledger.insert(run.start.segment);
                } else {
                    held.insert(run.start.segment.to_string());
                }
            }
            match batch.next {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        led_by_stream.insert(stream.clone(), ledger);
    }
    let dir = work.handle.data_dir();
    let mut engine_slot: Option<Arc<Engine>> = None;
    let grouped = work.group.is_some();
    let main: Vec<Agg> = work
        .aggs
        .iter()
        .filter(|agg| !matches!(agg, Agg::Percentile(..)))
        .cloned()
        .collect();
    let has_percentiles = work
        .aggs
        .iter()
        .any(|agg| matches!(agg, Agg::Percentile(..)));
    let slots = layout(&main, grouped);
    let group_offset = usize::from(grouped);
    let skill = skills(&slots, group_offset);
    let mut lease_segments = BTreeSet::<SegmentId>::new();
    for led_segments in led_by_stream.values() {
        lease_segments.extend(led_segments.iter().copied());
    }
    let _lease = work.handle.lease(lease_segments).await?;
    let files_by_stream = work.handle.parquet_files_many(work.streams.clone()).await?;
    let mut covered = BTreeMap::<SegmentId, Vec<(String, ParquetInfo)>>::new();
    for stream in &work.streams {
        let Some(led_segments) = led_by_stream.get(stream) else {
            continue;
        };
        if led_segments.is_empty() {
            continue;
        }
        let Some(listed) = files_by_stream.get(stream) else {
            continue;
        };
        let files: BTreeMap<SegmentId, &ParquetInfo> =
            listed.iter().map(|info| (info.segment, info)).collect();
        for segment in led_segments {
            match files.get(segment) {
                Some(info) => covered
                    .entry(*segment)
                    .or_default()
                    .push((stream.clone(), (*info).clone())),
                None => {
                    uncovered.insert(*segment);
                }
            }
        }
    }
    let expr = work.filter.as_ref().map(Filter::expr);
    let mut segments = Vec::<SegmentAgg>::new();
    let mut cost = 0u64;
    let mut horizon: Option<MessageId> = None;
    for (segment, entries) in &covered {
        let Some((_, first)) = entries.first() else {
            continue;
        };
        let Some(file) = first.path.to_str() else {
            uncovered.insert(*segment);
            continue;
        };
        let mut map = FieldMap::new();
        for (column, path) in &first.fields {
            if let Some(kind) = first
                .kinds
                .get(column)
                .and_then(|text| ColumnKind::parse(text))
            {
                map.insert(path, column, kind);
            }
        }
        let segment_text = segment.to_string();
        let id_text = id_bound.to_string();
        let names: Vec<&str> = entries.iter().map(|(stream, _)| stream.as_str()).collect();
        let window = Window {
            file,
            streams: &names,
            segment: &segment_text,
            since_ms: work.since_ms,
            until_ms: work.until_ms,
            as_of: &id_text,
            filter: expr.as_ref(),
        };
        let mut stream_groups = BTreeMap::<String, BTreeMap<String, Vec<Acc>>>::new();
        let mut stream_sketches =
            BTreeMap::<String, BTreeMap<String, BTreeMap<String, Sketch>>>::new();
        for &stream in &names {
            let mut groups = BTreeMap::<String, Vec<Acc>>::new();
            if !grouped {
                groups.insert("null".to_owned(), seeds(&main));
            }
            stream_groups.insert(stream.to_owned(), groups);
            stream_sketches.insert(stream.to_owned(), BTreeMap::new());
        }
        let mut read = false;
        if !main.is_empty() {
            let (plan, stream_column) = select(&main, work.group.as_ref(), &window, &map)
                .map_err(|error| Fail::bad(error.message(), error.next()))?;
            if engine_slot.is_none() {
                engine_slot = Some(engine(&dir)?);
            }
            let engine = engine_slot.as_ref().expect("the engine opened");
            let rows = engine
                .run(plan, Duration::from_millis(3500))
                .await
                .map_err(query_fail)?;
            read = true;
            let mut rows_by_stream = per_stream(rows, stream_column, &names);
            for &stream in &names {
                let rows = rows_by_stream.remove(stream).unwrap_or_default();
                let groups = stream_groups
                    .get_mut(stream)
                    .expect("the stream groups exist");
                merge(groups, &main, &skill, group_offset, rows)?;
            }
        }
        if has_percentiles {
            let query = values(&work.aggs, work.group.as_ref(), &window, &map)
                .map_err(|error| Fail::bad(error.message(), error.next()))?;
            if let Some((query, stream_column)) = query {
                if engine_slot.is_none() {
                    engine_slot = Some(engine(&dir)?);
                }
                let engine = engine_slot.as_ref().expect("the engine opened");
                let rows = engine
                    .run(query.plan, Duration::from_millis(3500))
                    .await
                    .map_err(query_fail)?;
                read = true;
                let mut rows_by_stream = per_stream(rows, stream_column, &names);
                for &stream in &names {
                    let rows = rows_by_stream.remove(stream).unwrap_or_default();
                    let sketches = stream_sketches
                        .get_mut(stream)
                        .expect("the stream sketches exist");
                    fold(sketches, &query.fields, group_offset, rows)?;
                }
            }
        }
        if !read {
            continue;
        }
        cost += first.bytes;
        for (stream, info) in entries {
            let mut segment_as_of = None;
            if let Some(max_id) = info.max_id {
                let capped = max_id.min(id_bound);
                segment_as_of = Some(capped.to_string());
                horizon = Some(horizon.map_or(capped, |current| current.max(capped)));
            }
            let groups = stream_groups
                .get_mut(stream)
                .expect("the stream groups exist");
            let sketches = stream_sketches
                .get_mut(stream)
                .expect("the stream sketches exist");
            for key in sketches.keys() {
                groups.entry(key.clone()).or_insert_with(|| seeds(&main));
            }
            let segment_agg = segment_reply(
                segment_text.clone(),
                stream.clone(),
                &work.aggs,
                groups,
                sketches,
                segment_as_of,
            )?;
            segments.push(segment_agg);
        }
    }
    Ok(Local {
        segments,
        cost,
        as_of: horizon.map(|id| id.to_string()),
        held,
        uncovered: uncovered.len(),
    })
}

#[cfg(feature = "duckdb")]
pub(crate) fn envelope(local: &Local) -> Response {
    Json(Envelope {
        aggregate: true,
        segments: local.segments.clone(),
        as_of: local.as_of.clone(),
        cost: local.cost,
        held: local.held.iter().cloned().collect(),
        uncovered: local.uncovered,
    })
    .into_response()
}

#[cfg(feature = "duckdb")]
pub(crate) fn peer(body: Option<&[u8]>) -> Option<PeerAgg> {
    let envelope: Envelope = serde_json::from_slice(body?).ok()?;
    envelope.aggregate.then_some(PeerAgg {
        segments: envelope.segments,
        cost: envelope.cost,
        as_of: envelope.as_of,
        held: envelope.held,
        uncovered: envelope.uncovered,
    })
}

#[cfg(feature = "duckdb")]
pub(crate) fn answer(
    local: Local,
    peers: Vec<PeerAgg>,
    failed_peers: usize,
    stale: usize,
    work: &Work,
    granted: &dyn Fn(&str) -> bool,
) -> Result<Reply, Fail> {
    let grouped = work.group.is_some();
    let main: Vec<Agg> = work
        .aggs
        .iter()
        .filter(|agg| !matches!(agg, Agg::Percentile(..)))
        .cloned()
        .collect();
    let mut groups = BTreeMap::<String, Vec<Acc>>::new();
    if !grouped {
        groups.insert("null".to_owned(), seeds(&main));
    }
    let mut sketches = BTreeMap::<String, BTreeMap<String, Sketch>>::new();
    let mut seen = BTreeSet::<(String, String)>::new();
    let mut duplicate = 0usize;
    let mut cost = 0u64;
    let mut horizon: Option<MessageId> = None;
    let mut held = local.held.clone();
    let mut uncovered = local.uncovered;
    let mut kept = keep(
        &local.segments,
        granted,
        &mut seen,
        &mut duplicate,
        &mut groups,
        &mut sketches,
        &work.aggs,
        &main,
    )?;
    if kept {
        cost += local.cost;
        meet(&mut horizon, local.as_of.as_deref());
    }
    for peer in &peers {
        kept = keep(
            &peer.segments,
            granted,
            &mut seen,
            &mut duplicate,
            &mut groups,
            &mut sketches,
            &work.aggs,
            &main,
        )?;
        if kept {
            cost += peer.cost;
            meet(&mut horizon, peer.as_of.as_deref());
        }
        held.extend(peer.held.iter().cloned());
        uncovered += peer.uncovered;
    }
    for key in sketches.keys() {
        groups.entry(key.clone()).or_insert_with(|| seeds(&main));
    }
    let answered: BTreeSet<String> = seen.iter().map(|(segment, _)| segment.clone()).collect();
    let mut partial = Vec::new();
    for (reason, count) in [
        ("peer", failed_peers),
        ("stale", stale),
        ("duplicate", duplicate),
        ("held", held.difference(&answered).count()),
        ("uncovered", uncovered),
        ("damaged", 0),
    ] {
        if count > 0 {
            partial.push(Partial { reason, count });
        }
    }
    let mut buckets = Vec::with_capacity(groups.len());
    for (key, accs) in &groups {
        let group = serde_json::from_str::<Value>(key).map_err(serde_fail)?;
        buckets.push(Bucket {
            group,
            values: bucket_values(&work.aggs, accs, key, &sketches),
        });
    }
    let stream = if work.streams.is_empty() {
        work.label.clone()
    } else {
        work.streams.join(",")
    };
    Ok(Reply {
        stream,
        aggregate: true,
        as_of: if stale > 0 {
            None
        } else {
            work.as_of.or(horizon).map(|id| id.to_string())
        },
        cost,
        partial,
        buckets,
    })
}

#[cfg_attr(not(feature = "duckdb"), allow(dead_code))]
pub(crate) fn kept(segments: &[SegmentAgg], granted: &dyn Fn(&str) -> bool) -> bool {
    segments.iter().all(|segment| granted(&segment.stream))
}

#[cfg(feature = "duckdb")]
pub(crate) fn horizon(
    local: &Local,
    peers: &[(u64, PeerAgg)],
    granted: &dyn Fn(&str) -> bool,
) -> Option<MessageId> {
    let mut horizon = None;
    if kept(&local.segments, granted) {
        meet(&mut horizon, local.as_of.as_deref());
    }
    for (_, peer) in peers {
        if kept(&peer.segments, granted) {
            meet(&mut horizon, peer.as_of.as_deref());
        }
    }
    horizon
}

#[cfg(not(feature = "duckdb"))]
pub(crate) fn horizon(
    _local: &Local,
    _peers: &[(u64, PeerAgg)],
    _granted: &dyn Fn(&str) -> bool,
) -> Option<MessageId> {
    None
}

// allow: one merge walk needs both accumulators, the seen set and the drop flags
#[allow(clippy::too_many_arguments)]
#[cfg(feature = "duckdb")]
fn keep(
    segments: &[SegmentAgg],
    granted: &dyn Fn(&str) -> bool,
    seen: &mut BTreeSet<(String, String)>,
    duplicate: &mut usize,
    groups: &mut BTreeMap<String, Vec<Acc>>,
    sketches: &mut BTreeMap<String, BTreeMap<String, Sketch>>,
    aggs: &[Agg],
    main: &[Agg],
) -> Result<bool, Fail> {
    let all_granted = kept(segments, granted);
    for segment in segments {
        if !granted(&segment.stream) {
            continue;
        }
        if !seen.insert((segment.segment.clone(), segment.stream.clone())) {
            *duplicate += 1;
            continue;
        }
        merge_segment(groups, sketches, segment, aggs, main)?;
    }
    Ok(all_granted)
}

#[cfg(feature = "duckdb")]
fn meet(horizon: &mut Option<MessageId>, as_of: Option<&str>) {
    let Some(id) = as_of.and_then(|text| text.parse::<MessageId>().ok()) else {
        return;
    };
    *horizon = Some(horizon.map_or(id, |current| current.min(id)));
}

#[cfg(feature = "duckdb")]
fn engine(dir: &Path) -> Result<Arc<Engine>, Fail> {
    let engines = ENGINES.get_or_init(|| Mutex::new(BTreeMap::new()));
    let mut engines = engines.lock().map_err(|_| {
        Fail::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "the query engine is not available",
            "retry the request",
        )
    })?;
    if let Some(engine) = engines.get(dir) {
        return Ok(Arc::clone(engine));
    }
    let opened = Engine::open(&dir.join("duckdb-scratch")).map_err(|_| {
        Fail::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "the query engine did not open",
            "retry the request",
        )
    })?;
    let engine = Arc::new(opened);
    engines.insert(dir.to_path_buf(), Arc::clone(&engine));
    Ok(engine)
}

#[cfg(feature = "duckdb")]
fn bounded(text: &str) -> String {
    if text.len() <= 256 {
        return text.to_owned();
    }
    let mut end = 256;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &text[..end])
}

#[cfg(feature = "duckdb")]
fn query_fail(error: QueryError) -> Fail {
    match error {
        QueryError::Busy | QueryError::Timeout => Fail::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "the query engine is busy; retry shortly",
            "retry later, or narrow the range with since, until and asOf",
        ),
        other => {
            tracing::warn!(
                "the aggregate query failed: {}",
                bounded(&format!("{other:?}"))
            );
            Fail::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the aggregate query failed",
                "retry the request",
            )
        }
    }
}

#[cfg(feature = "duckdb")]
fn serde_fail(_: serde_json::Error) -> Fail {
    Fail::new(
        StatusCode::INTERNAL_SERVER_ERROR,
        "the aggregate answer did not serialize",
        "retry the request",
    )
}

#[cfg(feature = "duckdb")]
fn seeds(aggs: &[Agg]) -> Vec<Acc> {
    aggs.iter()
        .map(|agg| match agg {
            Agg::Count | Agg::CountField(_) => Acc::Count(0),
            Agg::Sum(_) => Acc::Sum(Sum::Int(0)),
            Agg::Min(_) | Agg::Max(_) => Acc::Extreme(Cell::Null),
            Agg::Avg(_) => Acc::Avg {
                sum: Sum::Int(0),
                count: 0,
            },
            Agg::Percentile(..) => Acc::Count(0),
        })
        .collect()
}

#[cfg(feature = "duckdb")]
fn skills(slots: &[Slot], group_offset: usize) -> Vec<(usize, Slot)> {
    let mut skills = Vec::new();
    let mut agg_index = 0;
    for slot in slots.iter().copied().skip(group_offset) {
        skills.push((agg_index, slot));
        if slot != Slot::AvgSum {
            agg_index += 1;
        }
    }
    skills
}

#[cfg(feature = "duckdb")]
fn merge(
    groups: &mut BTreeMap<String, Vec<Acc>>,
    aggs: &[Agg],
    skills: &[(usize, Slot)],
    group_offset: usize,
    rows: Vec<Vec<Out>>,
) -> Result<(), Fail> {
    for row in rows {
        let key = if group_offset == 0 {
            "null".to_owned()
        } else {
            let value = row.first().map_or(Value::Null, out_value);
            serde_json::to_string(&value).map_err(serde_fail)?
        };
        let accs = groups.entry(key).or_insert_with(|| seeds(aggs));
        for (column, (agg, slot)) in skills.iter().enumerate() {
            let out = row.get(group_offset + column).cloned().unwrap_or(Out::Null);
            let acc = &mut accs[*agg];
            match (acc, slot) {
                (Acc::Count(count), Slot::Count | Slot::AvgCount) => *count += out_u64(&out),
                (Acc::Sum(sum), Slot::Sum | Slot::AvgSum) => {
                    if let Some(value) = out_sum(&out) {
                        sum.add(value);
                    }
                }
                (Acc::Extreme(cell), Slot::Min) => {
                    *cell = std::mem::replace(cell, Cell::Null).min(out_cell(out));
                }
                (Acc::Extreme(cell), Slot::Max) => {
                    *cell = std::mem::replace(cell, Cell::Null).max(out_cell(out));
                }
                (Acc::Avg { sum, .. }, Slot::AvgSum) => {
                    if let Some(value) = out_sum(&out) {
                        sum.add(value);
                    }
                }
                (Acc::Avg { count, .. }, Slot::AvgCount) => *count += out_u64(&out),
                _ => {}
            }
        }
    }
    Ok(())
}

#[cfg(feature = "duckdb")]
fn fold(
    sketches: &mut BTreeMap<String, BTreeMap<String, Sketch>>,
    fields: &[String],
    group_offset: usize,
    rows: Vec<Vec<Out>>,
) -> Result<(), Fail> {
    let mut local = BTreeMap::<String, BTreeMap<String, Sketch>>::new();
    for row in rows {
        let key = if group_offset == 0 {
            "null".to_owned()
        } else {
            let value = row.first().map_or(Value::Null, out_value);
            serde_json::to_string(&value).map_err(serde_fail)?
        };
        let entry = local.entry(key).or_default();
        for (index, field) in fields.iter().enumerate() {
            if let Some(number) = row.get(group_offset + index).and_then(out_number) {
                entry.entry(field.clone()).or_default().add(number);
            }
        }
    }
    for (group, fields) in local {
        let entry = sketches.entry(group).or_default();
        for (field, sketch) in fields {
            entry.entry(field).or_default().merge(&sketch);
        }
    }
    Ok(())
}

#[cfg(feature = "duckdb")]
fn per_stream(
    rows: Vec<Vec<Out>>,
    column: usize,
    streams: &[&str],
) -> BTreeMap<String, Vec<Vec<Out>>> {
    let wanted: BTreeSet<&str> = streams.iter().copied().collect();
    let mut split = BTreeMap::<String, Vec<Vec<Out>>>::new();
    for row in rows {
        let stream = match row.get(column) {
            Some(Out::Text(stream)) => stream.to_owned(),
            _ => continue,
        };
        if !wanted.contains(stream.as_str()) {
            continue;
        }
        split.entry(stream).or_default().push(row);
    }
    split
}

#[cfg(feature = "duckdb")]
fn bucket_values(
    aggs: &[Agg],
    accs: &[Acc],
    key: &str,
    sketches: &BTreeMap<String, BTreeMap<String, Sketch>>,
) -> BTreeMap<String, Value> {
    let mut values = BTreeMap::new();
    let mut index = 0;
    for agg in aggs {
        let value = match agg {
            Agg::Percentile(field, p) => sketches
                .get(key)
                .and_then(|fields| fields.get(&field.key()))
                .and_then(|sketch| sketch.quantile(*p))
                .map_or(Value::Null, Value::from),
            _ => {
                let value = match (&accs[index], agg) {
                    (Acc::Count(count), Agg::Count | Agg::CountField(_)) => Value::from(*count),
                    (Acc::Sum(sum), Agg::Sum(_)) => sum_value(*sum),
                    (Acc::Extreme(cell), Agg::Min(_) | Agg::Max(_)) => cell_value(cell),
                    (Acc::Avg { sum, count }, Agg::Avg(_)) => avg_value(*sum, *count),
                    _ => Value::Null,
                };
                index += 1;
                value
            }
        };
        values.insert(agg.key(), value);
    }
    values
}

#[cfg(feature = "duckdb")]
fn segment_avgs(
    aggs: &[Agg],
    groups: &BTreeMap<String, Vec<Acc>>,
) -> BTreeMap<String, BTreeMap<String, AvgWire>> {
    let mut avgs = BTreeMap::new();
    for (key, accs) in groups {
        let mut fields = BTreeMap::new();
        let mut index = 0;
        for agg in aggs {
            match agg {
                Agg::Percentile(..) => {}
                Agg::Avg(_) => {
                    if let Acc::Avg { sum, count } = &accs[index] {
                        fields.insert(
                            agg.key(),
                            AvgWire {
                                sum: sum_value(*sum),
                                count: *count,
                            },
                        );
                    }
                    index += 1;
                }
                _ => index += 1,
            }
        }
        if !fields.is_empty() {
            avgs.insert(key.clone(), fields);
        }
    }
    avgs
}

#[cfg(feature = "duckdb")]
fn segment_reply(
    segment: String,
    stream: String,
    aggs: &[Agg],
    groups: &BTreeMap<String, Vec<Acc>>,
    sketches: &BTreeMap<String, BTreeMap<String, Sketch>>,
    as_of: Option<String>,
) -> Result<SegmentAgg, Fail> {
    let mut buckets = Vec::with_capacity(groups.len());
    for (key, accs) in groups {
        buckets.push(WireBucket {
            group: serde_json::from_str::<Value>(key).map_err(serde_fail)?,
            values: bucket_values(aggs, accs, key, sketches),
        });
    }
    let sketches = sketches
        .iter()
        .map(|(group, fields)| {
            (
                group.clone(),
                fields
                    .iter()
                    .map(|(field, sketch)| (field.clone(), sketch.to_wire()))
                    .collect(),
            )
        })
        .collect();
    Ok(SegmentAgg {
        segment,
        stream,
        buckets,
        sketches,
        avgs: segment_avgs(aggs, groups),
        as_of,
    })
}

#[cfg(feature = "duckdb")]
fn merge_segment(
    groups: &mut BTreeMap<String, Vec<Acc>>,
    sketches: &mut BTreeMap<String, BTreeMap<String, Sketch>>,
    segment: &SegmentAgg,
    aggs: &[Agg],
    main: &[Agg],
) -> Result<(), Fail> {
    for bucket in &segment.buckets {
        let key = serde_json::to_string(&bucket.group).map_err(serde_fail)?;
        let accs = groups.entry(key.clone()).or_insert_with(|| seeds(main));
        let mut index = 0;
        for agg in aggs {
            match agg {
                Agg::Percentile(..) => {}
                Agg::Count | Agg::CountField(_) => {
                    let count = bucket.values.get(&agg.key()).map_or(0, value_u64);
                    if let Acc::Count(current) = &mut accs[index] {
                        *current += count;
                    }
                    index += 1;
                }
                Agg::Sum(_) => {
                    if let (Some(value), Acc::Sum(sum)) =
                        (bucket.values.get(&agg.key()), &mut accs[index])
                        && let Some(value) = value_sum(value)
                    {
                        sum.add(value);
                    }
                    index += 1;
                }
                Agg::Min(_) => {
                    if let Acc::Extreme(cell) = &mut accs[index] {
                        let value = bucket.values.get(&agg.key()).map_or(Cell::Null, value_cell);
                        *cell = std::mem::replace(cell, Cell::Null).min(value);
                    }
                    index += 1;
                }
                Agg::Max(_) => {
                    if let Acc::Extreme(cell) = &mut accs[index] {
                        let value = bucket.values.get(&agg.key()).map_or(Cell::Null, value_cell);
                        *cell = std::mem::replace(cell, Cell::Null).max(value);
                    }
                    index += 1;
                }
                Agg::Avg(_) => {
                    if let Acc::Avg { sum, count } = &mut accs[index]
                        && let Some(avg) = segment
                            .avgs
                            .get(&key)
                            .and_then(|fields| fields.get(&agg.key()))
                    {
                        if let Some(value) = value_sum(&avg.sum) {
                            sum.add(value);
                        }
                        *count += avg.count;
                    }
                    index += 1;
                }
            }
        }
    }
    for (group, fields) in &segment.sketches {
        let entry = sketches.entry(group.clone()).or_default();
        for (field, wire) in fields {
            entry
                .entry(field.clone())
                .or_default()
                .merge(&Sketch::from_wire(wire));
        }
    }
    Ok(())
}

#[cfg(feature = "duckdb")]
fn value_u64(value: &Value) -> u64 {
    value.as_u64().unwrap_or(0)
}

#[cfg(feature = "duckdb")]
fn value_sum(value: &Value) -> Option<Sum> {
    match value {
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                Some(Sum::Int(i128::from(value)))
            } else if let Some(value) = number.as_u64() {
                Some(Sum::Int(i128::from(value)))
            } else {
                number.as_f64().map(Sum::Float)
            }
        }
        Value::String(text) => text.parse::<i128>().ok().map(Sum::Int),
        _ => None,
    }
}

#[cfg(feature = "duckdb")]
fn value_cell(value: &Value) -> Cell {
    match value {
        Value::Null => Cell::Null,
        Value::Bool(value) => Cell::Bool(*value),
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                Cell::Int(value)
            } else {
                number.as_f64().map_or(Cell::Null, Cell::Float)
            }
        }
        Value::String(value) => Cell::Text(value.clone()),
        _ => Cell::Null,
    }
}

#[cfg(feature = "duckdb")]
fn out_number(out: &Out) -> Option<f64> {
    match out {
        Out::Int(value) => Some(*value as f64),
        Out::Big(value) => Some(*value as f64),
        Out::Float(value) => Some(*value),
        _ => None,
    }
}

#[cfg(feature = "duckdb")]
fn out_u64(out: &Out) -> u64 {
    match out {
        Out::Int(value) => u64::try_from(*value).unwrap_or(0),
        Out::Big(value) => u64::try_from(*value).unwrap_or(0),
        _ => 0,
    }
}

#[cfg(feature = "duckdb")]
fn out_sum(out: &Out) -> Option<Sum> {
    match out {
        Out::Int(value) => Some(Sum::Int(i128::from(*value))),
        Out::Big(value) => Some(Sum::Int(*value)),
        Out::Float(value) => Some(Sum::Float(*value)),
        _ => None,
    }
}

#[cfg(feature = "duckdb")]
fn out_cell(out: Out) -> Cell {
    match out {
        Out::Bool(value) => Cell::Bool(value),
        Out::Int(value) => Cell::Int(value),
        Out::Big(value) => i64::try_from(value).map_or(Cell::Null, Cell::Int),
        Out::Float(value) => Cell::Float(value),
        Out::Text(value) => Cell::Text(value),
        Out::Null => Cell::Null,
    }
}

#[cfg(feature = "duckdb")]
fn out_value(out: &Out) -> Value {
    match out {
        Out::Null => Value::Null,
        Out::Bool(value) => Value::from(*value),
        Out::Int(value) => Value::from(*value),
        Out::Big(value) => serde_json::Number::from_i128(*value)
            .map_or_else(|| Value::from(value.to_string()), Value::Number),
        Out::Float(value) => Value::from(*value),
        Out::Text(value) => Value::from(value.clone()),
    }
}

#[cfg(feature = "duckdb")]
fn cell_value(cell: &Cell) -> Value {
    match cell {
        Cell::Null => Value::Null,
        Cell::Bool(value) => Value::from(*value),
        Cell::Int(value) => Value::from(*value),
        Cell::Float(value) => Value::from(*value),
        Cell::Text(value) => Value::from(value.clone()),
    }
}

#[cfg(feature = "duckdb")]
fn sum_value(sum: Sum) -> Value {
    match sum {
        Sum::Int(value) => serde_json::Number::from_i128(value)
            .map_or_else(|| Value::from(value.to_string()), Value::Number),
        Sum::Float(value) => Value::from(value),
    }
}

#[cfg(feature = "duckdb")]
fn avg_value(sum: Sum, count: u64) -> Value {
    if count == 0 {
        return Value::Null;
    }
    let total = match sum {
        Sum::Int(value) => value as f64,
        Sum::Float(value) => value,
    };
    Value::from(total / count as f64)
}

#[cfg(all(test, feature = "duckdb"))]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;

    use axum::body::to_bytes;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::response::Response;
    use serde_json::Value;
    use serde_json::json;
    use tempfile::TempDir;
    use verdandi_query::QueryError;
    use verdandi_query::agg::Sketch;
    use verdandi_query::parse_aggs;
    use verdandi_store::engine::{Engine, OsRandom, TestClock};
    use verdandi_store::fs::RealFs;

    use super::*;

    const AGG_TEXT: &str =
        "count,sum(value.amount),min(value.amount),max(value.amount),avg(value.amount)";

    const NEWER: &str = "000000000010-0000000000000001-0000";
    const OLDER: &str = "000000000005-0000000000000001-0000";

    async fn work(label: &str, streams: &[&str]) -> (TempDir, Work) {
        let dir = tempfile::tempdir().expect("a scratch directory");
        let (engine, handle) = Engine::open(
            RealFs,
            dir.path(),
            Arc::new(TestClock::new(1_000)),
            Box::new(OsRandom),
        )
        .await
        .expect("an engine");
        drop(engine);
        let work = Work {
            handle,
            streams: streams.iter().map(|name| (*name).to_owned()).collect(),
            filter: None,
            since_ms: 0,
            until_ms: 1_000,
            as_of: None,
            aggs: parse_aggs(AGG_TEXT).expect("aggregates"),
            group: None,
            label: label.to_owned(),
        };
        (dir, work)
    }

    // allow: a synthetic segment names every aggregate value it carries
    #[allow(clippy::too_many_arguments)]
    fn segment(
        id: &str,
        stream: &str,
        count: u64,
        sum: i64,
        min: i64,
        max: i64,
        avg_sum: i64,
        avg_count: u64,
        as_of: Option<&str>,
    ) -> SegmentAgg {
        let mut values = BTreeMap::new();
        values.insert("count".to_owned(), json!(count));
        values.insert("sum(value.amount)".to_owned(), json!(sum));
        values.insert("min(value.amount)".to_owned(), json!(min));
        values.insert("max(value.amount)".to_owned(), json!(max));
        values.insert("avg(value.amount)".to_owned(), Value::Null);
        let mut fields = BTreeMap::new();
        fields.insert(
            "avg(value.amount)".to_owned(),
            AvgWire {
                sum: json!(avg_sum),
                count: avg_count,
            },
        );
        let mut avgs = BTreeMap::new();
        avgs.insert("null".to_owned(), fields);
        SegmentAgg {
            segment: id.to_owned(),
            stream: stream.to_owned(),
            buckets: vec![WireBucket {
                group: Value::Null,
                values,
            }],
            sketches: BTreeMap::new(),
            avgs,
            as_of: as_of.map(ToOwned::to_owned),
        }
    }

    fn one(segments: Vec<SegmentAgg>, cost: u64, as_of: Option<&str>) -> Local {
        Local {
            segments,
            cost,
            as_of: as_of.map(ToOwned::to_owned),
            held: BTreeSet::new(),
            uncovered: 0,
        }
    }

    fn peer(segments: Vec<SegmentAgg>, cost: u64, as_of: Option<&str>) -> PeerAgg {
        PeerAgg {
            segments,
            cost,
            as_of: as_of.map(ToOwned::to_owned),
            held: Vec::new(),
            uncovered: 0,
        }
    }

    async fn body(response: Response) -> Value {
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("a body");
        serde_json::from_slice(&bytes).expect("json")
    }

    async fn answered(reply: Reply) -> Value {
        body(Json(reply).into_response()).await
    }

    fn reason(reply: &Value) -> Vec<(String, u64)> {
        reply["partial"]
            .as_array()
            .expect("partial")
            .iter()
            .map(|entry| {
                (
                    entry["reason"].as_str().expect("a reason").to_owned(),
                    entry["count"].as_u64().expect("a count"),
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn a_peer_segment_merges_with_the_local_one() {
        let (_dir, work) = work("s", &["s"]).await;
        let local = one(
            vec![segment("a", "s", 2, 5, 3, 7, 5, 2, Some(NEWER))],
            10,
            Some(NEWER),
        );
        let peer = peer(
            vec![segment("b", "s", 3, 20, 1, 9, 20, 3, Some(OLDER))],
            20,
            Some(OLDER),
        );
        let reply =
            answered(answer(local, vec![peer], 0, 0, &work, &|_: &str| true).expect("an answer"))
                .await;
        let values = &reply["buckets"][0]["values"];
        assert_eq!(values["count"], json!(5));
        assert_eq!(values["sum(value.amount)"], json!(25));
        assert_eq!(values["min(value.amount)"], json!(1));
        assert_eq!(values["max(value.amount)"], json!(9));
        assert_eq!(values["avg(value.amount)"].as_f64(), Some(5.0));
        assert_eq!(reply["cost"], json!(30));
        assert_eq!(reply["asOf"], json!(OLDER));
        assert_eq!(reason(&reply), Vec::new());
    }

    #[tokio::test]
    async fn a_duplicate_segment_id_keeps_the_first_value_once() {
        let (_dir, work) = work("s", &["s"]).await;
        let local = one(
            vec![segment("a", "s", 2, 5, 3, 7, 5, 2, Some(NEWER))],
            10,
            Some(NEWER),
        );
        let peer = peer(
            vec![segment("a", "s", 100, 1000, 1, 99, 1000, 100, Some(OLDER))],
            20,
            Some(OLDER),
        );
        let reply =
            answered(answer(local, vec![peer], 0, 0, &work, &|_: &str| true).expect("an answer"))
                .await;
        let values = &reply["buckets"][0]["values"];
        assert_eq!(values["count"], json!(2));
        assert_eq!(values["sum(value.amount)"], json!(5));
        assert_eq!(reply["asOf"], json!(OLDER));
        assert_eq!(reason(&reply), vec![("duplicate".to_owned(), 1)]);
    }

    #[tokio::test]
    async fn a_held_segment_answered_by_a_peer_is_not_reported_held() {
        let (_dir, work) = work("s", &["s"]).await;
        let mut local = one(Vec::new(), 0, None);
        local.held.insert("a".to_owned());
        let peer = peer(
            vec![segment("a", "s", 2, 5, 3, 7, 5, 2, Some(NEWER))],
            10,
            Some(NEWER),
        );
        let reply =
            answered(answer(local, vec![peer], 0, 0, &work, &|_: &str| true).expect("an answer"))
                .await;
        assert_eq!(reply["buckets"][0]["values"]["count"], json!(2));
        assert_eq!(reason(&reply), Vec::new());
    }

    #[tokio::test]
    async fn one_segment_id_on_two_streams_counts_both() {
        let (_dir, work) = work("s", &["s", "t"]).await;
        let local = one(
            vec![
                segment("a", "s", 2, 5, 3, 7, 5, 2, Some(NEWER)),
                segment("a", "t", 3, 20, 1, 9, 20, 3, Some(NEWER)),
            ],
            10,
            Some(NEWER),
        );
        let reply =
            answered(answer(local, Vec::new(), 0, 0, &work, &|_: &str| true).expect("an answer"))
                .await;
        let values = &reply["buckets"][0]["values"];
        assert_eq!(values["count"], json!(5));
        assert_eq!(values["sum(value.amount)"], json!(25));
        assert_eq!(reason(&reply), Vec::new());
    }

    #[tokio::test]
    async fn a_responder_with_two_segments_reports_its_newest_horizon() {
        let (_dir, work) = work("s", &["s"]).await;
        let local = one(
            vec![
                segment("a", "s", 2, 5, 3, 7, 5, 2, Some(NEWER)),
                segment("b", "s", 3, 20, 1, 9, 20, 3, Some(OLDER)),
            ],
            10,
            Some(NEWER),
        );
        let reply =
            answered(answer(local, Vec::new(), 0, 0, &work, &|_: &str| true).expect("an answer"))
                .await;
        assert_eq!(reply["asOf"], json!(NEWER));
        assert_eq!(reason(&reply), Vec::new());
    }

    #[tokio::test]
    async fn held_ids_from_local_and_peer_union_without_doubling() {
        let (_dir, work) = work("s", &["s"]).await;
        let mut local = one(Vec::new(), 0, None);
        local.held.insert("a".to_owned());
        local.held.insert("b".to_owned());
        let mut peer = peer(Vec::new(), 0, None);
        peer.held = vec!["b".to_owned(), "c".to_owned()];
        let reply =
            answered(answer(local, vec![peer], 0, 0, &work, &|_: &str| true).expect("an answer"))
                .await;
        assert_eq!(reason(&reply), vec![("held".to_owned(), 3)]);
    }

    #[tokio::test]
    async fn an_ungranted_peer_segment_is_dropped_without_cost_or_as_of() {
        let (_dir, work) = work("s", &["s"]).await;
        let local = one(
            vec![segment("a", "s", 2, 5, 3, 7, 5, 2, Some(NEWER))],
            10,
            Some(NEWER),
        );
        let peer = peer(
            vec![segment(
                "b",
                "secret",
                100,
                1000,
                1,
                99,
                1000,
                100,
                Some(OLDER),
            )],
            20,
            Some(OLDER),
        );
        let reply = answered(
            answer(local, vec![peer], 0, 0, &work, &|name: &str| name == "s").expect("an answer"),
        )
        .await;
        let values = &reply["buckets"][0]["values"];
        assert_eq!(values["count"], json!(2));
        assert_eq!(values["sum(value.amount)"], json!(5));
        assert_eq!(reply["cost"], json!(10));
        assert_eq!(reply["asOf"], json!(NEWER));
    }

    #[test]
    fn horizon_is_the_minimum_over_kept_responders() {
        let even_older = "000000000001-0000000000000001-0000";
        let local = one(
            vec![segment("a", "s", 2, 5, 3, 7, 5, 2, Some(NEWER))],
            10,
            Some(NEWER),
        );
        let kept_peer = peer(
            vec![segment("b", "s", 3, 20, 1, 9, 20, 3, Some(OLDER))],
            20,
            Some(OLDER),
        );
        let ignored = peer(
            vec![segment("c", "secret", 1, 1, 1, 1, 1, 1, Some(even_older))],
            30,
            Some(even_older),
        );
        let granted = |name: &str| name == "s";
        assert_eq!(
            horizon(&local, &[(2, kept_peer), (3, ignored)], &granted),
            Some(OLDER.parse::<MessageId>().expect("a message id"))
        );

        let hidden_local = one(
            vec![segment("d", "secret", 1, 1, 1, 1, 1, 1, Some(NEWER))],
            10,
            Some(NEWER),
        );
        let hidden_peer = peer(
            vec![segment("e", "secret", 1, 1, 1, 1, 1, 1, Some(OLDER))],
            20,
            Some(OLDER),
        );
        assert_eq!(horizon(&hidden_local, &[(2, hidden_peer)], &granted), None);
    }

    #[tokio::test]
    async fn a_failed_peer_is_reported() {
        let (_dir, work) = work("s", &["s"]).await;
        let reply = answered(
            answer(
                one(Vec::new(), 0, None),
                Vec::new(),
                1,
                0,
                &work,
                &|_: &str| true,
            )
            .expect("an answer"),
        )
        .await;
        assert_eq!(reason(&reply), vec![("peer".to_owned(), 1)]);
    }

    #[tokio::test]
    async fn a_stale_local_run_answers_the_first_round_buckets() {
        let (_dir, work) = work("s", &["s"]).await;
        let local = one(
            vec![segment("a", "s", 2, 5, 3, 7, 5, 2, Some(NEWER))],
            10,
            Some(NEWER),
        );
        let kept = peer(
            vec![segment("b", "s", 3, 20, 1, 9, 20, 3, Some(OLDER))],
            20,
            Some(OLDER),
        );
        let reply =
            answered(answer(local, vec![kept], 0, 1, &work, &|_: &str| true).expect("an answer"))
                .await;
        assert_eq!(reply["asOf"], Value::Null);
        assert_eq!(reply["buckets"][0]["values"]["count"], json!(5));
        assert_eq!(reason(&reply), vec![("stale".to_owned(), 1)], "{reply}");
    }

    #[tokio::test]
    async fn the_envelope_carries_held_ids_and_uncovered_but_no_partial() {
        let mut local = one(
            vec![segment("a", "s", 2, 5, 3, 7, 5, 2, Some(NEWER))],
            7,
            Some(NEWER),
        );
        local.held.insert("a".to_owned());
        local.held.insert("b".to_owned());
        local.uncovered = 3;
        let reply = body(envelope(&local)).await;
        assert_eq!(reply["aggregate"], json!(true));
        assert_eq!(reply["held"], json!(["a", "b"]));
        assert_eq!(reply["uncovered"], json!(3));
        assert_eq!(reply["cost"], json!(7));
        assert_eq!(reply["asOf"], json!(NEWER));
        assert_eq!(reply["segments"].as_array().map(Vec::len), Some(1));
        assert!(reply.get("partial").is_none(), "{reply}");
    }

    fn sketch_segment(id: &str, values: &[f64], as_of: &str) -> SegmentAgg {
        let mut sketch = Sketch::new();
        for value in values {
            sketch.add(*value);
        }
        let mut fields = BTreeMap::new();
        fields.insert("value.n".to_owned(), sketch.to_wire());
        let mut sketches = BTreeMap::new();
        sketches.insert("null".to_owned(), fields);
        let mut values = BTreeMap::new();
        values.insert(
            "percentile(value.n, 50)".to_owned(),
            sketch.quantile(50.0).map_or(Value::Null, Value::from),
        );
        SegmentAgg {
            segment: id.to_owned(),
            stream: "s".to_owned(),
            buckets: vec![WireBucket {
                group: Value::Null,
                values,
            }],
            sketches,
            avgs: BTreeMap::new(),
            as_of: Some(as_of.to_owned()),
        }
    }

    #[tokio::test]
    async fn an_empty_side_is_neutral() {
        let (_dir, work) = work("s", &["s"]).await;
        let peer = peer(
            vec![segment("b", "s", 3, 20, 1, 9, 20, 3, Some(OLDER))],
            20,
            Some(OLDER),
        );
        let reply = answered(
            answer(
                one(Vec::new(), 0, None),
                vec![peer],
                0,
                0,
                &work,
                &|_: &str| true,
            )
            .expect("an answer"),
        )
        .await;
        let values = &reply["buckets"][0]["values"];
        assert_eq!(values["count"], json!(3));
        assert_eq!(values["sum(value.amount)"], json!(20));
        assert_eq!(values["min(value.amount)"], json!(1));
        assert_eq!(values["max(value.amount)"], json!(9));
        assert_eq!(values["avg(value.amount)"].as_f64(), Some(20.0 / 3.0));
        assert_eq!(reply["cost"], json!(20));
        assert_eq!(reply["asOf"], json!(OLDER));

        let local = one(
            vec![segment("a", "s", 2, 5, 3, 7, 5, 2, Some(NEWER))],
            10,
            Some(NEWER),
        );
        let reply =
            answered(answer(local, Vec::new(), 0, 0, &work, &|_: &str| true).expect("an answer"))
                .await;
        let values = &reply["buckets"][0]["values"];
        assert_eq!(values["count"], json!(2));
        assert_eq!(values["sum(value.amount)"], json!(5));
        assert_eq!(values["min(value.amount)"], json!(3));
        assert_eq!(values["max(value.amount)"], json!(7));
        assert_eq!(values["avg(value.amount)"].as_f64(), Some(5.0 / 2.0));
    }

    #[tokio::test]
    async fn a_sum_above_u64_is_a_decimal_string() {
        let (_dir, work) = work("s", &["s"]).await;
        let half = json!(9_223_372_036_854_775_808u64);
        let build = |id: &str, count: u64, as_of: &str| {
            let mut values = BTreeMap::new();
            values.insert("count".to_owned(), json!(count));
            values.insert("sum(value.amount)".to_owned(), half.clone());
            values.insert("min(value.amount)".to_owned(), json!(1));
            values.insert("max(value.amount)".to_owned(), json!(9));
            values.insert("avg(value.amount)".to_owned(), Value::Null);
            let mut fields = BTreeMap::new();
            fields.insert(
                "avg(value.amount)".to_owned(),
                AvgWire {
                    sum: half.clone(),
                    count,
                },
            );
            let mut avgs = BTreeMap::new();
            avgs.insert("null".to_owned(), fields);
            SegmentAgg {
                segment: id.to_owned(),
                stream: "s".to_owned(),
                buckets: vec![WireBucket {
                    group: Value::Null,
                    values,
                }],
                sketches: BTreeMap::new(),
                avgs,
                as_of: Some(as_of.to_owned()),
            }
        };
        let local = one(vec![build("a", 2, NEWER)], 10, Some(NEWER));
        let peer = peer(vec![build("b", 3, OLDER)], 20, Some(OLDER));
        let reply =
            answered(answer(local, vec![peer], 0, 0, &work, &|_: &str| true).expect("an answer"))
                .await;
        let values = &reply["buckets"][0]["values"];
        assert!(values["sum(value.amount)"].is_string(), "{values}");
        assert_eq!(values["sum(value.amount)"], json!("18446744073709551616"));
        assert_eq!(values["count"], json!(5));
        assert_eq!(values["min(value.amount)"], json!(1));
        assert_eq!(values["max(value.amount)"], json!(9));
        assert_eq!(
            values["avg(value.amount)"].as_f64(),
            Some(18_446_744_073_709_551_616.0 / 5.0)
        );
    }

    #[tokio::test]
    async fn one_file_with_two_streams_splits_their_totals() {
        let (_dir, work) = work("s", &["s", "t"]).await;
        let rows = vec![
            vec![
                Out::Int(2),
                Out::Int(5),
                Out::Int(3),
                Out::Int(7),
                Out::Int(5),
                Out::Int(2),
                Out::Text("s".to_owned()),
            ],
            vec![
                Out::Int(3),
                Out::Int(20),
                Out::Int(1),
                Out::Int(9),
                Out::Int(20),
                Out::Int(3),
                Out::Text("t".to_owned()),
            ],
        ];
        let names = ["s", "t"];
        let mut split = per_stream(rows, 6, &names);
        let main: Vec<Agg> = work.aggs.clone();
        let slots = layout(&main, false);
        let skill = skills(&slots, 0);
        let mut totals = BTreeMap::new();
        for stream in names {
            let mut groups = BTreeMap::new();
            groups.insert("null".to_owned(), seeds(&main));
            merge(
                &mut groups,
                &main,
                &skill,
                0,
                split.remove(stream).unwrap_or_default(),
            )
            .expect("a merge");
            let accs = groups.get("null").expect("the group");
            totals.insert(stream, bucket_values(&main, accs, "null", &BTreeMap::new()));
        }
        assert_eq!(totals["s"]["count"], json!(2));
        assert_eq!(totals["s"]["sum(value.amount)"], json!(5));
        assert_eq!(totals["s"]["min(value.amount)"], json!(3));
        assert_eq!(totals["t"]["count"], json!(3));
        assert_eq!(totals["t"]["sum(value.amount)"], json!(20));
        assert_eq!(totals["t"]["max(value.amount)"], json!(9));
    }

    #[tokio::test]
    async fn a_percentile_merges_across_segments() {
        let (_dir, mut work) = work("s", &["s"]).await;
        work.aggs = parse_aggs("percentile(value.n, 50)").expect("a percentile");
        let first: Vec<f64> = (1..=500).map(f64::from).collect();
        let second: Vec<f64> = (501..=1000).map(f64::from).collect();
        let local = one(vec![sketch_segment("a", &first, NEWER)], 10, Some(NEWER));
        let peer = peer(vec![sketch_segment("b", &second, OLDER)], 20, Some(OLDER));
        let reply =
            answered(answer(local, vec![peer], 0, 0, &work, &|_: &str| true).expect("an answer"))
                .await;
        let mut single = Sketch::new();
        for value in first.iter().chain(second.iter()) {
            single.add(*value);
        }
        let expected = single.quantile(50.0).expect("a quantile");
        let found = reply["buckets"][0]["values"]["percentile(value.n, 50)"]
            .as_f64()
            .expect("a quantile");
        assert!(
            (found - expected).abs() <= expected.abs() * 0.01,
            "found {found}, expected {expected}"
        );
    }

    #[test]
    fn a_long_debug_text_is_bounded() {
        let out = bounded(&"x".repeat(4_000));
        assert!(out.len() <= 259, "{}", out.len());
        assert!(out.ends_with("..."), "{out}");
    }

    #[test]
    fn a_short_text_is_unchanged() {
        let text = "the query engine is busy";
        assert_eq!(bounded(text), text);
    }

    #[test]
    fn a_multi_byte_cut_stays_valid() {
        let out = bounded(&format!("a{}", "é".repeat(200)));
        assert!(out.len() <= 259, "{}", out.len());
        let kept = out.strip_suffix("...").expect("an ellipsis");
        assert!(kept.len() <= 256, "{}", kept.len());
        assert!(kept.chars().all(|c| c == 'a' || c == 'é'), "{kept}");
    }

    #[tokio::test]
    async fn busy_and_timeout_map_to_503() {
        for error in [QueryError::Busy, QueryError::Timeout] {
            let response = query_fail(error).into_response();
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            let reply = body(response).await;
            assert!(reply["error"].is_string(), "{reply}");
            assert!(reply["next"].is_string(), "{reply}");
        }
    }
}
