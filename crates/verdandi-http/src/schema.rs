use std::collections::{BTreeMap, BTreeSet};

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde_json::Value;
use utoipa::ToSchema;
use verdandi_core::auth::{Permission, Principal};
use verdandi_core::ids::{MessageId, SegmentId};
use verdandi_core::names;
use verdandi_store::engine::{Handle, SchemaStats, message_document};
use verdandi_store::index;

use crate::auth::hidden_stream;
use crate::error::{ErrorBody, Fail};
use crate::q::Partial;
use crate::{Node, ready};

const SCHEMA_CAP: usize = 10_000;
const BATCH: usize = 64;
const TYPES: [&str; 5] = ["boolean", "number", "string", "array", "object"];
const NAMES_NEXT: &str = "read the guide: GET / with Accept: text/plain";

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct Schema {
    stream: String,
    source: &'static str,
    messages: usize,
    sampled: bool,
    as_of: Option<String>,
    fields: Vec<Field>,
    partial: Vec<Partial>,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct Field {
    path: String,
    types: Vec<String>,
    present: usize,
    nulls: usize,
    missing: usize,
    null_rate: f64,
}

#[utoipa::path(
    get,
    path = "/s/{stream}/schema",
    summary = "The fields of a stream, with their JSON types and null rates",
    params(("stream" = String, Path, description = "The stream to describe")),
    responses(
        (status = 200, description = "Fields, types and null rates", body = Schema),
        (status = 400, description = "The stream name is not valid", body = ErrorBody),
        (status = 401, description = "The token is missing or not valid", body = ErrorBody),
        (status = 403, description = "The Host is not an IP address or localhost", body = ErrorBody),
        (status = 404, description = "No stream with this name", body = ErrorBody),
        (status = 503, description = "The node is recovering its data", body = ErrorBody),
    )
)]
pub async fn schema(
    State(node): State<Node>,
    Path(stream): Path<String>,
    principal: Option<Extension<Principal>>,
) -> Result<Response, Fail> {
    let handle = ready(&node)?;
    if !names::valid_name(&stream) {
        return Err(Fail::bad("the stream name is not valid", NAMES_NEXT));
    }
    if principal
        .as_ref()
        .is_some_and(|p| !p.0.allowed(Permission::Read, &stream))
    {
        return Err(hidden_stream(&stream));
    }
    let now = handle.now_ms();
    let file_stats = handle.schema_stats(stream.clone()).await?;
    let skip = file_stats.covered.clone();
    let reply = scan(handle, stream, now, SCHEMA_CAP, skip, &file_stats).await?;
    Ok(Json(reply).into_response())
}

async fn scan(
    handle: &Handle,
    stream: String,
    now: u64,
    cap: usize,
    skip: BTreeSet<SegmentId>,
    file_stats: &SchemaStats,
) -> Result<Schema, Fail> {
    let mut stats = Stats::from_file(cap, file_stats);
    let mut cursor = None;
    let mut tombstones = BTreeMap::<String, MessageId>::new();
    let mut uncovered = 0usize;
    let mut damaged = 0usize;
    let mut as_of = file_stats.as_of;
    'walk: loop {
        let batch = handle
            .candidates(vec![stream.clone()], 0, now, None, cursor, BATCH)
            .await?;
        uncovered += batch
            .uncovered
            .iter()
            .filter(|segment| !skip.contains(segment))
            .count();
        for (name, up_to) in batch.tombstones {
            tombstones
                .entry(name)
                .and_modify(|e| *e = (*e).max(up_to))
                .or_insert(up_to);
        }
        let next = batch.next;
        let runs: Vec<_> = batch
            .runs
            .into_iter()
            .filter(|location| !skip.contains(&location.start.segment))
            .collect();
        for (index, location) in runs.iter().enumerate() {
            let read = location.clone();
            let messages = match tokio::task::spawn_blocking(move || index::read(&read)).await {
                Ok(Ok(messages)) => messages,
                _ => {
                    damaged += 1;
                    continue;
                }
            };
            let tombstone = tombstones.get(&location.run.stream);
            for (at, message) in messages.iter().enumerate() {
                if tombstone.is_some_and(|up_to| message.id <= *up_to) {
                    continue;
                }
                as_of = as_of.max(Some(message.id));
                let doc = message_document(
                    message.id,
                    &location.run.stream,
                    0,
                    &message.headers,
                    &message.value,
                );
                if !stats.add(&doc) {
                    let unread = messages[at + 1..]
                        .iter()
                        .any(|later| !tombstone.is_some_and(|up_to| later.id <= *up_to));
                    stats.sampled =
                        stats.sampled && (unread || index + 1 < runs.len() || next.is_some());
                    break 'walk;
                }
            }
        }
        match next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    let mut partial = Vec::new();
    if uncovered > 0 {
        partial.push(Partial {
            reason: "uncovered",
            count: uncovered,
        });
    }
    if damaged > 0 {
        partial.push(Partial {
            reason: "damaged",
            count: damaged,
        });
    }
    let source = if file_stats.covered.is_empty() {
        "scan"
    } else if stats.scanned == 0 {
        "parquet"
    } else {
        "mixed"
    };
    Ok(Schema {
        stream,
        source,
        messages: stats.messages,
        sampled: stats.sampled,
        as_of: as_of.map(|id| id.to_string()),
        fields: stats.fields(),
        partial,
    })
}

struct Stats {
    cap: usize,
    messages: usize,
    scanned: usize,
    sampled: bool,
    fields: BTreeMap<String, Counts>,
}

#[derive(Default)]
struct Counts {
    present: usize,
    nulls: usize,
    types: [bool; 5],
}

impl Stats {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            messages: 0,
            scanned: 0,
            sampled: false,
            fields: BTreeMap::new(),
        }
    }

    fn from_file(cap: usize, file: &SchemaStats) -> Self {
        let mut stats = Self::new(cap);
        stats.messages = file.messages as usize;
        for (path, leaf) in &file.leaves {
            let mut types = [false; 5];
            for name in &leaf.types {
                if let Some(index) = TYPES.iter().position(|known| name.as_str() == *known) {
                    types[index] = true;
                }
            }
            stats.fields.insert(
                path.clone(),
                Counts {
                    present: leaf.present as usize,
                    nulls: leaf.nulls as usize,
                    types,
                },
            );
        }
        stats
    }

    fn add(&mut self, doc: &Value) -> bool {
        if self.scanned >= self.cap {
            return false;
        }
        self.scanned += 1;
        self.messages += 1;
        self.sampled = self.scanned >= self.cap;
        for name in ["value", "header"] {
            if let Some(value) = doc.get(name) {
                self.walk(name, value);
            }
        }
        !self.sampled
    }

    fn walk(&mut self, path: &str, value: &Value) {
        match value {
            Value::Object(object) if !object.is_empty() => {
                for (key, child) in object {
                    self.walk(&format!("{path}.{key}"), child);
                }
            }
            _ => self.leaf(path, value),
        }
    }

    fn leaf(&mut self, path: &str, value: &Value) {
        let counts = self.fields.entry(path.to_owned()).or_default();
        if value.is_null() {
            counts.nulls += 1;
            return;
        }
        counts.present += 1;
        if let Some(index) = type_index(value) {
            counts.types[index] = true;
        }
    }

    fn fields(&self) -> Vec<Field> {
        self.fields
            .iter()
            .filter(|(_, counts)| counts.present + counts.nulls > 0)
            .map(|(path, counts)| {
                let missing = self.messages.saturating_sub(counts.present + counts.nulls);
                Field {
                    path: path.clone(),
                    types: TYPES
                        .iter()
                        .enumerate()
                        .filter(|(index, _)| counts.types[*index])
                        .map(|(_, name)| (*name).to_owned())
                        .collect(),
                    present: counts.present,
                    nulls: counts.nulls,
                    missing,
                    null_rate: rate(counts.nulls + missing, self.messages),
                }
            })
            .collect()
    }
}

fn type_index(value: &Value) -> Option<usize> {
    Some(match value {
        Value::Bool(_) => 0,
        Value::Number(_) => 1,
        Value::String(_) => 2,
        Value::Array(_) => 3,
        Value::Object(_) => 4,
        Value::Null => return None,
    })
}

fn rate(absent: usize, messages: usize) -> f64 {
    if messages == 0 {
        return 0.0;
    }
    let value = absent as f64 / messages as f64;
    (value * 1_000_000.0).round() / 1_000_000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use verdandi_store::engine::SchemaLeaf;

    #[test]
    fn a_cap_stops_the_walk_and_marks_it_sampled() {
        let mut stats = Stats::new(2);
        assert!(stats.add(&json!({"value": {"amount": 1}})));
        assert!(!stats.add(&json!({"value": {"amount": 2}})));
        assert!(!stats.add(&json!({"value": {"amount": 3}})));
        assert_eq!(stats.messages, 2);
        assert!(stats.sampled);
    }

    #[test]
    fn file_stats_and_a_scanned_pass_merge() {
        let file = SchemaStats {
            messages: 2,
            as_of: None,
            leaves: BTreeMap::from([(
                "value.amount".to_owned(),
                SchemaLeaf {
                    present: 2,
                    nulls: 0,
                    types: BTreeSet::from(["number".to_owned()]),
                },
            )]),
            covered: BTreeSet::new(),
        };
        let mut stats = Stats::from_file(10, &file);
        assert!(stats.add(&json!({"value": {"amount": 3, "note": "x"}})));
        assert_eq!(stats.messages, 3);
        let fields = stats.fields();
        let amount = fields
            .iter()
            .find(|field| field.path == "value.amount")
            .expect("value.amount");
        assert_eq!((amount.present, amount.nulls, amount.missing), (3, 0, 0));
        assert_eq!(amount.types, ["number".to_owned()]);
        assert_eq!(amount.null_rate, 0.0);
        let note = fields
            .iter()
            .find(|field| field.path == "value.note")
            .expect("value.note");
        assert_eq!((note.present, note.missing), (1, 2));
        assert_eq!(note.null_rate, 0.666667);
        assert_eq!(note.types, ["string".to_owned()]);
    }
}
