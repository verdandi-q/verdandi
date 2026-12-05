use std::collections::{BTreeMap, BTreeSet};

use verdandi_core::bounds::{Bound, Bounds, Kind};
use verdandi_core::filter::Scalar;
use verdandi_core::ids::SegmentId;

use crate::records::Message;

const MAX_INDEXED_PATHS: usize = 64;
const MAX_TEXT_BYTES: usize = 256;
const MAX_ENTRY_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Value {
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
}

impl Value {
    fn scalar(&self) -> Scalar<'_> {
        match self {
            Value::Bool(b) => Scalar::Bool(*b),
            Value::Int(n) => Scalar::Int(*n),
            Value::Float(f) => Scalar::Float(*f),
            Value::Text(text) => Scalar::Text(text),
        }
    }

    fn bytes(&self) -> usize {
        match self {
            Value::Bool(_) => 1,
            Value::Int(_) | Value::Float(_) => 8,
            Value::Text(text) => text.len(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Field {
    pub present: bool,
    pub kind: Kind,
    pub min: Value,
    pub max: Value,
}

impl Field {
    fn absent() -> Field {
        Field {
            present: false,
            kind: Kind::Bool,
            min: Value::Bool(false),
            max: Value::Bool(false),
        }
    }

    fn indexed(aggregate: Aggregate) -> Field {
        match aggregate {
            Aggregate::Bool { min, max } => Field {
                present: true,
                kind: Kind::Bool,
                min: Value::Bool(min),
                max: Value::Bool(max),
            },
            Aggregate::Int { min, max } => Field {
                present: true,
                kind: Kind::Int,
                min: Value::Int(min),
                max: Value::Int(max),
            },
            Aggregate::Float { min, max } => Field {
                present: true,
                kind: Kind::Float,
                min: Value::Float(min),
                max: Value::Float(max),
            },
            Aggregate::Text { min, max } => Field {
                present: true,
                kind: Kind::Text,
                min: Value::Text(min),
                max: Value::Text(max),
            },
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct StreamFields {
    pub fields: BTreeMap<String, Field>,
    // allow: covered_to gates pruning in the candidate command in the next slice job
    #[allow(dead_code)]
    pub covered_to: u32,
}

impl StreamFields {
    pub(crate) fn bound(&self, path: &[&str]) -> Bound<'_> {
        if path == ["attempt"] {
            return Bound::Unknown;
        }
        let key = path_key(path);
        match self.fields.get(key.as_str()) {
            None => Bound::Missing,
            Some(field) if field.present => Bound::Scalar {
                kind: field.kind,
                min: field.min.scalar(),
                max: field.max.scalar(),
            },
            Some(_) => Bound::Unknown,
        }
    }
}

impl Bounds for StreamFields {
    fn field(&self, path: &[&str]) -> Bound<'_> {
        self.bound(path)
    }
}

enum Aggregate {
    Bool { min: bool, max: bool },
    Int { min: i64, max: i64 },
    Float { min: f64, max: f64 },
    Text { min: String, max: String },
}

#[derive(Default)]
struct Leaf {
    seen: bool,
    mixed: bool,
    state: Option<Aggregate>,
}

impl Leaf {
    fn absorb(&mut self, value: &serde_json::Value) {
        self.seen = true;
        match value {
            serde_json::Value::Bool(b) => self.absorb_bool(*b),
            serde_json::Value::Number(n) => self.absorb_number(n),
            serde_json::Value::String(text) => self.absorb_text(text),
            _ => {}
        }
    }

    fn absorb_bool(&mut self, value: bool) {
        if self.mixed {
            return;
        }
        match &mut self.state {
            None => {
                self.state = Some(Aggregate::Bool {
                    min: value,
                    max: value,
                })
            }
            Some(Aggregate::Bool { min, max }) => {
                *min = *min && value;
                *max = *max || value;
            }
            _ => self.mixed = true,
        }
    }

    fn absorb_number(&mut self, value: &serde_json::Number) {
        if self.mixed {
            return;
        }
        if let Some(int) = value.as_i64() {
            match &mut self.state {
                None => self.state = Some(Aggregate::Int { min: int, max: int }),
                Some(Aggregate::Int { min, max }) => {
                    *min = (*min).min(int);
                    *max = (*max).max(int);
                }
                _ => self.mixed = true,
            }
            return;
        }
        if let Some(float) = value.as_f64() {
            match &mut self.state {
                None => {
                    self.state = Some(Aggregate::Float {
                        min: float,
                        max: float,
                    })
                }
                Some(Aggregate::Float { min, max }) => {
                    if float < *min {
                        *min = float;
                    }
                    if float > *max {
                        *max = float;
                    }
                }
                _ => self.mixed = true,
            }
            return;
        }
        self.mixed = true;
    }

    fn absorb_text(&mut self, value: &str) {
        if value.len() > MAX_TEXT_BYTES {
            self.mixed = true;
            return;
        }
        if self.mixed {
            return;
        }
        match &mut self.state {
            None => {
                self.state = Some(Aggregate::Text {
                    min: value.to_owned(),
                    max: value.to_owned(),
                })
            }
            Some(Aggregate::Text { min, max }) => {
                if value.as_bytes() < min.as_bytes() {
                    *min = value.to_owned();
                }
                if value.as_bytes() > max.as_bytes() {
                    *max = value.to_owned();
                }
            }
            _ => self.mixed = true,
        }
    }
}

fn walk(path: &mut Vec<String>, value: &serde_json::Value, leaves: &mut BTreeMap<String, Leaf>) {
    let Some(map) = value.as_object() else {
        if !path.is_empty() {
            leaves.entry(path.join(".")).or_default().absorb(value);
        }
        return;
    };
    if !path.is_empty() {
        leaves.entry(path.join(".")).or_default().seen = true;
    }
    for (key, child) in map {
        if path.is_empty() && key == "attempt" {
            continue;
        }
        path.push(key.clone());
        walk(path, child, leaves);
        path.pop();
    }
}

fn rank(path: &str) -> u8 {
    if path == "value" || path.starts_with("value.") {
        0
    } else if path == "header" || path.starts_with("header.") {
        1
    } else {
        2
    }
}

fn path_key(path: &[&str]) -> String {
    let mut key = String::new();
    for (index, name) in path.iter().enumerate() {
        if index > 0 {
            key.push('.');
        }
        if index == 1 && path[0] == "header" {
            key.push_str(&name.to_lowercase());
        } else {
            key.push_str(name);
        }
    }
    key
}

fn entry_bytes(entry: &StreamFields) -> usize {
    let per_field = std::mem::size_of::<Field>() + std::mem::size_of::<(SegmentId, String)>() + 64;
    4 + std::mem::size_of::<StreamFields>()
        + entry
            .fields
            .iter()
            .map(|(path, field)| per_field + path.len() + field.min.bytes() + field.max.bytes())
            .sum::<usize>()
}

#[derive(Debug, Default)]
pub(crate) struct Fields {
    entries: BTreeMap<(SegmentId, String), StreamFields>,
}

impl Fields {
    pub(crate) fn build(
        _segment: SegmentId,
        stream: &str,
        messages: &[Message],
        covered_to: u32,
    ) -> StreamFields {
        let mut leaves: BTreeMap<String, Leaf> = BTreeMap::new();
        let mut path: Vec<String> = Vec::new();
        for message in messages {
            let document = crate::engine::message_document(
                message.id,
                stream,
                0,
                &message.headers,
                &message.value,
            );
            walk(&mut path, &document, &mut leaves);
        }
        let mut fields = BTreeMap::new();
        let mut budget = MAX_INDEXED_PATHS;
        let mut ordered: Vec<(String, Leaf)> = leaves.into_iter().collect();
        ordered.sort_by_key(|(path, _)| rank(path));
        for (path, leaf) in ordered {
            let field = match leaf.state {
                Some(aggregate) if !leaf.mixed && budget > 0 => {
                    budget -= 1;
                    Field::indexed(aggregate)
                }
                _ => Field::absent(),
            };
            fields.insert(path, field);
        }
        StreamFields { fields, covered_to }
    }

    pub(crate) fn insert(&mut self, segment: SegmentId, stream: String, entry: StreamFields) {
        if entry_bytes(&entry) > MAX_ENTRY_BYTES {
            return;
        }
        self.entries.insert((segment, stream), entry);
    }

    pub(crate) fn remove_segment(&mut self, segment: SegmentId) {
        self.entries.retain(|(owner, _), _| *owner != segment);
    }

    // allow: get reads the index for the candidate command in the next slice job
    #[allow(dead_code)]
    pub(crate) fn get(&self, segment: SegmentId, stream: &str) -> Option<&StreamFields> {
        self.entries.get(&(segment, stream.to_owned()))
    }

    pub(crate) fn evict_to(
        &mut self,
        limit_bytes: usize,
        owner_first_ms: impl Fn(SegmentId) -> u64,
    ) -> Vec<SegmentId> {
        let mut dropped = Vec::new();
        while self.len_bytes() > limit_bytes {
            let Some(oldest) = self.oldest(&owner_first_ms) else {
                break;
            };
            self.remove_segment(oldest);
            dropped.push(oldest);
        }
        dropped
    }

    fn oldest(&self, owner_first_ms: &impl Fn(SegmentId) -> u64) -> Option<SegmentId> {
        let mut segments: BTreeSet<SegmentId> = BTreeSet::new();
        segments.extend(self.entries.keys().map(|(segment, _)| *segment));
        segments
            .into_iter()
            .min_by_key(|segment| owner_first_ms(*segment))
    }

    pub(crate) fn len_bytes(&self) -> usize {
        self.entries.values().map(entry_bytes).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use verdandi_core::Timing;
    use verdandi_core::filter::Filter;
    use verdandi_core::ids::MessageId;

    fn lcg(seed: &mut u64) -> u64 {
        *seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *seed >> 33
    }

    fn segment(seq: u32) -> SegmentId {
        SegmentId {
            incarnation: 5,
            seq,
        }
    }

    fn id(position: u32) -> MessageId {
        MessageId::new(1_000, 9, position as u16).unwrap()
    }

    fn message(position: u32, value: serde_json::Value) -> Message {
        Message {
            position,
            id: id(position),
            timing: Timing::default(),
            origin: None,
            headers: Vec::new(),
            value: serde_json::to_vec(&value).unwrap(),
        }
    }

    fn scalar<'a>(kind: Kind, min: Scalar<'a>, max: Scalar<'a>) -> Bound<'a> {
        Bound::Scalar { kind, min, max }
    }

    fn parsed(text: &str) -> Filter {
        Filter::parse(text).unwrap()
    }

    #[test]
    fn min_and_max_hold_per_kind() {
        let messages = [
            message(
                0,
                serde_json::json!({"n": 5, "f": 1.5, "t": "banana", "b": false}),
            ),
            message(
                1,
                serde_json::json!({"n": 9, "f": 2.25, "t": "apple", "b": true}),
            ),
        ];
        let entry = Fields::build(segment(1), "orders", &messages, 1);
        assert_eq!(
            entry.bound(&["value", "n"]),
            scalar(Kind::Int, Scalar::Int(5), Scalar::Int(9))
        );
        assert_eq!(
            entry.bound(&["value", "f"]),
            scalar(Kind::Float, Scalar::Float(1.5), Scalar::Float(2.25))
        );
        assert_eq!(
            entry.bound(&["value", "t"]),
            scalar(Kind::Text, Scalar::Text("apple"), Scalar::Text("banana"))
        );
        assert_eq!(
            entry.bound(&["value", "b"]),
            scalar(Kind::Bool, Scalar::Bool(false), Scalar::Bool(true))
        );
        let single = [message(2, serde_json::json!({"only": 7}))];
        let entry = Fields::build(segment(1), "orders", &single, 2);
        assert_eq!(
            entry.bound(&["value", "only"]),
            scalar(Kind::Int, Scalar::Int(7), Scalar::Int(7))
        );
    }

    #[test]
    fn nested_value_paths_are_indexed_and_their_parents_are_unknown() {
        let messages = [
            message(0, serde_json::json!({"customer": {"id": 3}})),
            message(1, serde_json::json!({"customer": {"id": 9}})),
        ];
        let entry = Fields::build(segment(1), "orders", &messages, 1);
        assert_eq!(
            entry.bound(&["value", "customer", "id"]),
            scalar(Kind::Int, Scalar::Int(3), Scalar::Int(9))
        );
        assert_eq!(entry.bound(&["value", "customer"]), Bound::Unknown);
        assert!(!parsed("value.customer.id = 6").definitely_false(&entry));
        assert!(parsed("value.customer.id = 2").definitely_false(&entry));
        assert!(parsed("value.customer.id < 3").definitely_false(&entry));
        assert!(!parsed("value.customer.id > 3").definitely_false(&entry));
    }

    #[test]
    fn header_lookup_is_case_insensitive() {
        let mut m = message(0, serde_json::json!({"ok": true}));
        m.headers = vec![("Content-Type".to_owned(), "application/json".to_owned())];
        let entry = Fields::build(segment(1), "orders", &[m], 0);
        assert_eq!(
            entry.bound(&["header", "content-type"]),
            scalar(
                Kind::Text,
                Scalar::Text("application/json"),
                Scalar::Text("application/json")
            )
        );
        assert_eq!(
            entry.bound(&["header", "Content-Type"]),
            entry.bound(&["header", "content-type"])
        );
        assert!(!parsed("header.Content-Type = 'application/json'").definitely_false(&entry));
        assert!(parsed("header.Content-Type = 'text/plain'").definitely_false(&entry));
    }

    #[test]
    fn a_path_that_changes_kind_is_unknown_and_never_prunes() {
        let messages = [
            message(0, serde_json::json!({"x": 1, "y": 1})),
            message(1, serde_json::json!({"x": "a", "y": 1.5})),
        ];
        let entry = Fields::build(segment(1), "orders", &messages, 1);
        assert_eq!(entry.bound(&["value", "x"]), Bound::Unknown);
        assert_eq!(entry.bound(&["value", "y"]), Bound::Unknown);
        assert!(!parsed("value.x = 1").definitely_false(&entry));
        assert!(!parsed("value.x != null").definitely_false(&entry));
        assert!(!parsed("value.x < 100").definitely_false(&entry));
        assert!(!parsed("value.y = 1").definitely_false(&entry));
    }

    #[test]
    fn a_long_string_gets_no_bounds_and_a_short_one_does() {
        let messages = [message(
            0,
            serde_json::json!({"big": "x".repeat(300), "small": "0123456789"}),
        )];
        let entry = Fields::build(segment(1), "orders", &messages, 0);
        assert_eq!(entry.bound(&["value", "big"]), Bound::Unknown);
        assert_eq!(
            entry.bound(&["value", "small"]),
            scalar(
                Kind::Text,
                Scalar::Text("0123456789"),
                Scalar::Text("0123456789")
            )
        );
        assert!(!parsed("value.big = 'nope'").definitely_false(&entry));
    }

    #[test]
    fn only_the_first_64_paths_are_indexed_and_the_rest_are_unknown() {
        let mut doc = serde_json::Map::new();
        for n in 0..70 {
            doc.insert(format!("k{n:02}"), serde_json::Value::from(i64::from(n)));
        }
        let messages = [message(0, serde_json::Value::Object(doc))];
        let entry = Fields::build(segment(1), "orders", &messages, 0);
        let indexed = entry.fields.values().filter(|field| field.present).count();
        assert_eq!(indexed, 64);
        assert_eq!(
            entry.bound(&["value", "k00"]),
            scalar(Kind::Int, Scalar::Int(0), Scalar::Int(0))
        );
        assert_eq!(entry.bound(&["value", "k64"]), Bound::Unknown);
        assert!(!parsed("value.k64 = 69").definitely_false(&entry));
    }

    #[test]
    fn covered_to_reports_the_maximum_run_start() {
        let messages = [
            message(100, serde_json::json!({"a": 1})),
            message(101, serde_json::json!({"a": 2})),
            message(200, serde_json::json!({"a": 3})),
            message(201, serde_json::json!({"a": 4})),
        ];
        let covered_to = messages.chunks(2).map(|run| run[0].position).max().unwrap();
        let entry = Fields::build(segment(1), "orders", &messages, covered_to);
        assert_eq!(entry.covered_to, 200);
    }

    #[test]
    fn entry_bytes_counts_the_live_heap() {
        let mut fields = BTreeMap::new();
        fields.insert(
            "value.n".to_owned(),
            Field::indexed(Aggregate::Int { min: 5, max: 5 }),
        );
        let entry = StreamFields {
            fields,
            covered_to: 0,
        };
        assert!(entry_bytes(&entry) >= std::mem::size_of::<Field>() + 64);
    }

    #[test]
    fn value_paths_are_indexed_before_headers() {
        let mut m = message(0, serde_json::json!({"amount": 5}));
        m.headers = (0..64).map(|n| (format!("a{n}"), "v".to_owned())).collect();
        let entry = Fields::build(segment(1), "orders", &[m], 0);
        assert_eq!(
            entry.bound(&["value", "amount"]),
            scalar(Kind::Int, Scalar::Int(5), Scalar::Int(5))
        );
        assert!(entry.fields["value.amount"].present);
    }

    #[test]
    fn eviction_drops_whole_segments_oldest_first() {
        let mut fields = Fields::default();
        let a = segment(1);
        let b = segment(2);
        let c = segment(3);
        let groups = vec![
            (a, vec!["orders".to_owned(), "billing".to_owned()]),
            (b, vec!["orders".to_owned()]),
            (c, vec!["orders".to_owned()]),
        ];
        for (owner, streams) in groups {
            for stream in streams {
                fields.insert(
                    owner,
                    stream.clone(),
                    Fields::build(
                        owner,
                        &stream,
                        &[message(0, serde_json::json!({"n": 1}))],
                        0,
                    ),
                );
            }
        }
        let first_ms = |s: SegmentId| match s.seq {
            2 => 50,
            1 => 100,
            _ => 200,
        };
        let before = fields.len_bytes();
        let a_bytes: usize = ["orders", "billing"]
            .map(|s| entry_bytes(fields.get(a, s).unwrap()))
            .into_iter()
            .sum();
        let b_bytes = entry_bytes(fields.get(b, "orders").unwrap());
        let dropped = fields.evict_to(before - b_bytes, first_ms);
        assert_eq!(dropped, [b]);
        assert_eq!(fields.len_bytes(), before - b_bytes);
        assert!(fields.get(b, "orders").is_none());
        assert!(fields.get(a, "orders").is_some());
        assert!(fields.get(a, "billing").is_some());
        assert!(fields.get(c, "orders").is_some());
        fields.insert(
            b,
            "orders".to_owned(),
            Fields::build(b, "orders", &[message(0, serde_json::json!({"n": 1}))], 0),
        );
        let dropped = fields.evict_to(before - b_bytes - a_bytes, first_ms);
        assert_eq!(dropped, [b, a]);
        assert_eq!(fields.len_bytes(), before - b_bytes - a_bytes);
        assert!(fields.get(a, "orders").is_none());
        assert!(fields.get(a, "billing").is_none());
        assert!(fields.get(c, "orders").is_some());
        assert!(fields.evict_to(usize::MAX, first_ms).is_empty());
    }

    #[test]
    fn attempt_is_omitted_and_unknown() {
        let entry = Fields::build(
            segment(1),
            "orders",
            &[message(0, serde_json::json!({"n": 1}))],
            0,
        );
        assert!(!entry.fields.contains_key("attempt"));
        assert_eq!(entry.bound(&["attempt"]), Bound::Unknown);
        assert!(!parsed("attempt = 0").definitely_false(&entry));
    }

    #[test]
    fn missing_is_only_for_paths_absent_from_every_message() {
        let messages = [
            message(0, serde_json::json!({"a": 1})),
            message(1, serde_json::json!({})),
        ];
        let entry = Fields::build(segment(1), "orders", &messages, 1);
        assert_eq!(entry.bound(&["value", "b"]), Bound::Missing);
        assert!(parsed("value.b = 1").definitely_false(&entry));
        assert!(parsed("value.b != null").definitely_false(&entry));
        assert_eq!(
            entry.bound(&["value", "a"]),
            scalar(Kind::Int, Scalar::Int(1), Scalar::Int(1))
        );
        assert!(!parsed("value.a != null").definitely_false(&entry));
        assert_eq!(entry.bound(&["value"]), Bound::Unknown);
    }

    #[test]
    fn an_entry_over_the_byte_cap_is_not_installed() {
        let mut doc = serde_json::Map::new();
        for n in 0..4000 {
            doc.insert(
                format!("k{n:04}{}", "x".repeat(300)),
                serde_json::Value::from(i64::from(n)),
            );
        }
        let entry = Fields::build(
            segment(1),
            "orders",
            &[message(0, serde_json::Value::Object(doc))],
            0,
        );
        assert!(entry_bytes(&entry) > MAX_ENTRY_BYTES);
        let mut fields = Fields::default();
        let before = fields.len_bytes();
        fields.insert(segment(1), "orders".to_owned(), entry);
        assert_eq!(fields.len_bytes(), before);
        assert!(fields.get(segment(1), "orders").is_none());
    }

    fn random_json(seed: &mut u64) -> serde_json::Value {
        let mut map = serde_json::Map::new();
        for name in ["a", "b", "c", "d"] {
            if lcg(seed).is_multiple_of(4) {
                continue;
            }
            let value = match lcg(seed) % 8 {
                0 => serde_json::Value::from((lcg(seed) % 101) as i64 - 50),
                1 => serde_json::Value::from((lcg(seed) % 1000) as f64 / 8.0),
                2 => {
                    let n = lcg(seed) % 3;
                    serde_json::Value::from(format!("s{n}"))
                }
                3 => serde_json::Value::from(lcg(seed).is_multiple_of(2)),
                4 => serde_json::Value::Null,
                5 => serde_json::Value::from("x".repeat(300)),
                6 => serde_json::json!({"n": (lcg(seed) % 10) as i64}),
                _ => serde_json::json!([(lcg(seed) % 5) as i64, (lcg(seed) % 5) as i64]),
            };
            map.insert(name.to_owned(), value);
        }
        serde_json::Value::Object(map)
    }

    fn random_cmp(seed: &mut u64) -> String {
        let paths = [
            "value.a",
            "value.b",
            "value.c",
            "value.d",
            "value.a.n",
            "header.content-type",
            "header.X-Trace",
            "stream",
            "size",
            "attempt",
            "value.z",
        ];
        let ops = ["=", "!=", "<", "<=", ">", ">=", "~"];
        let path = paths[(lcg(seed) as usize) % paths.len()];
        let op = ops[(lcg(seed) as usize) % ops.len()];
        let literal = if op == "~" {
            "'s0'".to_owned()
        } else {
            match lcg(seed) % 6 {
                0 => format!("{}", (lcg(seed) % 121) as i64 - 60),
                1 => ["1.5", "2.25"][(lcg(seed) % 2) as usize].to_owned(),
                2 => {
                    let words = ["s0", "s1", "s2", "s3", "nope"];
                    format!("'{}'", words[(lcg(seed) as usize) % words.len()])
                }
                3 => ["true", "false"][(lcg(seed) % 2) as usize].to_owned(),
                4 => "null".to_owned(),
                _ => format!("{}", lcg(seed) % 2000),
            }
        };
        format!("{path} {op} {literal}")
    }

    fn random_filter(seed: &mut u64) -> (String, Filter) {
        let a = random_cmp(seed);
        let b = random_cmp(seed);
        let text = match lcg(seed) % 4 {
            0 => a,
            1 => format!("({a} and {b})"),
            2 => format!("({a} or {b})"),
            _ => format!("not ({a})"),
        };
        let filter = Filter::parse(&text).unwrap();
        (text, filter)
    }

    #[test]
    fn random_documents_only_prune_runs_where_no_message_matches() {
        let mut seed = 0x5eed;
        let mut pruned = 0;
        for _ in 0..300 {
            let stream = "orders";
            let mut messages = Vec::new();
            for position in 0..8 {
                let mut m = message(position, random_json(&mut seed));
                if lcg(&mut seed).is_multiple_of(3) {
                    let names = ["content-type", "X-Trace"];
                    let name = names[(lcg(&mut seed) as usize) % names.len()];
                    m.headers.push((name.to_owned(), "v".to_owned()));
                }
                messages.push(m);
            }
            let entry = Fields::build(segment(1), stream, &messages, 7);
            let (text, filter) = random_filter(&mut seed);
            if filter.definitely_false(&entry) {
                pruned += 1;
                for m in &messages {
                    let doc = crate::engine::JsonDoc(crate::engine::message_document(
                        m.id, stream, 0, &m.headers, &m.value,
                    ));
                    assert!(!filter.matches(&doc), "pruned run has a match: {text}");
                }
            }
        }
        assert!(pruned > 0, "the generator never produced a prunable run");
    }
}
