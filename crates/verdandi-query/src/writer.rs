use std::collections::BTreeMap;
use std::io::Write;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use parquet::arrow::ArrowWriter;
use parquet::errors::ParquetError;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

const FORMAT: &str = "verdandi-parquet-2";
const TYPES: [&str; 5] = ["boolean", "number", "string", "array", "object"];
const MAX_TYPED: usize = 64;
const MAX_EXACT: u64 = 1 << 53;

pub struct Row<'a> {
    pub id: &'a str,
    pub segment: &'a str,
    pub stream: &'a str,
    pub at_ms: u64,
    pub headers: &'a [(String, String)],
    pub value: &'a [u8],
}

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct Stats {
    pub streams: BTreeMap<String, StreamStats>,
}

pub struct Written {
    pub stats: Stats,
    pub fields: BTreeMap<String, String>,
    pub kinds: BTreeMap<String, String>,
}

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct StreamStats {
    pub messages: u64,
    pub leaves: BTreeMap<String, LeafStats>,
    pub max_id: Option<String>,
    pub tombstone: Option<String>,
}

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct LeafStats {
    pub present: u64,
    pub nulls: u64,
    pub types: Vec<String>,
}

#[derive(Clone, Copy)]
enum Typed {
    Boolean,
    Int64,
    Float64,
    Utf8,
}

impl Typed {
    fn data_type(self) -> DataType {
        match self {
            Typed::Boolean => DataType::Boolean,
            Typed::Int64 => DataType::Int64,
            Typed::Float64 => DataType::Float64,
            Typed::Utf8 => DataType::Utf8,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Typed::Boolean => "bool",
            Typed::Int64 => "int64",
            Typed::Float64 => "float64",
            Typed::Utf8 => "utf8",
        }
    }
}

#[derive(Default)]
struct FieldPlan {
    paths: BTreeMap<String, PathPlan>,
}

#[derive(Default)]
struct PathPlan {
    boolean: bool,
    number: bool,
    string: bool,
    object: bool,
    array: bool,
    all_i64: bool,
    all_i64_or_f64: bool,
    has_float: bool,
    exact: bool,
}

impl FieldPlan {
    fn object(&mut self, path: &str) {
        self.paths
            .entry(path.to_owned())
            .or_insert_with(PathPlan::start)
            .object = true;
    }

    fn leaf(&mut self, path: &str, value: &Value) {
        if value.is_null() {
            return;
        }
        let plan = self
            .paths
            .entry(path.to_owned())
            .or_insert_with(PathPlan::start);
        match value {
            Value::Bool(_) => plan.boolean = true,
            Value::Number(number) => {
                plan.number = true;
                if !number.is_i64() {
                    plan.all_i64 = false;
                }
                if !(number.is_i64() || number.is_f64()) {
                    plan.all_i64_or_f64 = false;
                }
                if number.is_f64() {
                    plan.has_float = true;
                }
                if let Some(value) = number.as_i64()
                    && value.unsigned_abs() > MAX_EXACT
                {
                    plan.exact = false;
                }
            }
            Value::String(_) => plan.string = true,
            Value::Array(_) => plan.array = true,
            Value::Object(_) => plan.object = true,
            Value::Null => {}
        }
    }

    fn typed(&self) -> Vec<(String, Typed)> {
        let mut ordered: Vec<(&String, &PathPlan)> = self
            .paths
            .iter()
            .filter(|(path, _)| path.starts_with("value."))
            .collect();
        ordered.extend(
            self.paths
                .iter()
                .filter(|(path, _)| path.starts_with("header.")),
        );
        ordered.extend(
            self.paths
                .iter()
                .filter(|(path, _)| !path.starts_with("value.") && !path.starts_with("header.")),
        );
        ordered
            .into_iter()
            .filter_map(|(path, plan)| plan.typed().map(|kind| (path.clone(), kind)))
            .take(MAX_TYPED)
            .collect()
    }
}

impl PathPlan {
    fn start() -> Self {
        Self {
            all_i64: true,
            all_i64_or_f64: true,
            exact: true,
            ..Self::default()
        }
    }

    fn typed(&self) -> Option<Typed> {
        if self.boolean {
            return (!self.number && !self.string && !self.object && !self.array)
                .then_some(Typed::Boolean);
        }
        if self.string {
            return (!self.number && !self.object && !self.array).then_some(Typed::Utf8);
        }
        if !self.number || self.object || self.array {
            return None;
        }
        if self.all_i64 {
            Some(Typed::Int64)
        } else if self.all_i64_or_f64 && self.has_float && self.exact {
            Some(Typed::Float64)
        } else {
            None
        }
    }
}

impl Stats {
    fn add(&mut self, row: &Row<'_>, document: &Value, plan: &mut FieldPlan) {
        let stream = self.streams.entry(row.stream.to_owned()).or_default();
        stream.messages += 1;
        for name in ["value", "header"] {
            if let Some(value) = document.get(name) {
                walk(stream, plan, name, value);
            }
        }
    }

    fn sort_types(&mut self) {
        for stream in self.streams.values_mut() {
            for leaf in stream.leaves.values_mut() {
                leaf.types.sort_by_key(|name| rank(name));
            }
        }
    }
}

pub fn write<W: Write + Send>(
    sink: W,
    rows: &[Row<'_>],
    build_epoch: u64,
    tombstones: &BTreeMap<String, String>,
) -> Result<Written, ParquetError> {
    let mut stats = Stats::default();
    let mut plan = FieldPlan::default();
    let mut ids = Vec::with_capacity(rows.len());
    let mut streams = Vec::with_capacity(rows.len());
    let mut ats = Vec::with_capacity(rows.len());
    let mut segments = Vec::with_capacity(rows.len());
    let mut headers = Vec::with_capacity(rows.len());
    let mut encodings = Vec::with_capacity(rows.len());
    let mut documents = Vec::with_capacity(rows.len());
    for row in rows {
        let parsed = serde_json::from_slice::<Value>(row.value).ok();
        let is_json = parsed.is_some();
        let header: Map<String, Value> = row
            .headers
            .iter()
            .map(|(name, value)| (name.to_lowercase(), Value::from(value.as_str())))
            .collect();
        let mut document = Map::new();
        document.insert("header".to_owned(), Value::Object(header.clone()));
        if let Some(value) = parsed {
            document.insert("value".to_owned(), value);
        }
        let document = Value::Object(document);
        stats.add(row, &document, &mut plan);
        ids.push(row.id);
        streams.push(row.stream);
        ats.push(row.at_ms as i64);
        segments.push(row.segment);
        headers.push(Value::Object(header).to_string());
        encodings.push(if is_json { "json" } else { "base64" });
        documents.push(document);
    }
    stats.sort_types();
    for (name, stream) in stats.streams.iter_mut() {
        stream.max_id = rows
            .iter()
            .filter(|row| row.stream == name.as_str())
            .map(|row| row.id)
            .max()
            .map(str::to_owned);
        stream.tombstone = tombstones.get(name).cloned();
    }
    let typed = plan.typed();
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(ids)),
        Arc::new(StringArray::from(streams)),
        Arc::new(Int64Array::from(ats)),
        Arc::new(StringArray::from(segments)),
        Arc::new(StringArray::from(headers)),
        Arc::new(BinaryArray::from_iter_values(
            rows.iter().map(|row| row.value),
        )),
        Arc::new(StringArray::from(encodings)),
    ];
    columns.extend(typed_columns(&typed, &documents));
    let schema = schema(&typed);
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns)?;
    let fields: BTreeMap<String, String> = typed
        .iter()
        .enumerate()
        .map(|(index, (path, _))| (format!("v_{index}"), path.clone()))
        .collect();
    let kinds: BTreeMap<String, String> = typed
        .iter()
        .enumerate()
        .map(|(index, (_, kind))| (format!("v_{index}"), kind.name().to_owned()))
        .collect();
    let properties = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![
            KeyValue::new("format".to_owned(), FORMAT.to_owned()),
            KeyValue::new("build_epoch".to_owned(), build_epoch.to_string()),
            KeyValue::new("tombstones".to_owned(), json(tombstones)?),
            KeyValue::new("stats".to_owned(), json(&stats)?),
            KeyValue::new("fields".to_owned(), json(&fields)?),
            KeyValue::new("kinds".to_owned(), json(&kinds)?),
        ]))
        .build();
    let mut writer = ArrowWriter::try_new(sink, schema, Some(properties))?;
    if !rows.is_empty() {
        writer.write(&batch)?;
    }
    writer.close()?;
    Ok(Written {
        stats,
        fields,
        kinds,
    })
}

fn schema(typed: &[(String, Typed)]) -> SchemaRef {
    let mut fields = vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("stream", DataType::Utf8, false),
        Field::new("at", DataType::Int64, false),
        Field::new("segment", DataType::Utf8, false),
        Field::new("headers", DataType::Utf8, false),
        Field::new("value", DataType::Binary, false),
        Field::new("encoding", DataType::Utf8, false),
    ];
    for (index, (_, kind)) in typed.iter().enumerate() {
        fields.push(Field::new(format!("v_{index}"), kind.data_type(), true));
    }
    Arc::new(Schema::new(fields))
}

fn typed_columns(typed: &[(String, Typed)], documents: &[Value]) -> Vec<ArrayRef> {
    typed
        .iter()
        .map(|(path, kind)| match kind {
            Typed::Boolean => {
                let values: Vec<Option<bool>> =
                    documents.iter().map(|doc| bool_value(doc, path)).collect();
                Arc::new(BooleanArray::from(values)) as ArrayRef
            }
            Typed::Int64 => {
                let values: Vec<Option<i64>> =
                    documents.iter().map(|doc| int_value(doc, path)).collect();
                Arc::new(Int64Array::from(values)) as ArrayRef
            }
            Typed::Float64 => {
                let values: Vec<Option<f64>> =
                    documents.iter().map(|doc| float_value(doc, path)).collect();
                Arc::new(Float64Array::from(values)) as ArrayRef
            }
            Typed::Utf8 => {
                let values: Vec<Option<String>> = documents
                    .iter()
                    .map(|doc| string_value(doc, path))
                    .collect();
                Arc::new(StringArray::from(values)) as ArrayRef
            }
        })
        .collect()
}

fn resolve<'a>(document: &'a Value, path: &str) -> Option<&'a Value> {
    let mut value = document;
    for part in path.split('.') {
        value = match value {
            Value::Object(object) => object.get(part)?,
            _ => return None,
        };
    }
    Some(value)
}

fn bool_value(document: &Value, path: &str) -> Option<bool> {
    match resolve(document, path) {
        Some(Value::Bool(value)) => Some(*value),
        _ => None,
    }
}

fn int_value(document: &Value, path: &str) -> Option<i64> {
    match resolve(document, path) {
        Some(Value::Number(number)) => number.as_i64(),
        _ => None,
    }
}

fn float_value(document: &Value, path: &str) -> Option<f64> {
    match resolve(document, path) {
        Some(Value::Number(number)) => number.as_f64(),
        _ => None,
    }
}

fn string_value(document: &Value, path: &str) -> Option<String> {
    match resolve(document, path) {
        Some(Value::String(value)) => Some(value.clone()),
        _ => None,
    }
}

fn json<T: Serialize + ?Sized>(value: &T) -> Result<String, ParquetError> {
    serde_json::to_string(value).map_err(|error| ParquetError::General(error.to_string()))
}

fn walk(stream: &mut StreamStats, plan: &mut FieldPlan, path: &str, value: &Value) {
    match value {
        Value::Object(object) if !object.is_empty() => {
            plan.object(path);
            for (key, child) in object {
                walk(stream, plan, &format!("{path}.{key}"), child);
            }
        }
        _ => leaf(stream, plan, path, value),
    }
}

fn leaf(stream: &mut StreamStats, plan: &mut FieldPlan, path: &str, value: &Value) {
    let leaf = stream.leaves.entry(path.to_owned()).or_default();
    if value.is_null() {
        leaf.nulls += 1;
        return;
    }
    leaf.present += 1;
    if let Some(name) = type_name(value)
        && !leaf.types.iter().any(|known| known == name)
    {
        leaf.types.push(name.to_owned());
    }
    plan.leaf(path, value);
}

fn type_name(value: &Value) -> Option<&'static str> {
    Some(match value {
        Value::Bool(_) => TYPES[0],
        Value::Number(_) => TYPES[1],
        Value::String(_) => TYPES[2],
        Value::Array(_) => TYPES[3],
        Value::Object(_) => TYPES[4],
        Value::Null => return None,
    })
}

fn rank(name: &str) -> usize {
    TYPES
        .iter()
        .position(|known| *known == name)
        .unwrap_or(TYPES.len())
}
