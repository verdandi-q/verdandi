use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{
    Array, BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::metadata::ParquetMetaData;
use serde_json::{Value, json};
use verdandi_query::writer::{Row, write};

const ID_A: &str = "000000000001-0000000000000001-0001";
const ID_B: &str = "000000000001-0000000000000002-0002";
const ID_C: &str = "000000000001-0000000000000003-0003";

fn path(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(name);
    let _ = std::fs::remove_file(&path);
    path
}

fn batches(path: &Path) -> Vec<RecordBatch> {
    let file = File::open(path).unwrap();
    ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap()
        .map(|batch| batch.unwrap())
        .collect()
}

fn metadata(path: &Path) -> Arc<ParquetMetaData> {
    let file = File::open(path).unwrap();
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    Arc::clone(builder.metadata())
}

fn stat<'a>(kv: &'a [parquet::file::metadata::KeyValue], key: &str) -> &'a str {
    kv.iter()
        .find(|pair| pair.key == key)
        .and_then(|pair| pair.value.as_deref())
        .unwrap_or_else(|| panic!("missing metadata {key}"))
}

fn strings(batch: &RecordBatch, column: usize) -> Vec<String> {
    let array = batch
        .column(column)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    (0..array.len())
        .map(|row| array.value(row).to_owned())
        .collect()
}

fn numbers(batch: &RecordBatch, column: usize) -> Vec<i64> {
    let array = batch
        .column(column)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    (0..array.len()).map(|row| array.value(row)).collect()
}

fn bytes(batch: &RecordBatch, column: usize) -> Vec<Vec<u8>> {
    let array = batch
        .column(column)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    (0..array.len())
        .map(|row| array.value(row).to_vec())
        .collect()
}

fn optional_numbers(batch: &RecordBatch, column: usize) -> Vec<Option<i64>> {
    let array = batch
        .column(column)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    (0..array.len())
        .map(|row| (!array.is_null(row)).then(|| array.value(row)))
        .collect()
}

fn optional_floats(batch: &RecordBatch, column: usize) -> Vec<Option<f64>> {
    let array = batch
        .column(column)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    (0..array.len())
        .map(|row| (!array.is_null(row)).then(|| array.value(row)))
        .collect()
}

fn optional_bools(batch: &RecordBatch, column: usize) -> Vec<Option<bool>> {
    let array = batch
        .column(column)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    (0..array.len())
        .map(|row| (!array.is_null(row)).then(|| array.value(row)))
        .collect()
}

fn optional_strings(batch: &RecordBatch, column: usize) -> Vec<Option<String>> {
    let array = batch
        .column(column)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    (0..array.len())
        .map(|row| (!array.is_null(row)).then(|| array.value(row).to_owned()))
        .collect()
}

fn fields(path: &Path) -> BTreeMap<String, String> {
    let metadata = metadata(path);
    let kv = metadata
        .file_metadata()
        .key_value_metadata()
        .expect("key value metadata");
    serde_json::from_str(stat(kv, "fields")).unwrap()
}

fn kinds(path: &Path) -> BTreeMap<String, String> {
    let metadata = metadata(path);
    let kv = metadata
        .file_metadata()
        .key_value_metadata()
        .expect("key value metadata");
    serde_json::from_str(stat(kv, "kinds")).unwrap()
}

#[test]
fn three_rows_round_trip_with_typed_columns() {
    let file = path("three-rows.parquet");
    let headers = [("Content-Type".to_owned(), "application/json".to_owned())];
    let a = br#"{"amount":5}"#;
    let b = br#"{"amount":6}"#;
    let c = br#"{"amount":7}"#;
    let rows = [
        Row {
            id: ID_A,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 1_790_000_000_001,
            headers: &headers,
            value: a,
        },
        Row {
            id: ID_B,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 1_790_000_000_002,
            headers: &headers,
            value: b,
        },
        Row {
            id: ID_C,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 1_790_000_000_003,
            headers: &headers,
            value: c,
        },
    ];
    let sink = std::fs::File::create(&file).unwrap();
    let stats = write(sink, &rows, 1, &BTreeMap::new()).unwrap().stats;
    assert_eq!(stats.streams["orders.a"].messages, 3);

    let batches = batches(&file);
    let mut ids = Vec::new();
    let mut streams = Vec::new();
    let mut ats = Vec::new();
    let mut segments = Vec::new();
    let mut header_text = Vec::new();
    let mut values = Vec::new();
    let mut encodings = Vec::new();
    let mut content_types = Vec::new();
    let mut amounts = Vec::new();
    for batch in &batches {
        assert_eq!(batch.num_columns(), 9);
        ids.extend(strings(batch, 0));
        streams.extend(strings(batch, 1));
        ats.extend(numbers(batch, 2));
        segments.extend(strings(batch, 3));
        header_text.extend(strings(batch, 4));
        values.extend(bytes(batch, 5));
        encodings.extend(strings(batch, 6));
        amounts.extend(numbers(batch, 7));
        content_types.extend(strings(batch, 8));
    }
    assert_eq!(ids, vec![ID_A, ID_B, ID_C]);
    assert_eq!(streams, vec!["orders.a"; 3]);
    assert_eq!(
        ats,
        vec![1_790_000_000_001, 1_790_000_000_002, 1_790_000_000_003]
    );
    assert_eq!(segments, vec!["00000001"; 3]);
    assert_eq!(
        header_text,
        vec![r#"{"content-type":"application/json"}"#; 3]
    );
    assert_eq!(values, vec![a.to_vec(), b.to_vec(), c.to_vec()]);
    assert_eq!(encodings, vec!["json"; 3]);
    assert_eq!(content_types, vec!["application/json"; 3]);
    assert_eq!(amounts, vec![5, 6, 7]);
    assert_eq!(
        fields(&file),
        BTreeMap::from([
            ("v_0".to_owned(), "value.amount".to_owned()),
            ("v_1".to_owned(), "header.content-type".to_owned()),
        ])
    );
}

#[test]
fn value_paths_get_the_typed_budget_before_headers() {
    let file = path("budget.parquet");
    let headers: Vec<(String, String)> = (0..70)
        .map(|index| (format!("X-{index:02}"), "v".to_owned()))
        .collect();
    let rows = [Row {
        id: ID_A,
        segment: "00000001",
        stream: "s",
        at_ms: 1,
        headers: &headers,
        value: br#"{"amount":5}"#,
    }];
    let sink = std::fs::File::create(&file).unwrap();
    write(sink, &rows, 1, &BTreeMap::new()).unwrap();
    let fields = fields(&file);
    assert_eq!(fields.len(), 64);
    assert_eq!(fields["v_0"], "value.amount");
    assert!(fields.values().any(|path| path == "header.x-00"));
    assert!(!fields.values().any(|path| path == "header.x-63"));
}

#[test]
fn bodies_stay_exact_and_pick_the_encoding() {
    let file = path("encoding.parquet");
    let none = [];
    let binary = [0xff, 0xfe];
    let json = br#"{"amount":5}"#;
    let rows = [
        Row {
            id: ID_A,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 1,
            headers: &none,
            value: &binary,
        },
        Row {
            id: ID_B,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 2,
            headers: &none,
            value: json,
        },
    ];
    let sink = std::fs::File::create(&file).unwrap();
    write(sink, &rows, 1, &BTreeMap::new()).unwrap();

    let batches = batches(&file);
    assert_eq!(batches.len(), 1);
    assert_eq!(bytes(&batches[0], 5), vec![binary.to_vec(), json.to_vec()]);
    assert_eq!(strings(&batches[0], 6), vec!["base64", "json"]);
}

#[test]
fn metadata_carries_epoch_tombstones_and_stats() {
    let file = path("metadata.parquet");
    let headers = [("Content-Type".to_owned(), "application/json".to_owned())];
    let rows = [
        Row {
            id: ID_A,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 1,
            headers: &headers,
            value: br#"{"amount":5,"customer":{"id":"c1"}}"#,
        },
        Row {
            id: ID_B,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 2,
            headers: &headers,
            value: br#"{"amount":null}"#,
        },
        Row {
            id: ID_C,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 3,
            headers: &headers,
            value: br#"{"other":true}"#,
        },
    ];
    let tombstones = BTreeMap::from([("orders.a".to_owned(), ID_A.to_owned())]);
    let sink = std::fs::File::create(&file).unwrap();
    write(sink, &rows, 42, &tombstones).unwrap();

    let metadata = metadata(&file);
    let kv = metadata
        .file_metadata()
        .key_value_metadata()
        .expect("key value metadata");
    assert_eq!(stat(kv, "format"), "verdandi-parquet-2");
    assert_eq!(stat(kv, "build_epoch"), "42");
    let parsed: BTreeMap<String, String> = serde_json::from_str(stat(kv, "tombstones")).unwrap();
    assert_eq!(parsed, tombstones);
    let stats: Value = serde_json::from_str(stat(kv, "stats")).unwrap();
    assert_eq!(stats["streams"]["orders.a"]["messages"], json!(3));
    assert_eq!(stats["streams"]["orders.a"]["max_id"], json!(ID_C));
    assert_eq!(stats["streams"]["orders.a"]["tombstone"], json!(ID_A));
    assert_eq!(
        stats["streams"]["orders.a"]["leaves"]["value.amount"]["present"],
        json!(1)
    );
    assert_eq!(
        stats["streams"]["orders.a"]["leaves"]["value.amount"]["nulls"],
        json!(1)
    );
    assert_eq!(
        stats["streams"]["orders.a"]["leaves"]["value.customer.id"]["present"],
        json!(1)
    );
    assert_eq!(
        stats["streams"]["orders.a"]["leaves"]["header.content-type"]["present"],
        json!(3)
    );
}

#[test]
fn two_streams_keep_separate_stats() {
    let file = path("two-streams.parquet");
    let none = [];
    let rows = [
        Row {
            id: ID_A,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 1,
            headers: &none,
            value: br#"{"a":1}"#,
        },
        Row {
            id: ID_B,
            segment: "00000001",
            stream: "orders.b",
            at_ms: 2,
            headers: &none,
            value: br#"{"b":"x"}"#,
        },
        Row {
            id: ID_C,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 3,
            headers: &none,
            value: br#"{"a":2}"#,
        },
    ];
    let sink = std::fs::File::create(&file).unwrap();
    let stats = write(sink, &rows, 1, &BTreeMap::new()).unwrap().stats;

    assert_eq!(stats.streams["orders.a"].messages, 2);
    assert_eq!(stats.streams["orders.b"].messages, 1);
    assert_eq!(stats.streams["orders.a"].leaves["value.a"].present, 2);
    assert_eq!(stats.streams["orders.b"].leaves["value.b"].present, 1);
    assert_eq!(
        stats.streams["orders.b"].leaves["value.b"].types,
        vec!["string".to_owned()]
    );
    assert!(!stats.streams["orders.a"].leaves.contains_key("value.b"));
    assert!(!stats.streams["orders.b"].leaves.contains_key("value.a"));

    let metadata = metadata(&file);
    let kv = metadata
        .file_metadata()
        .key_value_metadata()
        .expect("key value metadata");
    let parsed: Value = serde_json::from_str(stat(kv, "stats")).unwrap();
    assert_eq!(parsed["streams"]["orders.a"]["messages"], json!(2));
    assert_eq!(parsed["streams"]["orders.b"]["messages"], json!(1));
    assert_eq!(parsed["streams"]["orders.a"]["max_id"], json!(ID_C));
    assert_eq!(parsed["streams"]["orders.b"]["max_id"], json!(ID_B));
}

#[test]
fn a_stream_without_a_tombstone_reports_null() {
    let file = path("tombstone-null.parquet");
    let none = [];
    let rows = [
        Row {
            id: ID_A,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 1,
            headers: &none,
            value: br#"{"a":1}"#,
        },
        Row {
            id: ID_B,
            segment: "00000001",
            stream: "orders.b",
            at_ms: 2,
            headers: &none,
            value: br#"{"b":1}"#,
        },
        Row {
            id: ID_C,
            segment: "00000001",
            stream: "orders.b",
            at_ms: 3,
            headers: &none,
            value: br#"{"b":2}"#,
        },
    ];
    let tombstones = BTreeMap::from([("orders.a".to_owned(), ID_A.to_owned())]);
    let sink = std::fs::File::create(&file).unwrap();
    write(sink, &rows, 1, &tombstones).unwrap();

    let metadata = metadata(&file);
    let kv = metadata
        .file_metadata()
        .key_value_metadata()
        .expect("key value metadata");
    let parsed: Value = serde_json::from_str(stat(kv, "stats")).unwrap();
    assert_eq!(parsed["streams"]["orders.a"]["tombstone"], json!(ID_A));
    assert_eq!(parsed["streams"]["orders.a"]["max_id"], json!(ID_A));
    assert_eq!(parsed["streams"]["orders.b"]["tombstone"], Value::Null);
    assert_eq!(parsed["streams"]["orders.b"]["max_id"], json!(ID_C));
}

#[test]
fn a_mixed_type_path_lists_both_types_in_order() {
    let file = path("mixed.parquet");
    let none = [];
    let rows = [
        Row {
            id: ID_A,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 1,
            headers: &none,
            value: br#"{"p":5}"#,
        },
        Row {
            id: ID_B,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 2,
            headers: &none,
            value: br#"{"p":"x"}"#,
        },
        Row {
            id: ID_C,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 3,
            headers: &none,
            value: br#"{"p":null}"#,
        },
    ];
    let sink = std::fs::File::create(&file).unwrap();
    let stats = write(sink, &rows, 1, &BTreeMap::new()).unwrap().stats;

    let leaf = &stats.streams["orders.a"].leaves["value.p"];
    assert_eq!(leaf.present, 2);
    assert_eq!(leaf.nulls, 1);
    assert_eq!(leaf.types, vec!["number".to_owned(), "string".to_owned()]);
}

#[test]
fn typed_columns_carry_exact_values() {
    let file = path("typed.parquet");
    let none = [];
    let a = br#"{"amount":1,"name":"a","flag":true}"#;
    let b = br#"{"amount":2,"name":"b","flag":false}"#;
    let c = br#"{"amount":null}"#;
    let rows = [
        Row {
            id: ID_A,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 1,
            headers: &none,
            value: a,
        },
        Row {
            id: ID_B,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 2,
            headers: &none,
            value: b,
        },
        Row {
            id: ID_C,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 3,
            headers: &none,
            value: c,
        },
    ];
    let sink = std::fs::File::create(&file).unwrap();
    write(sink, &rows, 1, &BTreeMap::new()).unwrap();

    let batch = &batches(&file)[0];
    assert_eq!(batch.num_columns(), 10);
    assert_eq!(optional_numbers(batch, 7), vec![Some(1), Some(2), None]);
    assert_eq!(
        optional_bools(batch, 8),
        vec![Some(true), Some(false), None]
    );
    assert_eq!(
        optional_strings(batch, 9),
        vec![Some("a".to_owned()), Some("b".to_owned()), None]
    );
    assert_eq!(bytes(batch, 5), vec![a.to_vec(), b.to_vec(), c.to_vec()]);
    assert_eq!(
        fields(&file),
        BTreeMap::from([
            ("v_0".to_owned(), "value.amount".to_owned()),
            ("v_1".to_owned(), "value.flag".to_owned()),
            ("v_2".to_owned(), "value.name".to_owned()),
        ])
    );
}

#[test]
fn kinds_name_the_arrow_type_of_each_typed_column() {
    let file = path("kinds.parquet");
    let none = [];
    let rows = [Row {
        id: ID_A,
        segment: "00000001",
        stream: "orders.a",
        at_ms: 1,
        headers: &none,
        value: br#"{"n":1,"x":1.5,"s":"a","b":true}"#,
    }];
    let sink = std::fs::File::create(&file).unwrap();
    write(sink, &rows, 1, &BTreeMap::new()).unwrap();

    assert_eq!(
        kinds(&file),
        BTreeMap::from([
            ("v_0".to_owned(), "bool".to_owned()),
            ("v_1".to_owned(), "int64".to_owned()),
            ("v_2".to_owned(), "utf8".to_owned()),
            ("v_3".to_owned(), "float64".to_owned()),
        ])
    );
}

#[test]
fn a_mixed_kind_path_is_not_typed() {
    let file = path("mixed-kind.parquet");
    let none = [];
    let rows = [
        Row {
            id: ID_A,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 1,
            headers: &none,
            value: br#"{"p":5}"#,
        },
        Row {
            id: ID_B,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 2,
            headers: &none,
            value: br#"{"p":"x"}"#,
        },
    ];
    let sink = std::fs::File::create(&file).unwrap();
    write(sink, &rows, 1, &BTreeMap::new()).unwrap();

    assert!(fields(&file).is_empty());
    assert_eq!(batches(&file)[0].num_columns(), 7);
}

#[test]
fn a_large_u64_is_not_typed() {
    let file = path("large-u64.parquet");
    let none = [];
    let rows = [Row {
        id: ID_A,
        segment: "00000001",
        stream: "orders.a",
        at_ms: 1,
        headers: &none,
        value: br#"{"n":9223372036854775808}"#,
    }];
    let sink = std::fs::File::create(&file).unwrap();
    write(sink, &rows, 1, &BTreeMap::new()).unwrap();

    assert!(fields(&file).is_empty());
    assert_eq!(batches(&file)[0].num_columns(), 7);
}

#[test]
fn an_exact_float_path_is_float64() {
    let file = path("float.parquet");
    let none = [];
    let rows = [
        Row {
            id: ID_A,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 1,
            headers: &none,
            value: br#"{"x":1}"#,
        },
        Row {
            id: ID_B,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 2,
            headers: &none,
            value: br#"{"x":2.5}"#,
        },
    ];
    let sink = std::fs::File::create(&file).unwrap();
    write(sink, &rows, 1, &BTreeMap::new()).unwrap();

    let batch = &batches(&file)[0];
    assert_eq!(optional_floats(batch, 7), vec![Some(1.0), Some(2.5)]);
    assert_eq!(
        fields(&file),
        BTreeMap::from([("v_0".to_owned(), "value.x".to_owned())])
    );
}

#[test]
fn an_inexact_float_path_is_not_typed() {
    let file = path("inexact.parquet");
    let none = [];
    let rows = [
        Row {
            id: ID_A,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 1,
            headers: &none,
            value: br#"{"x":1.5}"#,
        },
        Row {
            id: ID_B,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 2,
            headers: &none,
            value: br#"{"x":9007199254740993}"#,
        },
    ];
    let sink = std::fs::File::create(&file).unwrap();
    write(sink, &rows, 1, &BTreeMap::new()).unwrap();

    assert!(fields(&file).is_empty());
    assert_eq!(batches(&file)[0].num_columns(), 7);
}
