#![cfg(feature = "duckdb")]

use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use verdandi_query::agg::{
    ColumnKind, FieldMap, Out, Plan, Window, parse_aggs, parse_group, select,
};
use verdandi_query::engine::{Engine, QueryError};
use verdandi_query::meta::{FileMeta, Source, read};
use verdandi_query::writer::{Row, write};

const ID_A: &str = "000000000001-0000000000000001-0001";
const ID_B: &str = "000000000001-0000000000000002-0002";
const ID_C: &str = "000000000001-0000000000000003-0003";
const ID_D: &str = "000000000001-0000000000000004-0004";
const ID_E: &str = "000000000001-0000000000000005-0005";

fn path(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(name);
    let _ = std::fs::remove_file(&path);
    path
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(future)
}

fn source(bytes: &[u8]) -> Source<'_> {
    Source {
        len: bytes.len() as u64,
        read: Box::new(|start, buffer| {
            let start = start as usize;
            let end = start + buffer.len();
            if end > bytes.len() {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "short read"));
            }
            buffer.copy_from_slice(&bytes[start..end]);
            Ok(())
        }),
    }
}

fn fields(file: &Path) -> BTreeMap<String, String> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(file).unwrap()).unwrap();
    let metadata = builder.metadata();
    let kv = metadata
        .file_metadata()
        .key_value_metadata()
        .expect("key value metadata");
    let text = kv
        .iter()
        .find(|pair| pair.key == "fields")
        .and_then(|pair| pair.value.as_deref())
        .expect("fields");
    serde_json::from_str(text).unwrap()
}

fn field_map(file: &Path, meta: &FileMeta) -> FieldMap {
    let mut map = FieldMap::new();
    for (column, path) in fields(file) {
        let kind = meta.kinds.get(&column).expect("kind");
        map.insert(&path, &column, ColumnKind::parse(kind).unwrap());
    }
    map
}

fn real_file(name: &str) -> (PathBuf, FileMeta) {
    let file = path(name);
    let none = [];
    let rows = [
        Row {
            id: ID_A,
            segment: "00000001",
            stream: "s",
            at_ms: 1,
            headers: &none,
            value: br#"{"n":1,"name":"a"}"#,
        },
        Row {
            id: ID_B,
            segment: "00000001",
            stream: "s",
            at_ms: 2,
            headers: &none,
            value: br#"{"n":2,"name":"a"}"#,
        },
        Row {
            id: ID_C,
            segment: "00000001",
            stream: "s",
            at_ms: 3,
            headers: &none,
            value: br#"{"n":3,"name":"b"}"#,
        },
        Row {
            id: ID_D,
            segment: "00000001",
            stream: "s",
            at_ms: 4,
            headers: &none,
            value: br#"{"n":4,"name":"b"}"#,
        },
        Row {
            id: ID_E,
            segment: "00000001",
            stream: "s",
            at_ms: 5,
            headers: &none,
            value: br#"{"n":5,"name":"b"}"#,
        },
    ];
    let sink = File::create(&file).unwrap();
    write(sink, &rows, 1, &BTreeMap::new()).unwrap();
    let bytes = std::fs::read(&file).unwrap();
    let meta = read(source(&bytes)).unwrap();
    (file, meta)
}

fn window<'a>(file: &'a str, as_of: &'a str) -> Window<'a> {
    Window {
        file,
        stream: "s",
        segment: "00000001",
        since_ms: 1,
        until_ms: 5,
        as_of,
        filter: None,
    }
}

fn scratch(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn long() -> Plan {
    Plan {
        sql: "SELECT sum(i) FROM range(0, 3000000000) AS t(i)".to_owned(),
        params: Vec::new(),
    }
}

#[test]
fn a_real_file_aggregates_exactly() {
    let (file, meta) = real_file("engine-exact.parquet");
    let engine = Engine::open(&scratch("engine-exact")).unwrap();
    let map = field_map(&file, &meta);
    let file_text = file.to_str().unwrap().to_owned();
    let aggs = parse_aggs("count, sum(value.n), min(value.n), max(value.n), avg(value.n)").unwrap();
    block_on(async {
        let plan = select(&aggs, None, &window(&file_text, ID_E), &map).unwrap();
        let rows = engine.run(plan, Duration::from_secs(4)).await.unwrap();
        assert_eq!(
            rows,
            vec![vec![
                Out::Int(5),
                Out::Big(15),
                Out::Int(1),
                Out::Int(5),
                Out::Big(15),
                Out::Int(5),
            ]]
        );

        let group = parse_group("value.name").unwrap();
        let aggs = parse_aggs("count").unwrap();
        let plan = select(&aggs, Some(&group), &window(&file_text, ID_E), &map).unwrap();
        let rows = engine.run(plan, Duration::from_secs(4)).await.unwrap();
        let mut buckets: Vec<(String, i64)> = rows
            .iter()
            .map(|row| match (&row[0], &row[1]) {
                (Out::Text(name), Out::Int(count)) => (name.clone(), *count),
                other => panic!("{other:?}"),
            })
            .collect();
        buckets.sort();
        assert_eq!(buckets, vec![("a".to_owned(), 2), ("b".to_owned(), 3)]);

        let filter = verdandi_core::filter::Filter::parse("value.n > 2").unwrap();
        let expression = filter.expr();
        let aggs = parse_aggs("count").unwrap();
        let mut filtered = window(&file_text, ID_E);
        filtered.filter = Some(&expression);
        let plan = select(&aggs, None, &filtered, &map).unwrap();
        let rows = engine.run(plan, Duration::from_secs(4)).await.unwrap();
        assert_eq!(rows, vec![vec![Out::Int(3)]]);

        let aggs = parse_aggs("count, sum(value.n)").unwrap();
        let plan = select(&aggs, None, &window(&file_text, ID_C), &map).unwrap();
        let rows = engine.run(plan, Duration::from_secs(4)).await.unwrap();
        assert_eq!(rows, vec![vec![Out::Int(3), Out::Big(6)]]);
    });
}

#[test]
fn a_long_query_times_out_and_the_engine_recovers() {
    let (file, meta) = real_file("engine-timeout.parquet");
    let engine = Engine::open(&scratch("engine-timeout")).unwrap();
    let map = field_map(&file, &meta);
    let file_text = file.to_str().unwrap().to_owned();
    let aggs = parse_aggs("count").unwrap();
    block_on(async {
        assert_eq!(
            engine.run(long(), Duration::from_millis(200)).await,
            Err(QueryError::Timeout)
        );
        let plan = select(&aggs, None, &window(&file_text, ID_E), &map).unwrap();
        let rows = engine.run(plan, Duration::from_secs(4)).await.unwrap();
        assert_eq!(rows, vec![vec![Out::Int(5)]]);
    });
}

#[test]
fn a_second_query_is_busy() {
    let (file, meta) = real_file("engine-busy.parquet");
    let engine = Arc::new(Engine::open(&scratch("engine-busy")).unwrap());
    let map = field_map(&file, &meta);
    let file_text = file.to_str().unwrap().to_owned();
    let aggs = parse_aggs("count").unwrap();
    block_on(async {
        let first_engine = Arc::clone(&engine);
        let first =
            tokio::spawn(async move { first_engine.run(long(), Duration::from_secs(2)).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let plan = select(&aggs, None, &window(&file_text, ID_E), &map).unwrap();
        let second = engine.run(plan, Duration::from_millis(200)).await;
        assert_eq!(second, Err(QueryError::Busy));
        assert_eq!(first.await.unwrap(), Err(QueryError::Timeout));
    });
}
