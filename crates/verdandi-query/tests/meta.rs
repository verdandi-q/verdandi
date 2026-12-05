use std::collections::BTreeMap;
use std::io;

use verdandi_query::meta::{Source, parse, read};
use verdandi_query::writer::{Row, write};

const ID_A: &str = "000000000001-0000000000000001-0001";
const ID_B: &str = "000000000001-0000000000000002-0002";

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

fn sample() -> Vec<u8> {
    let none = [];
    let rows = [
        Row {
            id: ID_A,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 1,
            headers: &none,
            value: br#"{"amount":5}"#,
        },
        Row {
            id: ID_B,
            segment: "00000001",
            stream: "orders.a",
            at_ms: 2,
            headers: &none,
            value: br#"{"amount":6}"#,
        },
    ];
    let tombstones = BTreeMap::from([("orders.a".to_owned(), ID_A.to_owned())]);
    let mut bytes = Vec::new();
    write(&mut bytes, &rows, 7, &tombstones).unwrap();
    bytes
}

#[test]
fn reads_format_epoch_tombstones_and_stats_from_the_footer() {
    let bytes = sample();
    let meta = read(source(&bytes)).unwrap();

    assert_eq!(meta.format, "verdandi-parquet-2");
    assert_eq!(meta.epoch, 7);
    assert_eq!(
        meta.tombstones,
        BTreeMap::from([("orders.a".to_owned(), ID_A.to_owned())])
    );
    let stream = &meta.stats.streams["orders.a"];
    assert_eq!(stream.messages, 2);
    assert_eq!(stream.max_id.as_deref(), Some(ID_B));
    assert_eq!(
        stream.leaves["value.amount"].types,
        vec!["number".to_owned()]
    );
}

#[test]
fn kinds_round_trip_and_are_optional() {
    let bytes = sample();
    let meta = read(source(&bytes)).unwrap();
    assert_eq!(
        meta.kinds,
        BTreeMap::from([("v_0".to_owned(), "int64".to_owned())])
    );

    let ok = vec![
        ("format".to_owned(), Some("verdandi-parquet-1".to_owned())),
        ("build_epoch".to_owned(), Some("1".to_owned())),
        ("tombstones".to_owned(), Some("{}".to_owned())),
        ("stats".to_owned(), Some(r#"{"streams":{}}"#.to_owned())),
    ];
    assert!(parse(&ok).unwrap().kinds.is_empty());

    let mut bad_json = ok.clone();
    bad_json.push(("kinds".to_owned(), Some("{".to_owned())));
    assert!(parse(&bad_json).is_err());

    let mut unknown = ok;
    unknown.push(("kinds".to_owned(), Some(r#"{"v_0":"int32"}"#.to_owned())));
    assert!(parse(&unknown).is_err());
}

#[test]
fn fields_round_trip_and_are_optional() {
    let bytes = sample();
    let meta = read(source(&bytes)).unwrap();
    assert_eq!(
        meta.fields,
        BTreeMap::from([("v_0".to_owned(), "value.amount".to_owned())])
    );

    let ok = vec![
        ("format".to_owned(), Some("verdandi-parquet-1".to_owned())),
        ("build_epoch".to_owned(), Some("1".to_owned())),
        ("tombstones".to_owned(), Some("{}".to_owned())),
        ("stats".to_owned(), Some(r#"{"streams":{}}"#.to_owned())),
    ];
    assert!(parse(&ok).unwrap().fields.is_empty());

    let mut bad_json = ok;
    bad_json.push(("fields".to_owned(), Some("{".to_owned())));
    assert!(parse(&bad_json).is_err());
}

#[test]
fn a_truncated_file_is_an_error() {
    let mut bytes = sample();
    bytes.truncate(bytes.len() - 4);
    assert!(read(source(&bytes)).is_err());
}

#[test]
fn an_unknown_format_is_an_error() {
    let meta = vec![
        ("format".to_owned(), Some("verdandi-parquet-9".to_owned())),
        ("build_epoch".to_owned(), Some("1".to_owned())),
        ("tombstones".to_owned(), Some("{}".to_owned())),
        ("stats".to_owned(), Some(r#"{"streams":{}}"#.to_owned())),
    ];
    assert!(parse(&meta).is_err());
}

#[test]
fn a_missing_key_is_an_error() {
    let meta = vec![
        ("format".to_owned(), Some("verdandi-parquet-1".to_owned())),
        ("build_epoch".to_owned(), Some("1".to_owned())),
        ("stats".to_owned(), Some(r#"{"streams":{}}"#.to_owned())),
    ];
    assert!(parse(&meta).is_err());

    let ok = vec![
        ("format".to_owned(), Some("verdandi-parquet-1".to_owned())),
        ("build_epoch".to_owned(), Some("1".to_owned())),
        ("tombstones".to_owned(), Some("{}".to_owned())),
        ("stats".to_owned(), Some(r#"{"streams":{}}"#.to_owned())),
    ];
    let meta = parse(&ok).unwrap();
    assert_eq!(meta.format, "verdandi-parquet-1");
    assert_eq!(meta.epoch, 1);
}
