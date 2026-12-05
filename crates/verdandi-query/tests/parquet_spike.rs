#![cfg(feature = "duckdb")]

use std::error::Error;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use duckdb::Connection;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;

const ROWS: u64 = 1_000_000;
const BATCH_ROWS: u64 = 50_000;
const SEED: u64 = 0x5EED_CAFE_F00D_0001;
const BASE_MS: u64 = 1_790_000_000_000;
const NOTE_BYTES: usize = 900;
const FILL_BYTES: usize = 1024;
const HEADERS: &str = r#"{"content-type":"application/json"}"#;
const AMOUNT_A: &str = "CAST(json_extract_string(value, '$.amount') AS BIGINT)";
const CATEGORY_A: &str = "json_extract_string(value, '$.category')";
const TOTAL_A: &str = "CAST(json_extract_string(value, '$.total') AS DOUBLE)";
const AMOUNT_B: &str = "v_0";
const CATEGORY_B: &str = "v_1";
const TOTAL_B: &str = "v_2";

struct SplitMix(u64);

impl SplitMix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

struct ShapeResult {
    count: i64,
    sum: i128,
    groups: Vec<(String, f64)>,
    p95: f64,
    medians: [f64; 4],
}

fn measure<T>(f: impl FnOnce() -> Result<T, Box<dyn Error>>) -> Result<(T, f64), Box<dyn Error>> {
    let started = Instant::now();
    let value = f()?;
    Ok((value, started.elapsed().as_secs_f64() * 1000.0))
}

fn median(mut runs: Vec<f64>) -> f64 {
    runs.sort_by(|a, b| a.total_cmp(b));
    runs[runs.len() / 2]
}

fn row_ms(i: u64) -> u64 {
    if i % 8 == 5 {
        BASE_MS + i - 1
    } else {
        BASE_MS + i
    }
}

fn hex_fill() -> String {
    let mut rng = SplitMix(SEED.wrapping_add(0xABCD_1234));
    let mut fill = String::with_capacity(FILL_BYTES);
    while fill.len() < FILL_BYTES {
        fill.push_str(&format!("{:016x}", rng.next()));
    }
    fill
}

fn make_note(i: u64, fill: &[u8]) -> String {
    let mut note = format!("{i:08x}");
    let off = i as usize * 37;
    let mut j = 0;
    while note.len() < NOTE_BYTES {
        note.push(fill[(off + j) % FILL_BYTES] as char);
        j += 1;
    }
    note
}

fn schema_for(typed: bool) -> SchemaRef {
    let mut fields = vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("stream", DataType::Utf8, false),
        Field::new("at", DataType::UInt64, false),
        Field::new("segment", DataType::UInt64, false),
        Field::new("headers", DataType::Utf8, false),
        Field::new("value", DataType::Utf8, false),
        Field::new("encoding", DataType::Utf8, false),
    ];
    if typed {
        fields.push(Field::new("v_0", DataType::Int64, false));
        fields.push(Field::new("v_1", DataType::Utf8, false));
        fields.push(Field::new("v_2", DataType::Float64, false));
    }
    Arc::new(Schema::new(fields))
}

fn make_batch(
    typed: bool,
    first: u64,
    fill: &[u8],
    rng: &mut SplitMix,
) -> Result<RecordBatch, Box<dyn Error>> {
    let n = BATCH_ROWS as usize;
    let mut ids = Vec::with_capacity(n);
    let mut streams = Vec::with_capacity(n);
    let mut ats = Vec::with_capacity(n);
    let mut segments = Vec::with_capacity(n);
    let mut values = Vec::with_capacity(n);
    let mut v0 = Vec::with_capacity(n);
    let mut v1 = Vec::with_capacity(n);
    let mut v2 = Vec::with_capacity(n);
    for k in 0..BATCH_ROWS {
        let i = first + k;
        let ms = row_ms(i);
        let x0 = rng.next();
        let x1 = rng.next();
        let x2 = rng.next();
        let x3 = rng.next();
        let amount = (x0 % 200_000) as i64;
        let category = x1 % 16;
        let total = (x2 % 400_000) as f64 / 2.0;
        let crc = x3 & 0xffff;
        let note = make_note(i, fill);
        ids.push(format!("{ms:012x}-{i:016x}-{crc:04x}"));
        streams.push(format!("orders.{}", i % 16));
        ats.push(ms);
        segments.push((i ^ (i >> 4)) % 16);
        values.push(format!(
            "{{\"amount\":{amount},\"category\":\"c{category}\",\"total\":{total},\"note\":\"{note}\"}}"
        ));
        v0.push(amount);
        v1.push(format!("c{category}"));
        v2.push(total);
    }
    let mut cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(ids)) as ArrayRef,
        Arc::new(StringArray::from(streams)),
        Arc::new(UInt64Array::from(ats)),
        Arc::new(UInt64Array::from(segments)),
        Arc::new(StringArray::from(vec![HEADERS; n])),
        Arc::new(StringArray::from(values)),
        Arc::new(StringArray::from(vec!["json"; n])),
    ];
    if typed {
        cols.push(Arc::new(Int64Array::from(v0)));
        cols.push(Arc::new(StringArray::from(v1)));
        cols.push(Arc::new(Float64Array::from(v2)));
    }
    Ok(RecordBatch::try_new(schema_for(typed), cols)?)
}

fn write_shape(typed: bool) -> Result<(u64, f64), Box<dyn Error>> {
    let started = Instant::now();
    let name = if typed { "b" } else { "a" };
    let path = PathBuf::from(format!("target/m5spike/{name}.parquet"));
    let props = if typed {
        Some(
            WriterProperties::builder()
                .set_key_value_metadata(Some(vec![
                    KeyValue::new("v_0".to_string(), "value.amount".to_string()),
                    KeyValue::new("v_1".to_string(), "value.category".to_string()),
                    KeyValue::new("v_2".to_string(), "value.total".to_string()),
                ]))
                .build(),
        )
    } else {
        None
    };
    let file = File::create(&path)?;
    let mut writer = ArrowWriter::try_new(file, schema_for(typed), props)?;
    let mut rng = SplitMix(SEED);
    let fill = hex_fill();
    let mut first = 0;
    while first < ROWS {
        let batch = make_batch(typed, first, fill.as_bytes(), &mut rng)?;
        writer.write(&batch)?;
        first += BATCH_ROWS;
    }
    writer.close()?;
    let seconds = started.elapsed().as_secs_f64();
    let bytes = fs::metadata(&path)?.len();
    Ok((bytes, seconds))
}

fn free_bytes(path: &Path) -> Result<u64, Box<dyn Error>> {
    let output = Command::new("df").arg("-P").arg("-B1").arg(path).output()?;
    let text = String::from_utf8_lossy(&output.stdout);
    let line = text.lines().last().ok_or("df printed no lines")?;
    let column = line.split_whitespace().nth(3).ok_or("df row too short")?;
    Ok(column.parse::<u64>()?)
}

fn check_field_map(path: &Path) -> Result<(), Box<dyn Error>> {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let reader = SerializedFileReader::new(File::open(path)?)?;
    let kv = reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .ok_or("no key value metadata")?;
    for (key, value) in [
        ("v_0", "value.amount"),
        ("v_1", "value.category"),
        ("v_2", "value.total"),
    ] {
        assert!(
            kv.iter()
                .any(|pair| pair.key == key && pair.value.as_deref() == Some(value)),
            "field map pair {key} missing"
        );
    }
    Ok(())
}

fn run_scalar<T>(conn: &Connection, sql: &str) -> Result<(T, f64), Box<dyn Error>>
where
    T: duckdb::types::FromSql,
{
    measure(|| Ok(conn.query_row::<T, _, _>(sql, [], |row| row.get(0))?))
}

type Groups = (Vec<(String, f64)>, f64);

fn run_group(conn: &Connection, sql: &str) -> Result<Groups, Box<dyn Error>> {
    measure(|| {
        let mut stmt = conn.prepare(sql)?;
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push((row.get::<_, String>(0)?, row.get::<_, f64>(1)?));
        }
        Ok(out)
    })
}

fn run_shape(
    conn: &Connection,
    view: &str,
    amount: &str,
    category: &str,
    total: &str,
) -> Result<ShapeResult, Box<dyn Error>> {
    let count_sql = format!("SELECT count(*) FROM {view}");
    let sum_sql = format!("SELECT sum({amount}) FROM {view}");
    let group_sql = format!(
        "SELECT {category} AS category, sum({total}) AS t FROM {view} GROUP BY {category} ORDER BY {category}"
    );
    let p95_sql = format!("SELECT approx_quantile({amount}, 0.95) FROM {view}");
    let mut count_ms = Vec::new();
    let mut count = 0i64;
    let mut sum_ms = Vec::new();
    let mut sum = 0i128;
    let mut group_ms = Vec::new();
    let mut groups = Vec::new();
    let mut p95_ms = Vec::new();
    let mut p95 = 0f64;
    for _ in 0..3 {
        let (value, ms) = run_scalar::<i64>(conn, &count_sql)?;
        count = value;
        count_ms.push(ms);
        let (value, ms) = run_scalar::<i128>(conn, &sum_sql)?;
        sum = value;
        sum_ms.push(ms);
        let (value, ms) = run_group(conn, &group_sql)?;
        groups = value;
        group_ms.push(ms);
        let (value, ms) = run_scalar::<f64>(conn, &p95_sql)?;
        p95 = value;
        p95_ms.push(ms);
    }
    Ok(ShapeResult {
        count,
        sum,
        groups,
        p95,
        medians: [
            median(count_ms),
            median(sum_ms),
            median(group_ms),
            median(p95_ms),
        ],
    })
}

fn show(name: &str, bytes: u64, build: f64, result: &ShapeResult) {
    println!(
        "{name} {bytes:>10} {build:>8.2} {m0:>9.1} {m1:>9.1} {m2:>9.1} {m3:>9.1}",
        m0 = result.medians[0],
        m1 = result.medians[1],
        m2 = result.medians[2],
        m3 = result.medians[3],
    );
}

#[test]
#[ignore]
fn parquet_volume_spike() -> Result<(), Box<dyn Error>> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    std::env::set_current_dir(root.canonicalize()?)?;
    fs::create_dir_all("target/m5spike")?;
    for name in ["a.parquet", "b.parquet"] {
        let _ = fs::remove_file(Path::new("target/m5spike").join(name));
    }
    let _ = fs::remove_dir_all("target/m5spike/duck");
    fs::create_dir_all("target/m5spike/duck")?;
    let cores = std::thread::available_parallelism()?.get();
    let free = free_bytes(Path::new("target/m5spike"))?;
    println!("cores {cores} free-disk-gb {:.1}", free as f64 / 1e9);

    let (a_bytes, a_build) = write_shape(false)?;
    let (b_bytes, b_build) = write_shape(true)?;
    check_field_map(Path::new("target/m5spike/b.parquet"))?;

    let conn = Connection::open_in_memory()?;
    conn.execute_batch(
        "SET threads=2;
         SET memory_limit='2GB';
         SET temp_directory='target/m5spike/duck';",
    )?;
    conn.execute_batch(
        "CREATE VIEW a AS SELECT * FROM read_parquet('target/m5spike/a.parquet');
         CREATE VIEW b AS SELECT * FROM read_parquet('target/m5spike/b.parquet');",
    )?;
    let a = run_shape(&conn, "a", AMOUNT_A, CATEGORY_A, TOTAL_A)?;
    let b = run_shape(&conn, "b", AMOUNT_B, CATEGORY_B, TOTAL_B)?;

    println!("shape       bytes  build_s  count_ms   sum_ms  group_ms    p95_ms");
    show("A", a_bytes, a_build, &a);
    show("B", b_bytes, b_build, &b);
    println!(
        "answers count={} sum={} p95_a={:.4} p95_b={:.4}",
        a.count, a.sum, a.p95, b.p95
    );

    assert_eq!(a.count, b.count, "count differs");
    assert_eq!(a.sum, b.sum, "sum differs");
    assert_eq!(a.groups, b.groups, "group by differs");
    Ok(())
}
