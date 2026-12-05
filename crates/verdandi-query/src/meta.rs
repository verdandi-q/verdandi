use std::collections::BTreeMap;
use std::io::{self, Read};
use std::sync::Arc;

use bytes::Bytes;
use parquet::errors::{ParquetError, Result};
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::reader::{ChunkReader, Length};

use crate::agg::ColumnKind;
use crate::writer::Stats;

const FORMATS: [&str; 2] = ["verdandi-parquet-1", "verdandi-parquet-2"];

pub struct Source<'a> {
    pub len: u64,
    #[allow(clippy::type_complexity)]
    pub read: Box<dyn Fn(u64, &mut [u8]) -> io::Result<()> + Send + Sync + 'a>,
}

pub struct FileMeta {
    pub format: String,
    pub epoch: u64,
    pub tombstones: BTreeMap<String, String>,
    pub stats: Stats,
    pub fields: BTreeMap<String, String>,
    pub kinds: BTreeMap<String, String>,
}

pub fn read(source: Source<'_>) -> Result<FileMeta> {
    let reader = Reader {
        source: Arc::new(source),
    };
    let metadata = ParquetMetaDataReader::new().parse_and_finish(&reader)?;
    let kv = metadata
        .file_metadata()
        .key_value_metadata()
        .ok_or_else(|| ParquetError::General("missing metadata".to_owned()))?;
    let pairs: Vec<(String, Option<String>)> = kv
        .iter()
        .map(|pair| (pair.key.clone(), pair.value.clone()))
        .collect();
    parse(&pairs)
}

pub fn parse(meta: &[(String, Option<String>)]) -> Result<FileMeta> {
    let format = field(meta, "format")?;
    if !FORMATS.contains(&format.as_str()) {
        return Err(ParquetError::General(format!("unknown format {format}")));
    }
    let epoch = field(meta, "build_epoch")?
        .parse::<u64>()
        .map_err(|error| ParquetError::General(format!("build_epoch: {error}")))?;
    let tombstones = serde_json::from_str(&field(meta, "tombstones")?).map_err(json_error)?;
    let stats = serde_json::from_str(&field(meta, "stats")?).map_err(json_error)?;
    let fields = fields(meta)?;
    let kinds = kinds(meta)?;
    Ok(FileMeta {
        format,
        epoch,
        tombstones,
        stats,
        fields,
        kinds,
    })
}

fn fields(meta: &[(String, Option<String>)]) -> Result<BTreeMap<String, String>> {
    let Some(text) = optional(meta, "fields") else {
        return Ok(BTreeMap::new());
    };
    serde_json::from_str(&text).map_err(json_error)
}

fn kinds(meta: &[(String, Option<String>)]) -> Result<BTreeMap<String, String>> {
    let Some(text) = optional(meta, "kinds") else {
        return Ok(BTreeMap::new());
    };
    let kinds: BTreeMap<String, String> = serde_json::from_str(&text).map_err(json_error)?;
    for kind in kinds.values() {
        if ColumnKind::parse(kind).is_none() {
            return Err(ParquetError::General(format!("unknown kind {kind}")));
        }
    }
    Ok(kinds)
}

fn field(meta: &[(String, Option<String>)], key: &str) -> Result<String> {
    optional(meta, key).ok_or_else(|| ParquetError::General(format!("missing metadata {key}")))
}

fn optional(meta: &[(String, Option<String>)], key: &str) -> Option<String> {
    meta.iter()
        .rev()
        .find(|(name, _)| name == key)
        .and_then(|(_, value)| value.clone())
}

fn json_error(error: serde_json::Error) -> ParquetError {
    ParquetError::General(error.to_string())
}

struct Reader<'a> {
    source: Arc<Source<'a>>,
}

impl Length for Reader<'_> {
    fn len(&self) -> u64 {
        self.source.len
    }
}

impl<'a> ChunkReader for Reader<'a> {
    type T = Tail<'a>;

    fn get_read(&self, start: u64) -> Result<Self::T> {
        Ok(Tail {
            source: Arc::clone(&self.source),
            position: start,
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> Result<Bytes> {
        let mut buffer = vec![0; length];
        (self.source.read)(start, &mut buffer)?;
        Ok(Bytes::from(buffer))
    }
}

struct Tail<'a> {
    source: Arc<Source<'a>>,
    position: u64,
}

impl Read for Tail<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let remaining = self.source.len.saturating_sub(self.position);
        if buf.is_empty() || remaining == 0 {
            return Ok(0);
        }
        let want = buf.len().min(remaining as usize);
        (self.source.read)(self.position, &mut buf[..want])?;
        self.position += want as u64;
        Ok(want)
    }
}
