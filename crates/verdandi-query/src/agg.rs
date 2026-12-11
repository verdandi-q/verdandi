use std::collections::{BTreeMap, BTreeSet};

use tdigest::{Centroid, TDigest};
use verdandi_core::filter::{Expr, Lit, Op};

const COMPRESSION: usize = 1000;
const MAX_FIELD_BYTES: usize = 2000;
const MAX_FIELD_SEGMENTS: usize = 16;
const MAX_AGGS: usize = 16;
const MAX_PERCENTILES: usize = 8;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field {
    segments: Vec<String>,
}

impl Field {
    pub fn parse(text: &str) -> Result<Field, AggError> {
        let text = text.trim();
        if text.is_empty() || text.len() > MAX_FIELD_BYTES {
            return Err(AggError::BadField(text.to_owned()));
        }
        let mut segments = Vec::new();
        for part in text.split('.') {
            if part.is_empty() || !part.bytes().all(is_name_byte) {
                return Err(AggError::BadField(text.to_owned()));
            }
            segments.push(part.to_owned());
        }
        if segments.len() > MAX_FIELD_SEGMENTS {
            return Err(AggError::BadField(text.to_owned()));
        }
        if !rooted(&mut segments) {
            return Err(AggError::ForbiddenField(text.to_owned()));
        }
        Ok(Field { segments })
    }

    pub fn key(&self) -> String {
        self.segments.join(".")
    }

    pub fn segments(&self) -> &[String] {
        &self.segments
    }

    fn from_path(path: &[String]) -> Result<Field, AggError> {
        let text = path.join(".");
        if path.is_empty() {
            return Err(AggError::BadField(text));
        }
        for part in path {
            if part.is_empty() || !part.bytes().all(is_name_byte) {
                return Err(AggError::BadField(text));
            }
        }
        let mut segments = path.to_vec();
        if !rooted(&mut segments) {
            return Err(AggError::ForbiddenField(text));
        }
        Ok(Field { segments })
    }

    fn is_header(&self) -> bool {
        self.segments[0] == "header"
    }

    fn json_path(&self) -> String {
        let mut path = String::from("$");
        for segment in &self.segments[1..] {
            path.push('.');
            path.push_str(segment);
        }
        path
    }
}

fn is_name_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-'
}

fn rooted(segments: &mut [String]) -> bool {
    if segments[0] == "value" {
        return true;
    }
    if segments[0].eq_ignore_ascii_case("header") {
        for segment in segments.iter_mut() {
            segment.make_ascii_lowercase();
        }
        return true;
    }
    false
}

#[derive(Clone, Debug, PartialEq)]
pub enum Agg {
    Count,
    CountField(Field),
    Sum(Field),
    Min(Field),
    Max(Field),
    Avg(Field),
    Percentile(Field, f64),
}

impl Agg {
    pub fn key(&self) -> String {
        match self {
            Agg::Count => "count".to_owned(),
            Agg::CountField(field) => format!("count({})", field.key()),
            Agg::Sum(field) => format!("sum({})", field.key()),
            Agg::Min(field) => format!("min({})", field.key()),
            Agg::Max(field) => format!("max({})", field.key()),
            Agg::Avg(field) => format!("avg({})", field.key()),
            Agg::Percentile(field, p) => format!("percentile({}, {})", field.key(), p),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Slot {
    Group,
    Count,
    Sum,
    Min,
    Max,
    AvgSum,
    AvgCount,
    Percentile,
}

pub fn layout(aggs: &[Agg], grouped: bool) -> Vec<Slot> {
    let mut slots = Vec::with_capacity(aggs.len() + usize::from(grouped));
    if grouped {
        slots.push(Slot::Group);
    }
    for agg in aggs {
        match agg {
            Agg::Count | Agg::CountField(_) => slots.push(Slot::Count),
            Agg::Sum(_) => slots.push(Slot::Sum),
            Agg::Min(_) => slots.push(Slot::Min),
            Agg::Max(_) => slots.push(Slot::Max),
            Agg::Avg(_) => {
                slots.push(Slot::AvgSum);
                slots.push(Slot::AvgCount);
            }
            Agg::Percentile(..) => slots.push(Slot::Percentile),
        }
    }
    slots
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AggError {
    Empty,
    TooMany,
    TooManyPercentiles,
    Duplicate(String),
    UnknownTerm(String),
    BadField(String),
    BadPercentile(String),
    ForbiddenField(String),
    NoStreams,
}

impl AggError {
    pub fn message(&self) -> String {
        match self {
            AggError::Empty => "agg is empty.".to_owned(),
            AggError::TooMany => "agg has more than 16 terms.".to_owned(),
            AggError::TooManyPercentiles => "agg has more than 8 percentile terms.".to_owned(),
            AggError::Duplicate(key) => format!("agg repeats the term {key}."),
            AggError::UnknownTerm(term) => format!("agg term {term} is not known."),
            AggError::BadField(field) => format!("field {field} is not a value or header path."),
            AggError::BadPercentile(text) => {
                format!("percentile {text} is not a number above 0 and at most 100.")
            }
            AggError::ForbiddenField(field) => {
                format!("field {field} is not allowed in an aggregate.")
            }
            AggError::NoStreams => "aggregate has no streams.".to_owned(),
        }
    }

    pub fn next(&self) -> &'static str {
        match self {
            AggError::Empty => "Name at least one term, such as count.",
            AggError::TooMany => "Ask for at most 16 terms.",
            AggError::TooManyPercentiles => "Ask for at most 8 percentile terms.",
            AggError::Duplicate(_) => "Remove the repeated term.",
            AggError::UnknownTerm(_) => "Use count, sum, min, max, avg or percentile.",
            AggError::BadField(_) => "Use value.a.b or header.name.",
            AggError::BadPercentile(_) => "Use a number above 0 and at most 100.",
            AggError::ForbiddenField(_) => "Use value.a.b or header.name.",
            AggError::NoStreams => "Name at least one stream.",
        }
    }
}

pub fn parse_aggs(text: &str) -> Result<Vec<Agg>, AggError> {
    let text = text.trim();
    if text.is_empty() {
        return Err(AggError::Empty);
    }
    let terms = split_top(text, ',');
    if terms.len() > MAX_AGGS {
        return Err(AggError::TooMany);
    }
    let mut aggs = Vec::with_capacity(terms.len());
    let mut keys = BTreeSet::new();
    let mut percentiles = 0;
    for term in terms {
        let agg = parse_term(term)?;
        if matches!(agg, Agg::Percentile(..)) {
            percentiles += 1;
            if percentiles > MAX_PERCENTILES {
                return Err(AggError::TooManyPercentiles);
            }
        }
        let key = agg.key();
        if !keys.insert(key.clone()) {
            return Err(AggError::Duplicate(key));
        }
        aggs.push(agg);
    }
    Ok(aggs)
}

pub fn parse_group(text: &str) -> Result<Field, AggError> {
    let text = text.trim();
    if text.is_empty() {
        return Err(AggError::Empty);
    }
    Field::parse(text)
}

fn parse_term(text: &str) -> Result<Agg, AggError> {
    let term = text.trim();
    if term.is_empty() {
        return Err(AggError::UnknownTerm(String::new()));
    }
    if term == "count" || term == "count(*)" {
        return Ok(Agg::Count);
    }
    let Some(open) = term.find('(') else {
        return Err(AggError::UnknownTerm(term.to_owned()));
    };
    if !term.ends_with(')') {
        return Err(AggError::UnknownTerm(term.to_owned()));
    }
    let name = &term[..open];
    let inner = &term[open + 1..term.len() - 1];
    match name {
        "count" => Ok(Agg::CountField(Field::parse(inner)?)),
        "sum" => Ok(Agg::Sum(Field::parse(inner)?)),
        "min" => Ok(Agg::Min(Field::parse(inner)?)),
        "max" => Ok(Agg::Max(Field::parse(inner)?)),
        "avg" => Ok(Agg::Avg(Field::parse(inner)?)),
        "percentile" => percentile(inner),
        _ => Err(AggError::UnknownTerm(term.to_owned())),
    }
}

fn percentile(inner: &str) -> Result<Agg, AggError> {
    let parts = split_top(inner, ',');
    if parts.len() != 2 {
        return Err(AggError::BadPercentile(inner.trim().to_owned()));
    }
    let field = Field::parse(parts[0])?;
    let text = parts[1].trim();
    let Ok(p) = text.parse::<f64>() else {
        return Err(AggError::BadPercentile(text.to_owned()));
    };
    if !p.is_finite() || p <= 0.0 || p > 100.0 {
        return Err(AggError::BadPercentile(text.to_owned()));
    }
    Ok(Agg::Percentile(field, p))
}

fn split_top(text: &str, separator: char) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut start = 0;
    for (index, ch) in text.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            _ if ch == separator && depth == 0 => {
                parts.push(&text[start..index]);
                start = index + ch.len_utf8();
            }
            _ => {}
        }
    }
    parts.push(&text[start..]);
    parts
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SketchWire {
    #[serde(rename = "n")]
    pub count: u64,
    #[serde(rename = "c")]
    pub centroids: Vec<f64>,
    #[serde(rename = "w")]
    pub weights: Vec<f64>,
    #[serde(rename = "lo", default)]
    pub min: Option<f64>,
    #[serde(rename = "hi", default)]
    pub max: Option<f64>,
}

#[derive(Clone, Debug)]
pub struct Sketch {
    digest: TDigest,
}

impl Sketch {
    pub fn new() -> Sketch {
        Sketch {
            digest: TDigest::new_with_size(COMPRESSION),
        }
    }

    pub fn to_wire(&self) -> SketchWire {
        let mut digest = self.digest.clone();
        digest.flush();
        let centroids = digest.centroids();
        SketchWire {
            count: digest.count() as u64,
            centroids: centroids.iter().map(Centroid::mean).collect(),
            weights: centroids.iter().map(Centroid::weight).collect(),
            min: digest.estimate_quantile(0.0),
            max: digest.estimate_quantile(1.0),
        }
    }

    pub fn from_wire(wire: &SketchWire) -> Sketch {
        if wire.centroids.len() != wire.weights.len() {
            return Sketch::new();
        }
        let mut pairs: Vec<(f64, f64)> = wire
            .centroids
            .iter()
            .copied()
            .zip(wire.weights.iter().copied())
            .filter(|(mean, weight)| mean.is_finite() && weight.is_finite() && *weight > 0.0)
            .collect();
        if pairs.is_empty() {
            return Sketch::new();
        }
        pairs.sort_by(|a, b| a.0.total_cmp(&b.0));
        let sum: f64 = pairs.iter().map(|(mean, weight)| mean * weight).sum();
        let weight_sum: f64 = pairs.iter().map(|(_, weight)| weight).sum();
        let count = if weight_sum > 0.0 {
            weight_sum
        } else {
            wire.count as f64
        };
        let min = wire
            .min
            .filter(|value| value.is_finite())
            .unwrap_or_else(|| pairs[0].0);
        let max = wire
            .max
            .filter(|value| value.is_finite())
            .unwrap_or_else(|| pairs[pairs.len() - 1].0);
        let centroids = pairs
            .iter()
            .map(|(mean, weight)| Centroid::new(*mean, *weight))
            .collect();
        Sketch {
            digest: TDigest::new(centroids, sum, count, Some(max), Some(min), COMPRESSION),
        }
    }

    pub fn add(&mut self, value: f64) {
        if value.is_finite() {
            self.digest.push(value);
        }
    }

    pub fn merge(&mut self, other: &Sketch) {
        self.digest.flush();
        let mut other = other.digest.clone();
        other.flush();
        self.digest = TDigest::merge_digests(vec![
            std::mem::replace(&mut self.digest, TDigest::new_with_size(COMPRESSION)),
            other,
        ]);
    }

    pub fn quantile(&self, p: f64) -> Option<f64> {
        if !p.is_finite() {
            return None;
        }
        let mut digest = self.digest.clone();
        digest.flush();
        digest.estimate_quantile((p / 100.0).clamp(0.0, 1.0))
    }
}

impl Default for Sketch {
    fn default() -> Sketch {
        Sketch::new()
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Sum {
    Int(i128),
    Float(f64),
}

impl Sum {
    pub fn add(&mut self, other: Sum) {
        let current = std::mem::replace(self, Sum::Int(0));
        *self = match (current, other) {
            (Sum::Int(a), Sum::Int(b)) => Sum::Int(a.saturating_add(b)),
            (Sum::Int(a), Sum::Float(b)) => Sum::Float(a as f64 + b),
            (Sum::Float(a), Sum::Int(b)) => Sum::Float(a + b as f64),
            (Sum::Float(a), Sum::Float(b)) => Sum::Float(a + b),
        };
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Cell {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Out {
    Null,
    Bool(bool),
    Int(i64),
    Big(i128),
    Float(f64),
    Text(String),
}

impl Cell {
    #[allow(clippy::should_implement_trait)]
    pub fn min(self, other: Cell) -> Cell {
        match (self, other) {
            (Cell::Null, other) => other,
            (this, Cell::Null) => this,
            (Cell::Bool(a), Cell::Bool(b)) => pick(a <= b, Cell::Bool(a), Cell::Bool(b)),
            (Cell::Int(a), Cell::Int(b)) => pick(a <= b, Cell::Int(a), Cell::Int(b)),
            (Cell::Float(a), Cell::Float(b)) => pick(a <= b, Cell::Float(a), Cell::Float(b)),
            (Cell::Text(a), Cell::Text(b)) => pick(a <= b, Cell::Text(a), Cell::Text(b)),
            (Cell::Int(a), Cell::Float(b)) => pick((a as f64) <= b, Cell::Int(a), Cell::Float(b)),
            (Cell::Float(a), Cell::Int(b)) => pick(a <= (b as f64), Cell::Float(a), Cell::Int(b)),
            (this, other) => pick(kind_order(&this) <= kind_order(&other), this, other),
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn max(self, other: Cell) -> Cell {
        match (self, other) {
            (Cell::Null, other) => other,
            (this, Cell::Null) => this,
            (Cell::Bool(a), Cell::Bool(b)) => pick(a >= b, Cell::Bool(a), Cell::Bool(b)),
            (Cell::Int(a), Cell::Int(b)) => pick(a >= b, Cell::Int(a), Cell::Int(b)),
            (Cell::Float(a), Cell::Float(b)) => pick(a >= b, Cell::Float(a), Cell::Float(b)),
            (Cell::Text(a), Cell::Text(b)) => pick(a >= b, Cell::Text(a), Cell::Text(b)),
            (Cell::Int(a), Cell::Float(b)) => pick((a as f64) >= b, Cell::Int(a), Cell::Float(b)),
            (Cell::Float(a), Cell::Int(b)) => pick(a >= (b as f64), Cell::Float(a), Cell::Int(b)),
            (this, other) => pick(kind_order(&this) >= kind_order(&other), this, other),
        }
    }
}

fn kind_order(cell: &Cell) -> u8 {
    match cell {
        Cell::Null => 0,
        Cell::Bool(_) => 1,
        Cell::Int(_) => 2,
        Cell::Float(_) => 3,
        Cell::Text(_) => 4,
    }
}

fn pick(keep: bool, this: Cell, other: Cell) -> Cell {
    if keep { this } else { other }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnKind {
    Int,
    Float,
    Utf8,
    Bool,
}

impl ColumnKind {
    pub fn parse(text: &str) -> Option<ColumnKind> {
        match text {
            "int64" => Some(ColumnKind::Int),
            "float64" => Some(ColumnKind::Float),
            "utf8" => Some(ColumnKind::Utf8),
            "bool" => Some(ColumnKind::Bool),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            ColumnKind::Int => "int64",
            ColumnKind::Float => "float64",
            ColumnKind::Utf8 => "utf8",
            ColumnKind::Bool => "bool",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FieldMap {
    pub columns: BTreeMap<String, (String, ColumnKind)>,
}

impl FieldMap {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, path: &str, column: &str, kind: ColumnKind) {
        self.columns
            .insert(path.to_owned(), (column.to_owned(), kind));
    }

    pub fn get(&self, path: &str) -> Option<(&str, ColumnKind)> {
        self.columns
            .get(path)
            .map(|(column, kind)| (column.as_str(), *kind))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Param {
    Text(String),
    Int(i64),
    Float(f64),
    Bool(bool),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Plan {
    pub sql: String,
    pub params: Vec<Param>,
}

#[derive(Clone, Copy, Debug)]
pub struct Window<'a> {
    pub file: &'a str,
    pub streams: &'a [&'a str],
    pub segment: &'a str,
    pub since_ms: u64,
    pub until_ms: u64,
    pub as_of: &'a str,
    pub filter: Option<&'a Expr>,
}

pub fn check_filter(expr: &Expr) -> Result<(), AggError> {
    match expr {
        Expr::And(a, b) | Expr::Or(a, b) => {
            check_filter(a)?;
            check_filter(b)
        }
        Expr::Not(a) => check_filter(a),
        Expr::Const(_) => Ok(()),
        Expr::Cmp { path, .. } => match path.first().map(String::as_str) {
            Some("value") => Ok(()),
            Some(root) if root.eq_ignore_ascii_case("header") => Ok(()),
            _ => Err(AggError::ForbiddenField(path.join("."))),
        },
    }
}

pub fn select(
    aggs: &[Agg],
    group: Option<&Field>,
    window: &Window<'_>,
    map: &FieldMap,
) -> Result<(Plan, usize), AggError> {
    if aggs.is_empty() {
        return Err(AggError::Empty);
    }
    if window.streams.is_empty() {
        return Err(AggError::NoStreams);
    }
    if let Some(filter) = window.filter {
        check_filter(filter)?;
    }
    let mut params = Vec::new();
    let mut columns = Vec::with_capacity(aggs.len() + usize::from(group.is_some()) + 1);
    if let Some(field) = group {
        columns.push(format!(
            "{} AS g",
            field_sql(field, map, false, &mut params)?
        ));
    }
    for agg in aggs {
        columns.extend(agg_sql(agg, map, &mut params)?);
    }
    let stream_column = columns.len();
    columns.push("stream".to_owned());
    let mut sql = String::from("SELECT ");
    sql.push_str(&columns.join(", "));
    sql.push_str(" FROM read_parquet('");
    sql.push_str(&quoted(window.file));
    sql.push_str("') WHERE stream IN (");
    sql.push_str(&placeholders(window.streams.len()));
    sql.push_str(") AND segment = ? AND \"at\" >= ? AND \"at\" <= ? AND id <= ?");
    for stream in window.streams {
        params.push(Param::Text((*stream).to_owned()));
    }
    params.push(Param::Text(window.segment.to_owned()));
    params.push(Param::Int(millis(window.since_ms)));
    params.push(Param::Int(millis(window.until_ms)));
    params.push(Param::Text(window.as_of.to_owned()));
    if let Some(filter) = window.filter {
        let expression = where_sql(filter, map, &mut params)?;
        sql.push_str(" AND (");
        sql.push_str(&expression);
        sql.push(')');
    }
    if group.is_some() {
        sql.push_str(" GROUP BY g, stream");
    } else {
        sql.push_str(" GROUP BY stream");
    }
    Ok((Plan { sql, params }, stream_column))
}

pub struct Values {
    pub plan: Plan,
    pub fields: Vec<String>,
}

pub fn values(
    aggs: &[Agg],
    group: Option<&Field>,
    window: &Window<'_>,
    map: &FieldMap,
) -> Result<Option<(Values, usize)>, AggError> {
    if !aggs.iter().any(|agg| matches!(agg, Agg::Percentile(..))) {
        return Ok(None);
    }
    if window.streams.is_empty() {
        return Err(AggError::NoStreams);
    }
    if let Some(filter) = window.filter {
        check_filter(filter)?;
    }
    let mut params = Vec::new();
    let mut columns = Vec::with_capacity(aggs.len() + usize::from(group.is_some()) + 1);
    if let Some(field) = group {
        columns.push(format!(
            "{} AS g",
            field_sql(field, map, false, &mut params)?
        ));
    }
    let mut fields = Vec::new();
    for agg in aggs {
        if let Agg::Percentile(field, _) = agg {
            let key = field.key();
            if fields.contains(&key) {
                continue;
            }
            columns.push(field_sql(field, map, true, &mut params)?);
            fields.push(key);
        }
    }
    let stream_column = columns.len();
    columns.push("stream".to_owned());
    let mut sql = String::from("SELECT ");
    sql.push_str(&columns.join(", "));
    sql.push_str(" FROM read_parquet('");
    sql.push_str(&quoted(window.file));
    sql.push_str("') WHERE stream IN (");
    sql.push_str(&placeholders(window.streams.len()));
    sql.push_str(") AND segment = ? AND \"at\" >= ? AND \"at\" <= ? AND id <= ?");
    for stream in window.streams {
        params.push(Param::Text((*stream).to_owned()));
    }
    params.push(Param::Text(window.segment.to_owned()));
    params.push(Param::Int(millis(window.since_ms)));
    params.push(Param::Int(millis(window.until_ms)));
    params.push(Param::Text(window.as_of.to_owned()));
    if let Some(filter) = window.filter {
        let expression = where_sql(filter, map, &mut params)?;
        sql.push_str(" AND (");
        sql.push_str(&expression);
        sql.push(')');
    }
    sql.push_str(" QUALIFY row_number() OVER (PARTITION BY stream) <= 1000000");
    Ok(Some((
        Values {
            plan: Plan { sql, params },
            fields,
        },
        stream_column,
    )))
}

fn placeholders(count: usize) -> String {
    let mut text = String::with_capacity(count * 3);
    for index in 0..count {
        if index > 0 {
            text.push_str(", ");
        }
        text.push('?');
    }
    text
}

fn agg_sql(agg: &Agg, map: &FieldMap, params: &mut Vec<Param>) -> Result<Vec<String>, AggError> {
    Ok(match agg {
        Agg::Count => vec!["count(*)".to_owned()],
        Agg::CountField(field) => vec![format!("count({})", field_sql(field, map, false, params)?)],
        Agg::Sum(field) => vec![format!("sum({})", field_sql(field, map, true, params)?)],
        Agg::Min(field) => vec![format!("min({})", field_sql(field, map, false, params)?)],
        Agg::Max(field) => vec![format!("max({})", field_sql(field, map, false, params)?)],
        Agg::Avg(field) => {
            let expr = field_sql(field, map, true, params)?;
            vec![format!("sum({expr})"), format!("count({expr})")]
        }
        Agg::Percentile(field, p) => {
            let sql = field_sql(field, map, true, params)?;
            params.push(Param::Float(p / 100.0));
            vec![format!("quantile_cont({sql}, ?)")]
        }
    })
}

fn field_sql(
    field: &Field,
    map: &FieldMap,
    numeric: bool,
    params: &mut Vec<Param>,
) -> Result<String, AggError> {
    if let Some((column, kind)) = map.get(&field.key()) {
        let column = column_sql(column)?;
        if numeric && matches!(kind, ColumnKind::Utf8 | ColumnKind::Bool) {
            return Ok(format!("try_cast({column} AS DOUBLE)"));
        }
        return Ok(column);
    }
    let base = json_sql(field, params);
    if numeric {
        Ok(format!("try_cast({base} AS DOUBLE)"))
    } else {
        Ok(base)
    }
}

fn json_sql(field: &Field, params: &mut Vec<Param>) -> String {
    params.push(Param::Text(field.json_path()));
    if field.is_header() {
        "json_extract_string(headers, ?)".to_owned()
    } else {
        "json_extract_string(value::VARCHAR, ?)".to_owned()
    }
}

fn column_sql(column: &str) -> Result<String, AggError> {
    let valid = column
        .strip_prefix("v_")
        .is_some_and(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()));
    if valid {
        Ok(column.to_owned())
    } else {
        Err(AggError::BadField(column.to_owned()))
    }
}

fn where_sql(expr: &Expr, map: &FieldMap, params: &mut Vec<Param>) -> Result<String, AggError> {
    Ok(match expr {
        Expr::And(a, b) => {
            let left = where_sql(a, map, params)?;
            let right = where_sql(b, map, params)?;
            format!("({left} AND {right})")
        }
        Expr::Or(a, b) => {
            let left = where_sql(a, map, params)?;
            let right = where_sql(b, map, params)?;
            format!("({left} OR {right})")
        }
        Expr::Not(a) => {
            let inner = where_sql(a, map, params)?;
            format!("NOT ({inner})")
        }
        Expr::Const(true) => "TRUE".to_owned(),
        Expr::Const(false) => "FALSE".to_owned(),
        Expr::Cmp { path, op, lit } => cmp_sql(path, *op, lit, map, params)?,
    })
}

fn cmp_sql(
    path: &[String],
    op: Op,
    lit: &Lit,
    map: &FieldMap,
    params: &mut Vec<Param>,
) -> Result<String, AggError> {
    let field = Field::from_path(path)?;
    if let Some((column, kind)) = map.get(&field.key()) {
        let column = column_sql(column)?;
        return Ok(typed_sql(&column, kind, op, lit, params));
    }
    Ok(json_cmp(&field, op, lit, params))
}

fn typed_sql(column: &str, kind: ColumnKind, op: Op, lit: &Lit, params: &mut Vec<Param>) -> String {
    if matches!(lit, Lit::Null) {
        return match op {
            Op::Eq => format!("{column} IS NULL"),
            Op::Ne => format!("{column} IS NOT NULL"),
            _ => "FALSE".to_owned(),
        };
    }
    match kind {
        ColumnKind::Int | ColumnKind::Float => match lit {
            Lit::Int(value) => bound_cmp(column, op, Param::Int(*value), params),
            Lit::Float(value) => bound_cmp(column, op, Param::Float(*value), params),
            _ => "FALSE".to_owned(),
        },
        ColumnKind::Utf8 => match lit {
            Lit::Str(value) if op == Op::Contains => like_sql(column, value, params),
            Lit::Str(value) => bound_cmp(column, op, Param::Text(value.clone()), params),
            _ => "FALSE".to_owned(),
        },
        ColumnKind::Bool => match lit {
            Lit::Bool(value) if matches!(op, Op::Eq | Op::Ne) => {
                bound_cmp(column, op, Param::Bool(*value), params)
            }
            _ => "FALSE".to_owned(),
        },
    }
}

fn json_cmp(field: &Field, op: Op, lit: &Lit, params: &mut Vec<Param>) -> String {
    if op == Op::Contains {
        let Lit::Str(value) = lit else {
            return "FALSE".to_owned();
        };
        let base = json_sql(field, params);
        return like_sql(&base, value, params);
    }
    match lit {
        Lit::Null => match op {
            Op::Eq => {
                let base = json_sql(field, params);
                format!("{base} IS NULL")
            }
            Op::Ne => {
                let base = json_sql(field, params);
                format!("{base} IS NOT NULL")
            }
            _ => "FALSE".to_owned(),
        },
        Lit::Int(value) => {
            let base = json_sql(field, params);
            bound_cmp(
                &format!("try_cast({base} AS DOUBLE)"),
                op,
                Param::Int(*value),
                params,
            )
        }
        Lit::Float(value) => {
            let base = json_sql(field, params);
            bound_cmp(
                &format!("try_cast({base} AS DOUBLE)"),
                op,
                Param::Float(*value),
                params,
            )
        }
        Lit::Str(value) => {
            let base = json_sql(field, params);
            bound_cmp(&base, op, Param::Text(value.clone()), params)
        }
        Lit::Bool(value) => {
            let base = json_sql(field, params);
            bound_cmp(
                &format!("try_cast({base} AS BOOLEAN)"),
                op,
                Param::Bool(*value),
                params,
            )
        }
    }
}

fn bound_cmp(expr: &str, op: Op, value: Param, params: &mut Vec<Param>) -> String {
    let Some(symbol) = op_symbol(op) else {
        return "FALSE".to_owned();
    };
    params.push(value);
    format!("{expr} {symbol} ?")
}

fn like_sql(expr: &str, pattern: &str, params: &mut Vec<Param>) -> String {
    params.push(Param::Text(escaped(pattern)));
    format!("{expr} LIKE '%' || ? || '%' ESCAPE '\\'")
}

fn escaped(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len());
    for ch in pattern.chars() {
        if matches!(ch, '\\' | '%' | '_') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

fn op_symbol(op: Op) -> Option<&'static str> {
    match op {
        Op::Eq => Some("="),
        Op::Ne => Some("!="),
        Op::Lt => Some("<"),
        Op::Le => Some("<="),
        Op::Gt => Some(">"),
        Op::Ge => Some(">="),
        Op::Contains => None,
    }
}

fn millis(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn quoted(text: &str) -> String {
    text.replace('\'', "''")
}
